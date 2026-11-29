"""自测：一次核对被拉长时，植株登记与另一张换地单能否先落库。

做法：用 hook 把换地单的“只读核对”卡在中间；核对挂起期间，从测试线程
真正地登记植株 / 办理另一张单；然后放行，核对继续，最后检查：
  * 核对期间写操作确实在核对结束前落库（不是被整单写锁挡到核对之后）；
  * 最终结论按落库瞬间的园门、地界和植株登记判定；
  * 换主格位与订单结果在同一事务提交，退回不改地界；
  * 争用无法办结时返回 409，不改归属也不记订单。
"""

from __future__ import annotations

import threading

import pytest

from app import exchange, main

# 第一单：A 交 (4,0)、B 交 (5,1)，在初始地界上单独办理可行。
ORDER_O = {"cells_from_a": [{"x": 4, "y": 0}], "cells_from_b": [{"x": 5, "y": 1}]}
# 第二单：A 交 (4,1)、B 交 (5,0)，与第一单格位不重叠；单独办理同样可行。
ORDER_S = {"cells_from_a": [{"x": 4, "y": 1}], "cells_from_b": [{"x": 5, "y": 0}]}


def _owned(client, owner):
    r = client.get("/api/garden/cells", params={"owner": owner})
    assert r.status_code == 200
    return {(c["x"], c["y"]) for c in r.json()["cells"]}


class Pause:
    """把第一单的核对卡在 verify 阶段，等另一个写操作完成后再放行。"""

    def __init__(self, monkeypatch, pause_calls=(1,)):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.calls = 0
        self.pause_calls = set(pause_calls)
        self.real_evaluate = exchange.evaluate_order
        # 只读核对在 exchange.evaluate_in_snapshot 内调用此函数。
        monkeypatch.setattr(exchange, "evaluate_order", self.evaluate)

    def evaluate(self, *args, **kwargs):
        self.calls += 1
        result = self.real_evaluate(*args, **kwargs)
        if self.calls in self.pause_calls:
            self.entered.set()
            # 核对挂起；此时本请求没有持有写锁，另一个写操作应能落库。
            assert self.release.wait(timeout=10)
        return result


def test_plant_registered_while_exchange_is_verifying(client, monkeypatch):
    pause = Pause(monkeypatch)

    outcome = {}

    def submit_order():
        outcome["order"] = client.post("/api/exchanges", json=ORDER_O)

    worker = threading.Thread(target=submit_order)
    worker.start()
    assert pause.entered.wait(timeout=10)

    # 核对仍未结束，先把植株种到 B 交出的 (5,1) 上。
    rp = client.post("/api/plants", json={"x": 5, "y": 1, "species": "鼠尾草"})
    assert rp.status_code == 201, rp.text
    assert any(
        p["x"] == 5 and p["y"] == 1 for p in client.get("/api/plants").json()["plants"]
    )

    pause.release.set()
    worker.join(timeout=10)
    assert not worker.is_alive()

    body = outcome["order"].json()
    # 落库瞬间看到植株已登记：整单退回，地界与版本不变。
    assert body["status"] == "rejected", body
    assert body["transferred"] == []
    assert any("植株" in x and "(5,1)" in x for x in body["reasons"])
    garden = client.get("/api/garden").json()
    assert garden["version"] == 1
    assert (4, 0) in _owned(client, "A") and (5, 1) in _owned(client, "B")

    orders = client.get("/api/exchanges").json()["orders"]
    assert len(orders) == 1 and orders[0]["status"] == "rejected"


def test_other_order_finishes_while_exchange_is_verifying(client, monkeypatch):
    pause = Pause(monkeypatch)
    outcome = {}

    def submit_o():
        outcome["o"] = client.post("/api/exchanges", json=ORDER_O)

    worker = threading.Thread(target=submit_o)
    worker.start()
    assert pause.entered.wait(timeout=10)

    # 核对挂起期间，另一张换别处格子的单先办结。
    rs = client.post("/api/exchanges", json=ORDER_S)
    assert rs.status_code == 201, rs.text
    first = rs.json()
    assert first["status"] == "accepted", first["reasons"]
    assert first["state_version"] == 2

    pause.release.set()
    worker.join(timeout=10)
    assert not worker.is_alive()

    second = outcome["o"].json()
    # 第一单按“第二单落库后的地界”重新判定：两张单的四个格子互相依赖，
    # 若先办 O，S 就走不通；反过来先办 S，再办 O 同样走不通。因此退回。
    assert second["status"] == "rejected", second
    assert any("无法" in x for x in second["reasons"])
    assert second["transferred"] == []
    # 订单按落库顺序编号，退回单的 state_version 是最新已提交版本。
    assert second["order_id"] == first["order_id"] + 1
    assert second["state_version"] == 2

    # 第二单的换主已生效；第一单没动地界。
    a, b = _owned(client, "A"), _owned(client, "B")
    assert (4, 1) in b and (5, 0) in a
    assert (4, 0) in a and (5, 1) in b
    garden = client.get("/api/garden").json()
    assert garden["version"] == 2
    assert client.get("/api/connectivity").json()["all_connected"] is True


def test_conflict_gives_retry_and_records_nothing(client, monkeypatch):
    """每次落库前状态都被改：409 提示重试，不改归属、不记订单。"""
    # 重试上限 EXCHANGE_ATTEMPTS 内，每次核对快照后都种一棵新植株（不推进
    # 园地版本，也不属于交出的格位），足以让每次落库比对都发现快照过时。
    mutate_cells = [(2, 4), (3, 4), (1, 2), (2, 2), (3, 2), (1, 3)]
    versions = []

    real_snapshot = exchange.evaluate_in_snapshot
    snapshots = {"n": 0}

    def snapshot_then_mutate(conn, cells_a, cells_b):
        result = real_snapshot(conn, cells_a, cells_b)
        snapshots["n"] += 1
        idx = snapshots["n"] - 1
        # 只读核对返回指纹之后、进入写事务之前改动状态（登记植株不推进
        # 园地版本），让每次落库比对都发现快照已过时。
        x, y = mutate_cells[idx]
        assert client.post(
            "/api/plants", json={"x": x, "y": y, "species": f"第{idx}茬"}
        ).status_code == 201
        versions.append(client.get("/api/garden").json()["version"])
        return result

    monkeypatch.setattr(main, "evaluate_in_snapshot", snapshot_then_mutate)

    before = client.get("/api/garden").json()
    before_orders = client.get("/api/exchanges").json()["count"]
    outcome = {"o": None}

    worker = threading.Thread(
        target=lambda: outcome.update(o=client.post("/api/exchanges", json=ORDER_O))
    )
    worker.start()
    worker.join(timeout=20)
    assert not worker.is_alive()

    assert outcome["o"] is not None
    assert outcome["o"].status_code == 409, outcome["o"].text
    assert "重试" in outcome["o"].json()["detail"]
    # 本次不改归属、不记订单；园地版本也没被这张单推进。
    after = client.get("/api/garden").json()
    assert after["version"] == before["version"]
    assert (4, 0) in _owned(client, "A") and (5, 1) in _owned(client, "B")
    assert client.get("/api/exchanges").json()["count"] == before_orders
    assert versions and set(versions) == {before["version"]}


@pytest.mark.parametrize(
    "stale_write, expected_version",
    [("plant", 1), ("exchange", 2)],
)
def test_verdict_always_uses_latest_state(client, monkeypatch, stale_write, expected_version):
    """核对快照在落库前失效时，一律按当前状态判定。"""
    pause = Pause(monkeypatch)
    outcome = {}

    def submit_o():
        outcome["o"] = client.post("/api/exchanges", json=ORDER_O)

    worker = threading.Thread(target=submit_o)
    worker.start()
    assert pause.entered.wait(timeout=10)

    if stale_write == "plant":
        # 植株登记不推进园地版本，但会让 A 交出的 (4,0) 不能换。
        assert client.post(
            "/api/plants", json={"x": 4, "y": 0, "species": "牛至"}
        ).status_code == 201
    else:
        assert client.post("/api/exchanges", json=ORDER_S).json()["status"] == "accepted"

    pause.release.set()
    worker.join(timeout=10)
    body = outcome["o"].json()
    assert body["status"] == "rejected", body
    if stale_write == "plant":
        assert any("植株" in x for x in body["reasons"])
    else:
        assert any("无法" in x for x in body["reasons"])
    # 退回不推进版本；版本只来自核对期间的写操作（登记植株不推进）。
    assert client.get("/api/garden").json()["version"] == expected_version
    # 地界保持核对期间那次写操作之后的模样，第一单没有换任何格。
    assert (4, 0) in _owned(client, "A")


def test_rebuild_same_version_rechecked(client, monkeypatch):
    """核对后重建园地，且版本号仍为 1：必须按重建后的园门与地界判定。"""
    # 先造一块与演示园地不同的园地，记录版本号；再用 replace 重建回演示地界，
    # 重建后版本号同为 1，但园门和归属已完全不同。
    payload = {
        "width": 6, "height": 3,
        "group_a": {"name": "甲", "gate_x": 0, "gate_y": 1},
        "group_b": {"name": "乙", "gate_x": 5, "gate_y": 1},
        "cells_a": [{"x": 1, "y": 1}, {"x": 2, "y": 1}],
        "cells_b": [{"x": 3, "y": 1}, {"x": 4, "y": 1}],
        "replace": True,
    }
    assert client.post("/api/garden", json=payload).status_code == 201
    assert client.get("/api/garden").json()["version"] == 1

    pause = Pause(monkeypatch)
    outcome = {}

    # 在旧园地上能办成的单：A 交 (1,1)，B 交 (3,1)。
    order_old = {
        "cells_from_a": [{"x": 1, "y": 1}], "cells_from_b": [{"x": 3, "y": 1}]
    }

    def submit_o():
        outcome["o"] = client.post("/api/exchanges", json=order_old)

    worker = threading.Thread(target=submit_o)
    worker.start()
    assert pause.entered.wait(timeout=10)

    # 重建为演示园地：版本号仍为 1，但 (1,1) 现在属于 A 且 (3,1) 属于 A，
    # B 交出的格位根本不成立。
    assert client.post("/api/demo/reset").status_code == 200
    after = client.get("/api/garden").json()
    assert after["version"] == 1
    assert after["width"] == 10 and after["height"] == 6

    pause.release.set()
    worker.join(timeout=10)
    body = outcome["o"].json()
    assert body["status"] == "rejected", body
    assert any("不属于" in x for x in body["reasons"])
    # 重建后的地界未被这张旧单改动，也没有多出订单以外的记录。
    assert (1, 1) in _owned(client, "A") and (3, 1) in _owned(client, "A")
    assert client.get("/api/garden").json()["version"] == 1
