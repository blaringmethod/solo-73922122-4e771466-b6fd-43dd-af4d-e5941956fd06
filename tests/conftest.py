"""自测公共夹具：每个用例一块独立临时数据库。"""

from __future__ import annotations

import importlib
import os
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


@pytest.fixture()
def db_path(tmp_path, monkeypatch):
    """设置 DATABASE_PATH；同进程内的后台线程也读同一环境变量。"""
    path = str(tmp_path / "test.db")
    monkeypatch.setenv("DATABASE_PATH", path)
    return path


@pytest.fixture()
def client(db_path, monkeypatch):
    from app import db, main

    importlib.reload(db)
    importlib.reload(main)
    with TestClient(main.app) as c:
        yield c
