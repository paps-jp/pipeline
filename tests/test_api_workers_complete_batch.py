"""POST /workers/{id}/complete が、 バッチの中で workload 一覧を読み直さないこと。

`_qrepo(request)` は secondary DB (MariaDB) が配線されているとき、 呼ばれるたびに
workloads を全件読んで queue の配線を作り直す。 これを pk ごとに呼ぶと、 バッチ 50 件の
完了 1 回で 50 回読み直す (2026-12-04 の本番の profile で、 制御 API の CPU の 48% が
ここだった)。 1 回の完了では 1 回だけ作る。
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

import pipeline.api.workers as workers_api
from pipeline.config import Settings
from pipeline.control.server import create_app
from pipeline.repositories.workloads import WorkloadRepository


@pytest.fixture()
def client():
    settings = Settings(db_url="sqlite:///:memory:", mode="dev")
    with TestClient(create_app(settings)) as c:
        yield c


def _setup(client: TestClient, slug: str, pks: list[str]) -> str:
    wid = client.post("/api/v1/workers", json={"host": "h"}).json()["id"]
    r = client.post(
        "/api/v1/workloads",
        json={
            "slug": slug, "name": "w", "enabled": True,
            "executor_type": "shell", "executor_config": {"command": ["echo", "hi"]},
            "batch_size": 100, "lease_secs": 30, "max_attempts": 2,
        },
    )
    assert r.status_code == 201, r.text
    for pk in pks:
        assert client.post(f"/api/v1/workloads/{slug}/tasks", json={"pk": pk}).status_code in (200, 201)
    r = client.post(f"/api/v1/workers/{wid}/claim", json={"workload_slug": slug, "limit": len(pks)})
    assert len(r.json()["tasks"]) == len(pks)
    return wid


def _queue_total(client: TestClient, slug: str) -> int:
    return client.get(f"/api/v1/workloads/{slug}/queue").json()["total"]


def test_complete_builds_the_queue_repository_once_per_request(client: TestClient, monkeypatch):
    pks = [f"p{i}" for i in range(50)]
    wid = _setup(client, "w1", pks)
    calls = []
    real = workers_api._qrepo
    monkeypatch.setattr(workers_api, "_qrepo", lambda request: (calls.append(1), real(request))[1])
    r = client.post(f"/api/v1/workers/{wid}/complete", json={"workload_slug": "w1", "pks": pks})
    assert r.status_code == 204
    assert len(calls) == 1, f"_qrepo が {len(calls)} 回作られた (バッチ 1 回につき 1 回のはず)"
    assert _queue_total(client, "w1") == 0


def test_complete_reads_the_workload_list_once_when_a_secondary_db_is_wired(client: TestClient, monkeypatch):
    """本番と同じ形 (secondary 有り) で、 workloads の全件読みが 1 回で済むこと。"""
    pks = [f"p{i}" for i in range(50)]
    wid = _setup(client, "w1", pks)
    # secondary を配線する。 中身は同じ SQLite で足りる: workload は queue_backend='sqlite' の
    # ままなので、 配線の結果は primary (= 挙動は変わらず、 読み直しの回数だけが見える)。
    client.app.state.secondary_db = client.app.state.db
    reads = []
    real = WorkloadRepository.list_all
    monkeypatch.setattr(WorkloadRepository, "list_all", lambda self: (reads.append(1), real(self))[1])
    r = client.post(f"/api/v1/workers/{wid}/complete", json={"workload_slug": "w1", "pks": pks})
    assert r.status_code == 204
    assert len(reads) == 1, f"workloads を {len(reads)} 回読んだ (1 回のはず)"
    assert _queue_total(client, "w1") == 0


def test_complete_removes_only_the_given_pks(client: TestClient):
    pks = [f"p{i}" for i in range(10)]
    wid = _setup(client, "w1", pks)
    r = client.post(f"/api/v1/workers/{wid}/complete", json={"workload_slug": "w1", "pks": pks[:7]})
    assert r.status_code == 204
    assert _queue_total(client, "w1") == 3
    # 残りは別の完了で消える。 既に消えた pk や、 元から無い pk が混ざっても失敗しない。
    r = client.post(f"/api/v1/workers/{wid}/complete",
                    json={"workload_slug": "w1", "pks": pks[5:] + ["never-existed"]})
    assert r.status_code == 204
    assert _queue_total(client, "w1") == 0


def test_complete_with_no_pks_is_rejected_and_removes_nothing(client: TestClient):
    wid = _setup(client, "w1", ["a", "b"])
    r = client.post(f"/api/v1/workers/{wid}/complete", json={"workload_slug": "w1", "pks": []})
    assert r.status_code == 422          # CompleteRequest.pks は 1 件以上 (従来どおり)
    assert _queue_total(client, "w1") == 2


def test_complete_does_not_touch_another_workloads_queue(client: TestClient):
    wid = _setup(client, "w1", ["a", "b"])
    r = client.post(
        "/api/v1/workloads",
        json={"slug": "w2", "name": "w", "enabled": True, "executor_type": "shell",
              "executor_config": {"command": ["echo", "hi"]}, "batch_size": 5, "lease_secs": 30, "max_attempts": 2},
    )
    assert r.status_code == 201, r.text
    for pk in ("a", "b"):
        client.post("/api/v1/workloads/w2/tasks", json={"pk": pk})
    r = client.post(f"/api/v1/workers/{wid}/complete", json={"workload_slug": "w1", "pks": ["a", "b"]})
    assert r.status_code == 204
    assert _queue_total(client, "w1") == 0 and _queue_total(client, "w2") == 2


def test_complete_still_404s_for_an_unknown_worker_or_workload(client: TestClient):
    wid = _setup(client, "w1", ["a"])
    assert client.post("/api/v1/workers/nope/complete",
                       json={"workload_slug": "w1", "pks": ["a"]}).status_code == 404
    assert client.post(f"/api/v1/workers/{wid}/complete",
                       json={"workload_slug": "nope", "pks": ["a"]}).status_code == 404
    assert _queue_total(client, "w1") == 1
