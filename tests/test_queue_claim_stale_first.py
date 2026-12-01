"""MariaDB queue の claim が、 lease を大きく過ぎた claimed を pending より先に少数拾うこと。

以前は期限切れ claimed の段が「pending で limit 件埋まらなかったとき」だけ走り、 backlog が
続くと止まった worker の置き去りが何時間も戻らなかった (2026-12-01 face_person_link_queue、
ai-gpu9 の agent 停止で 40 件が 2.5 時間)。

守りたいこと:
  - pending が limit を埋めても、 lease を大きく過ぎた claimed (上限 5 件) は先に拾う
  - lease を過ぎただけの claimed (閾値未満) は pending が埋まる間は拾わない (生きている batch の二重処理を避ける)
  - 先に拾う段の上限 5 件
  - 先に拾う段が statement timeout でも pending は返す
  - 同じ pk を 2 回返さない (先に拾った行は自分のロックなので SKIP LOCKED で飛ばされない)
"""

from __future__ import annotations

import contextlib
import re
from datetime import datetime, timedelta, timezone

import pytest

from pipeline.repositories.queue import QueueRepository

TABLE = "t_queue"
LEASE = 15


def _iso(ago_s: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(seconds=ago_s)).isoformat(timespec="microseconds")


class _StatementTimeout(Exception):
    def __init__(self) -> None:
        super().__init__(1969, "Query execution was interrupted (max_statement_time exceeded)")


class _Cur:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return self._rows


class _Conn:
    def __init__(self, db):
        self.db = db

    def execute(self, sql, params=None):
        p = dict(params or {})
        s = " ".join(sql.split())
        rows = self.db.rows
        self.db.sql.append(s)
        if "SELECT pk FROM" in s and "state='claimed'" in s:
            if self.db.timeout_first_claimed and not any("state='pending'" in x for x in self.db.sql[:-1]):
                self.db.timeout_first_claimed = False
                raise _StatementTimeout()
            excl = {v for k, v in p.items() if k.startswith("x")}
            hit = sorted(
                (r for r in rows.values()
                 if r["state"] == "claimed" and r["claimed_at"] < p["cutoff"] and r["pk"] not in excl),
                key=lambda r: r["claimed_at"])
            return _Cur([{"pk": r["pk"]} for r in hit[: p["lim"]]])
        if "SELECT pk FROM" in s and "state='pending'" in s:
            hit = sorted((r for r in rows.values() if r["state"] == "pending"),
                         key=lambda r: (r["enqueued_at"], r["pk"]))
            return _Cur([{"pk": r["pk"]} for r in hit[: p["lim"]]])
        if s.startswith("UPDATE"):
            for k, v in p.items():
                if re.fullmatch(r"p\d+", k):
                    rows[v].update(state="claimed", claimed_at=p["now"], claimed_by=p["wid"])
            return _Cur([])
        if s.startswith("SELECT pk, attempt, extra, enqueued_at"):
            pks = [v for k, v in p.items() if re.fullmatch(r"p\d+", k)]
            return _Cur([{"pk": pk, "attempt": 0, "extra": None,
                          "enqueued_at": rows[pk]["enqueued_at"]} for pk in pks])
        raise AssertionError(f"unexpected SQL: {s}")


class _FakeMariaDB:
    def __init__(self):
        self.rows: dict[str, dict] = {}
        self.sql: list[str] = []
        self.timeout_first_claimed = False

    def add(self, pk, state, *, claimed_ago=None, enq=0):
        self.rows[pk] = {
            "pk": pk, "state": state,
            "claimed_at": _iso(claimed_ago) if claimed_ago is not None else None,
            "enqueued_at": f"2026-12-01T00:00:{enq:02d}",
        }

    @contextlib.contextmanager
    def transaction(self):
        yield _Conn(self)


@pytest.fixture()
def q_db():
    db = _FakeMariaDB()
    q = QueueRepository(None, secondary_db=db)
    q.set_backend(TABLE, "secondary")
    return q, db


def _fill_pending(db, n):
    for i in range(n):
        db.add(f"p{i:03d}", "pending", enq=i % 60)


def test_long_expired_claims_are_picked_even_when_pending_fills(q_db):
    q, db = q_db
    _fill_pending(db, 50)
    db.add("dead1", "claimed", claimed_ago=3 * 3600)
    db.add("dead2", "claimed", claimed_ago=2 * 3600)
    got = [t.pk for t in q.claim(TABLE, "w1", 20, lease_secs=LEASE)]
    assert {"dead1", "dead2"} <= set(got)
    assert len(got) == 20


def test_only_lease_expired_claims_are_not_stolen_while_pending_fills(q_db):
    q, db = q_db
    _fill_pending(db, 50)
    db.add("alive", "claimed", claimed_ago=60)  # lease 15 秒は過ぎたが閾値 600 秒未満
    got = [t.pk for t in q.claim(TABLE, "w1", 20, lease_secs=LEASE)]
    assert "alive" not in got
    assert len(got) == 20


def test_lease_expired_claims_still_picked_when_pending_runs_short(q_db):
    q, db = q_db
    _fill_pending(db, 3)
    db.add("alive", "claimed", claimed_ago=60)
    got = [t.pk for t in q.claim(TABLE, "w1", 20, lease_secs=LEASE)]
    assert "alive" in got and len(got) == 4


def test_stale_first_is_capped_at_five(q_db):
    q, db = q_db
    _fill_pending(db, 50)
    for i in range(12):
        db.add(f"dead{i:02d}", "claimed", claimed_ago=3600 + i)
    got = [t.pk for t in q.claim(TABLE, "w1", 20, lease_secs=LEASE)]
    assert sum(pk.startswith("dead") for pk in got) == 5
    assert len(got) == 20


def test_threshold_scales_with_long_lease(q_db):
    q, db = q_db
    _fill_pending(db, 50)
    db.add("slow", "claimed", claimed_ago=1200)  # lease 300 秒 → 閾値 3000 秒
    got = [t.pk for t in q.claim(TABLE, "w1", 20, lease_secs=300)]
    assert "slow" not in got


def test_statement_timeout_on_stale_pick_still_returns_pending(q_db):
    q, db = q_db
    _fill_pending(db, 50)
    db.add("dead1", "claimed", claimed_ago=3600)
    db.timeout_first_claimed = True
    got = [t.pk for t in q.claim(TABLE, "w1", 20, lease_secs=LEASE)]
    assert len(got) == 20
    assert all(pk.startswith("p") for pk in got)


def test_no_duplicate_pks_when_both_claimed_branches_run(q_db):
    q, db = q_db
    _fill_pending(db, 2)
    for i in range(3):
        db.add(f"dead{i}", "claimed", claimed_ago=3600 + i)
    db.add("alive", "claimed", claimed_ago=60)
    got = [t.pk for t in q.claim(TABLE, "w1", 20, lease_secs=LEASE)]
    assert len(got) == len(set(got))
    assert sorted(got) == sorted(["p000", "p001", "dead0", "dead1", "dead2", "alive"])


def test_limit_smaller_than_cap(q_db):
    q, db = q_db
    _fill_pending(db, 10)
    for i in range(4):
        db.add(f"dead{i}", "claimed", claimed_ago=3600 + i)
    got = [t.pk for t in q.claim(TABLE, "w1", 2, lease_secs=LEASE)]
    assert len(got) == 2 and all(pk.startswith("dead") for pk in got)
    # pending の段は枠 0 なので走らない
    assert not any("state='pending'" in s and "SELECT pk FROM" in s for s in db.sql)
