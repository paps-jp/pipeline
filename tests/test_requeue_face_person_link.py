"""face-person-link の待ち行列に person の無い顔を小分けで入れる道具 (.ops/requeue_face_person_link.py)。

ここで固定するのは:
  1. 待つ条件: failed が多い・DB の未掃除分が多い (読めなければ待つ)・pending が上限以上
  2. 区切りごとに入れて cursor を進め、もう一度動かすと cursor の続きから
  3. stop の印で抜ける (cursor はそのまま)
  4. --apply なしは数えるだけ (入れない・cursor を書かない)
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

_P = Path(__file__).resolve().parents[1] / "plugins" / ".ops" / "requeue_face_person_link.py"
pytestmark = pytest.mark.skipif(not _P.exists(), reason="plugins リポジトリ未チェックアウト")


@pytest.fixture(scope="module")
def rq():
    spec = importlib.util.spec_from_file_location("requeue_fpl_test", _P)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Cur:
    def __init__(self, db):
        self.db = db
        self.rowcount = 0
        self._row = None

    def execute(self, sql, params=()):
        self.db.sql.append((sql, tuple(params)))
        if sql.startswith("SELECT SUM(state='pending')"):
            self._row = self.db.status.pop(0) if len(self.db.status) > 1 else self.db.status[0]
        elif sql.startswith("INSERT IGNORE"):
            self.rowcount = self.db.per_chunk
        elif sql.startswith("SELECT COUNT(*)"):
            self._row = (self.db.per_chunk,)

    def fetchone(self):
        return self._row

    def close(self):
        pass


class _Db:
    def __init__(self, status, per_chunk=3):
        self.sql = []
        self.status = list(status)
        self.per_chunk = per_chunk
        self.opened = 0


def _patch(rq, monkeypatch, db, stop_after=None, stop=None):
    def with_db(env, fn):
        db.opened += 1
        r = fn(_Cur(db))
        if stop_after is not None and sum(1 for s, _ in db.sql if s.startswith("INSERT")) >= stop_after:
            Path(stop).write_text("")
        return r
    monkeypatch.setattr(rq, "with_db", with_db)


def test_should_wait(rq):
    a = rq.parse_args(["--from", "0", "--to", "10"])
    assert rq.should_wait(0, 0, 10, a) is None
    assert rq.should_wait(2000, 0, 10, a) == ""                       # pending が上限 → 黙って待つ
    assert "failed" in rq.should_wait(0, 1000, 10, a)
    assert "history" in rq.should_wait(0, 0, 200000, a)
    assert "history" in rq.should_wait(0, 0, None, a)                 # 読めなければ待つ
    assert rq.parse_status((None, None, "x")) == (0, 0, None)
    assert rq.parse_status((5, 1, "3508")) == (5, 1, 3508)


def test_apply_inserts_by_chunk_waits_and_resumes_from_the_cursor(rq, monkeypatch, tmp_path):
    cur, stop = tmp_path / "c", tmp_path / "s"
    a = rq.parse_args(["--apply", "--from", "0", "--to", "50", "--chunk", "20", "--cursor", str(cur), "--stop", str(stop)])
    db = _Db([(2500, 0, 10), (100, 0, 10)])                           # 1 回目は pending が多いので待つ
    _patch(rq, monkeypatch, db)
    slept = []
    assert rq.run(a, {}, sleep=slept.append) == 9                     # 3 区切り × 3 件
    ins = [p for s, p in db.sql if s.startswith("INSERT")]
    assert ins == [(0, 20), (20, 40), (40, 50)] and slept == [20] and cur.read_text() == "50"
    assert all(s.startswith("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
               for s, _ in db.sql if s.startswith("SET"))
    db2 = _Db([(0, 0, 10)])
    _patch(rq, monkeypatch, db2)
    cur.write_text("40")                                              # 続きから
    assert rq.run(a, {}, sleep=slept.append) == 3
    assert [p for s, p in db2.sql if s.startswith("INSERT")] == [(40, 50)]


def test_stop_mark_leaves_the_cursor(rq, monkeypatch, tmp_path):
    cur, stop = tmp_path / "c", tmp_path / "s"
    a = rq.parse_args(["--apply", "--from", "0", "--to", "100", "--chunk", "20", "--cursor", str(cur), "--stop", str(stop)])
    db = _Db([(0, 0, 10)])
    _patch(rq, monkeypatch, db, stop_after=2, stop=stop)
    assert rq.run(a, {}, sleep=lambda s: None) == 6
    assert cur.read_text() == "40" and stop.exists()


def test_count_only_writes_nothing(rq, monkeypatch, tmp_path):
    a = rq.parse_args(["--from", "0", "--to", "40", "--chunk", "20"])
    db = _Db([(0, 0, 10)])
    _patch(rq, monkeypatch, db)
    assert rq.run(a, {}, sleep=lambda s: None) == 6
    assert not any(s.startswith("INSERT") for s, _ in db.sql)
    assert any(s == "SET SESSION TRANSACTION READ ONLY" for s, _ in db.sql)
    with pytest.raises(SystemExit):
        rq.parse_args(["--apply", "--from", "0", "--to", "1"])         # --apply には --cursor が要る
