"""crawl_video.crawl_id が 0 の動画をページと結ぶ埋め直し (.ops/backfill_video_crawl_id.py)。

ここで固定するのは:
  1. ページの id は読むだけの問い合わせで引き、見つかった行だけ crawl_id = 0 を条件に書く (crawl には書かない)
  2. 区切りごとに書いて cursor を進め、もう一度動かすと cursor の続きから
  3. DB の未掃除分が多い (読めない) と待つ。stop の印で抜ける (cursor はそのまま)
  4. --apply なしは数えるだけ (書かない・cursor を書かない)
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

_P = Path(__file__).resolve().parents[1] / "plugins" / ".ops" / "backfill_video_crawl_id.py"
pytestmark = pytest.mark.skipif(not _P.exists(), reason="plugins リポジトリ未チェックアウト")


@pytest.fixture(scope="module")
def bf():
    spec = importlib.util.spec_from_file_location("backfill_vci_test", _P)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Cur:
    def __init__(self, db):
        self.db = db
        self.rowcount = 0
        self._rows = []

    def execute(self, sql, params=()):
        self.db.sql.append((sql, tuple(params)))
        if sql.startswith("SELECT id, page_url"):
            s, e = params
            self._rows = [(v, f"https://e.example/p/{v}") for v, _c in self.db.videos if s <= v < e]
        elif sql.startswith("SELECT url_sha256"):
            import hashlib
            want = set(params)
            self._rows = []
            for v, c in self.db.videos:
                h = hashlib.sha256(f"https://e.example/p/{v}".encode()).digest()
                if c and h in want:
                    self._rows.append((h, c))
        elif sql.startswith("SELECT VARIABLE_VALUE"):
            self._rows = [(self.db.hist.pop(0) if len(self.db.hist) > 1 else self.db.hist[0],)]
        elif sql.startswith("UPDATE"):
            self.rowcount = sql.count("WHEN")

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def close(self):
        pass


class _Db:
    def __init__(self, videos, hist=("10",)):
        self.sql = []
        self.videos = videos              # [(動画の id, 見つかったページの id か None)]
        self.hist = list(hist)


def _patch(bf, monkeypatch, db, stop_after=None, stop=None):
    def with_db(env, fn):
        r = fn(_Cur(db))
        if stop_after is not None and sum(1 for s, _ in db.sql if s.startswith("UPDATE")) >= stop_after:
            Path(stop).write_text("")
        return r
    monkeypatch.setattr(bf, "with_db", with_db)


def _updates(db):
    return [s for s, _ in db.sql if s.startswith("UPDATE")]


def test_find_reads_only_and_update_writes_found_rows_with_the_zero_guard(bf):
    db = _Db([(1, 11), (2, None), (3, 33)])
    zero, pairs = bf.find_chunk(_Cur(db), 0, 10)
    assert (zero, pairs) == (3, {1: 11, 3: 33})
    assert db.sql[0][0] == "SET SESSION TRANSACTION READ ONLY"
    assert "crawl_id = 0" in bf.VIDEO_SQL and not bf.VIDEO_SQL.startswith("UPDATE")
    # MariaDB の UNHEX(SHA2('https://e.example/', 256)) と同じ値
    assert bf.url_sha256("https://e.example/").hex() == __import__("hashlib").sha256(b"https://e.example/").hexdigest()
    assert bf.update_chunk(_Cur(db), pairs) == 2
    up = _updates(db)[0]
    assert up == ("UPDATE crawl_video SET crawl_id = CASE id WHEN 1 THEN 11 WHEN 3 THEN 33 END "
                  "WHERE id IN (1,3) AND crawl_id = 0")
    assert not any("UPDATE crawl " in s or s.startswith("UPDATE crawl SET") for s, _ in db.sql)
    assert bf.update_chunk(_Cur(db), {}) == 0 and len(_updates(db)) == 1


def test_apply_writes_by_chunk_waits_for_history_and_resumes_from_the_cursor(bf, monkeypatch, tmp_path):
    cur, stop = tmp_path / "c", tmp_path / "s"
    a = bf.parse_args(["--apply", "--from", "0", "--to", "50", "--chunk", "20", "--pause-s", "0",
                       "--cursor", str(cur), "--stop", str(stop)])
    db = _Db([(5, 55), (25, None), (26, 66), (45, 77)], hist=("300000", "x", "10"))   # 多い → 読めない → 下がった
    _patch(bf, monkeypatch, db)
    slept = []
    tot = bf.run(a, {}, sleep=slept.append)
    assert tot == {"zero": 4, "found": 3, "written": 3}
    assert slept == [20, 20] and cur.read_text() == "50"
    assert [u.split("WHERE")[1] for u in _updates(db)] == [" id IN (5) AND crawl_id = 0", " id IN (26) AND crawl_id = 0",
                                                          " id IN (45) AND crawl_id = 0"]
    db2 = _Db([(45, 77)])
    _patch(bf, monkeypatch, db2)
    cur.write_text("40")
    assert bf.run(a, {}, sleep=slept.append)["written"] == 1
    assert [p for s, p in db2.sql if s.startswith("SELECT id, page_url")] == [(40, 50)]


def test_stop_mark_leaves_the_cursor(bf, monkeypatch, tmp_path):
    cur, stop = tmp_path / "c", tmp_path / "s"
    a = bf.parse_args(["--apply", "--from", "0", "--to", "100", "--chunk", "20", "--pause-s", "0",
                       "--cursor", str(cur), "--stop", str(stop)])
    db = _Db([(i, i + 1000) for i in range(0, 100, 10)])
    _patch(bf, monkeypatch, db, stop_after=2, stop=stop)
    bf.run(a, {}, sleep=lambda s: None)
    assert cur.read_text() == "40" and stop.exists() and len(_updates(db)) == 2


def test_count_only_writes_nothing(bf, monkeypatch, tmp_path):
    a = bf.parse_args(["--from", "0", "--to", "40", "--chunk", "20"])
    db = _Db([(1, 2), (30, None)])
    _patch(bf, monkeypatch, db)
    assert bf.run(a, {}, sleep=lambda s: None) == {"zero": 2, "found": 1, "written": 0}
    assert not _updates(db) and not any(s.startswith("SELECT VARIABLE_VALUE") for s, _ in db.sql)
    with pytest.raises(SystemExit):
        bf.parse_args(["--apply", "--from", "0", "--to", "1"])
