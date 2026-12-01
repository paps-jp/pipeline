"""embed-write が shard を flush してから face-person-link の待ち行列に入れることの回帰テスト。

守りたいこと:
  - link の待ち行列へ入れるのは、 その顔の shard を flush した後 (以前は flush 前に 1 件ずつ入れていて、
    link が CIFS 越しにまだ 0 の行を読み、 重心 0 の person を作っていた。 2026-12-01 に実測)
  - flush できなかった shard の顔は link の待ち行列に入れず、 書き込み待ち行列からも消さない
  - link の待ち行列に入れられなかったら、 書き込み待ち行列から消さない (deadlock は数回やり直す)
  - batch の途中で shard が満杯になって次の shard に移った場合、 満杯の shard の顔も入れる
  - 再計算 (同じ行への上書き) の顔も、 上書きした shard を flush してから入れる

plugin は非公開リポジトリの入れ子 clone なので、 未配置なら skip する。
"""

from __future__ import annotations

import importlib.util
import pathlib

import pytest

_PLUGIN = (pathlib.Path(__file__).resolve().parents[1]
           / "plugins" / "embed_write" / "writer_main.py")
pytestmark = pytest.mark.skipif(not _PLUGIN.exists(), reason="embed_write plugin が未配置")

np = pytest.importorskip("numpy")


@pytest.fixture(scope="module")
def m():
    spec = importlib.util.spec_from_file_location("embed_write_flush_order_under_test", _PLUGIN)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Deadlock(Exception):
    def __init__(self):
        super().__init__(1213, "Deadlock found when trying to get lock; try restarting transaction")


class _DB:
    def __init__(self, queue, index=None):
        self.queue = queue            # [(face_id, media_type, emb_bytes, norm)]
        self.index = dict(index or {})  # face_id -> (shard_id, row_index)
        self.events: list[tuple] = []
        self.next_shard = 10
        self.shard_size: dict[int, int] = {}
        self.link_failures: list[Exception] = []  # 先頭から順に link INSERT で投げる

    def cursor(self, dictionary=False):
        return _Cur(self, dictionary)

    def close(self):
        pass


class _Cur:
    def __init__(self, db, dictionary):
        self.db, self.dictionary = db, dictionary
        self.rows, self.lastrowid, self.rowcount = [], None, 0

    def execute(self, sql, params=()):
        s = " ".join(sql.split())
        db = self.db
        if s == "SELECT 1":
            self.rows = [(1,)]
        elif s.startswith("SELECT face_id, media_type, embedding, norm FROM crawl_embedding_write_queue"):
            self.rows = list(db.queue)
        elif s.startswith("SELECT face_id, shard_id, row_index FROM crawl_embedding_index"):
            self.rows = [(f, *db.index[f]) for f in params if f in db.index]
        elif s.startswith("SELECT id, size FROM crawl_embedding_shard WHERE media_type"):
            self.rows = []
        elif s.startswith("SELECT size FROM crawl_embedding_shard WHERE id"):
            self.rows = [(db.shard_size.get(params[0], 4),)]
        elif s.startswith("INSERT INTO crawl_embedding_shard"):
            self.lastrowid = db.next_shard
            db.shard_size[db.next_shard] = params[0]
            db.next_shard += 1
        elif s.startswith("INSERT INTO crawl_embedding_index"):
            db.index[params[0]] = (params[1], params[2])
            db.events.append(("index", params[0], params[1]))
        elif s.startswith("INSERT IGNORE INTO face_person_link_queue"):
            if db.link_failures:
                raise db.link_failures.pop(0)
            db.events.append(("link", tuple(params)))
        elif s.startswith("DELETE FROM crawl_embedding_write_queue"):
            db.events.append(("delete", tuple(params)))
            self.rowcount = len(params)
        elif s.startswith("UPDATE crawl_embedding_write_queue SET state='failed'"):
            db.events.append(("failed", params[-1]))
        else:
            self.rows = []

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows

    def close(self):
        pass


class _MM:
    def __init__(self, db, path, size, fail):
        self.db, self.path, self.fail = db, path, fail
        self.arr = np.zeros((size, 512), dtype=np.float32)

    def __setitem__(self, k, v):
        self.arr[k] = v

    def __getitem__(self, k):
        return self.arr[k]

    def flush(self):
        if pathlib.Path(self.path).name in self.fail:
            raise OSError("flush failed")
        self.db.events.append(("flush", pathlib.Path(self.path).name))


class _Legacy:
    def __init__(self, db, fail=()):
        self.db, self.fail = db, set(fail)

    def open_memmap(self, path, size, mode):
        return _MM(self.db, path, size, self.fail)


def _state(db, tmp_path, *, chunk=4, fail=()):
    for sid in (1, 2, 3):  # 再計算テスト用の既存 shard
        (tmp_path / f"emb_shard_{sid}.bin").write_bytes(b"")
    return {
        "legacy_pipeline": _Legacy(db, fail), "db": db, "db_cfg": {},
        "emb_output_dir": str(tmp_path),
        "embed_media_config": {"image": {"CHUNK_SIZE": chunk}},
        "shard_state": {}, "reopen_mm": {}, "reopen_order": [], "reopen_max": 4,
        "inplace_recompute": True, "interval_s": 1, "batch_size": 100,
        "control_url": "http://x", "workload_slug": "embed-write", "counter": 0,
        "hostname": "t",
    }


def _row(fid):
    return (fid, "image", np.full(512, 0.1, dtype=np.float32).tobytes(), 1.0)


@pytest.fixture(autouse=True)
def _no_side_effects(m, monkeypatch):
    monkeypatch.setattr(m, "_self_enqueue_next_tick", lambda *a: None)
    monkeypatch.setattr(m.time, "sleep", lambda s: None)


def _kinds(db):
    return [e[0] for e in db.events]


def _linked(db):
    return [f for e in db.events if e[0] == "link" for f in e[1]]


def _deleted(db):
    return [f for e in db.events if e[0] == "delete" for f in e[1]]


def test_link_enqueue_comes_after_flush(m, tmp_path):
    db = _DB([_row(1), _row(2), _row(3)])
    out = m.process({}, None, _state(db, tmp_path))
    k = _kinds(db)
    assert k.index("flush") < k.index("link")
    # 索引はすべて flush 前、 link はまとめて 1 回
    assert all(i < k.index("flush") for i, x in enumerate(k) if x == "index")
    assert k.count("link") == 1
    assert sorted(_linked(db)) == [1, 2, 3]
    assert k.index("link") < k.index("delete")
    assert sorted(_deleted(db)) == [1, 2, 3]
    assert out["link_enqueued"] == 3


def test_unflushed_shard_is_not_enqueued_nor_deleted(m, tmp_path):
    db = _DB([_row(1), _row(2)])
    out = m.process({}, None, _state(db, tmp_path, fail={"emb_shard_10.bin"}))
    assert _linked(db) == []
    assert _deleted(db) == []
    assert out["link_held_unflushed"] == 2
    assert "failed" not in _kinds(db)  # 失敗扱いにせず claimed のまま残す


def test_link_enqueue_error_keeps_write_queue_rows(m, tmp_path):
    db = _DB([_row(1), _row(2)])
    db.link_failures = [RuntimeError("boom")]
    out = m.process({}, None, _state(db, tmp_path))
    assert _deleted(db) == []
    assert "boom" in out["link_enqueue_error"]


def test_link_deadlock_is_retried(m, tmp_path):
    db = _DB([_row(1), _row(2)])
    db.link_failures = [_Deadlock()]
    out = m.process({}, None, _state(db, tmp_path))
    assert sorted(_linked(db)) == [1, 2]
    assert sorted(_deleted(db)) == [1, 2]
    assert "link_enqueue_error" not in out


def test_roll_mid_batch_enqueues_faces_of_full_shard(m, tmp_path):
    # shard の大きさ 2 に 3 件 → 1, 2 は shard 10 (満杯で flush)、 3 は shard 11
    db = _DB([_row(1), _row(2), _row(3)])
    m.process({}, None, _state(db, tmp_path, chunk=2))
    assert db.index[1][0] == 10 and db.index[3][0] == 11
    k = _kinds(db)
    flushes = [e[1] for e in db.events if e[0] == "flush"]
    assert "emb_shard_10.bin" in flushes and "emb_shard_11.bin" in flushes
    assert sorted(_linked(db)) == [1, 2, 3]
    assert max(i for i, x in enumerate(k) if x == "flush") < k.index("link")


def test_roll_then_new_shard_flush_fails_only_holds_new_faces(m, tmp_path):
    db = _DB([_row(1), _row(2), _row(3)])
    out = m.process({}, None, _state(db, tmp_path, chunk=2, fail={"emb_shard_11.bin"}))
    assert sorted(_linked(db)) == [1, 2]
    assert sorted(_deleted(db)) == [1, 2]
    assert out["link_held_unflushed"] == 1


def test_inplace_recompute_enqueued_after_its_flush(m, tmp_path):
    db = _DB([_row(5)], index={5: (2, 1)})
    out = m.process({}, None, _state(db, tmp_path))
    assert out["inplace"] == 1
    k = _kinds(db)
    assert ("flush", "emb_shard_2.bin") in db.events
    assert db.events.index(("flush", "emb_shard_2.bin")) < k.index("link")
    assert _linked(db) == [5] and _deleted(db) == [5]


def test_inplace_flush_failure_holds(m, tmp_path):
    db = _DB([_row(5), _row(6)], index={5: (2, 1)})
    out = m.process({}, None, _state(db, tmp_path, fail={"emb_shard_2.bin"}))
    assert _linked(db) == [6]
    assert _deleted(db) == [6]
    assert out["link_held_unflushed"] == 1
