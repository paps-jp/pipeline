"""face-person-link が「読めなかった顔」を成功扱いにして捨てないことの回帰テスト。

守りたいこと:
  - shard が読めない顔は `_error` 付き (= 失敗、 待ち行列に残る) で返し、 person を作らない
    (以前は skip=shard_read_failed の成功扱いで、 顔が person 無しのまま待ち行列から消えた。
     hall のマウント失敗で 2026-11-17〜12-01 に約 929 万件)
  - shard の置き場が空 (= マウントが外れている) なら DB を書く前に batch ごと失敗させる。 setup も失敗させる
  - 0 で読めた行 (embed-write の flush 前) では person を作らない。 batch の最後に 1 回だけ読み直し、
    読めたら処理する。 まだ 0 なら `_error`
  - 読み直しの最中に例外が出ても外へ出さない (他の顔は書き込み済みなので、 batch ごと失敗にすると
    retry で person が二重に作られる)
  - executor は `_error` 付きの dict を success=False にする
  - ただし書き込みが終わった古い shard の 0 行は待っても埋まらないので、 失敗にせず
    skip=zero_vector_permanent で終える (2026-12-10: emb_shard_21 の全 0 行を指す顔 17,176 件が
    失敗 → autoreset を 1 時間ごとに繰り返し、 約 5 万回/時を空費していた)。 最新の shard が
    分からないときは従来どおり失敗で返す

plugin は非公開リポジトリの入れ子 clone なので、 未配置なら skip する。
"""

from __future__ import annotations

import importlib.util
import pathlib

import pytest

_PLUGIN = (pathlib.Path(__file__).resolve().parents[1]
           / "plugins" / "face_person_link" / "link_main.py")
pytestmark = pytest.mark.skipif(not _PLUGIN.exists(), reason="face_person_link plugin が未配置")


@pytest.fixture(scope="module")
def m():
    pytest.importorskip("httpx")
    pytest.importorskip("numpy")
    spec = importlib.util.spec_from_file_location("face_person_link_unreadable_under_test", _PLUGIN)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Cur:
    def __init__(self, db):
        self.db, self.rows = db, []

    def execute(self, sql, params=()):
        s = " ".join(sql.split())
        if s.startswith("SELECT face_id, shard_id, row_index FROM crawl_embedding_index"):
            self.rows = [(f, 0, f) for f in params if f in self.db.indexed]
        elif s.startswith("SELECT shard_id, row_index FROM crawl_embedding_index"):
            f = params[0]
            self.rows = [(0, f)] if f in self.db.indexed else []
        elif s.startswith("SELECT id, image_id, video_id, movie_id, person_id FROM crawl_face"):
            self.rows = [(f, 1, None, None, None) for f in params]
        elif s.startswith("SELECT image_id, video_id, movie_id, person_id FROM crawl_face"):
            self.rows = [(1, None, None, None)]
        else:
            self.rows = []

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def close(self):
        pass


class _Db:
    def __init__(self, indexed):
        self.indexed = set(indexed)

    def cursor(self):
        return _Cur(self)


class _T:
    def __init__(self, pk):
        self.pk = str(pk)


def _vec(kind):
    import numpy as np
    if kind == "ok":
        v = np.zeros(512, np.float32)
        v[0] = 1.0
        return v
    if kind == "zero":
        return np.zeros(512, np.float32)
    if kind == "nan":
        v = np.zeros(512, np.float32)
        v[0] = float("nan")
        return v
    return None  # "fail" = 読めない


@pytest.fixture()
def env(m, monkeypatch, tmp_path):
    """faiss は候補ゼロ (= 新しい person)、 書き込みは記録だけ。 reads[fid] は読むたびに先頭から消費する。"""
    store = tmp_path / "embeds"
    store.mkdir()
    (store / "emb_shard_0.bin").write_bytes(b"\0" * 2048)
    rec = {"created": [], "sleeps": [], "faiss": 0, "reads": {}}

    def load(state, shard_id, row_index):
        seq = rec["reads"][row_index]
        return _vec(seq.pop(0) if len(seq) > 1 else seq[0])

    def faiss(state, emb, topk):
        rec["faiss"] += 1
        return [], []

    def create(state, emb, face_id, is_video):
        rec["created"].append(face_id)
        return 1000 + face_id

    monkeypatch.setattr(m, "_ensure_db", lambda state: state["db"])
    monkeypatch.setattr(m, "_load_shard_embedding", load)
    monkeypatch.setattr(m, "_faiss_knn", faiss)
    monkeypatch.setattr(m, "_create_new_person", create)
    monkeypatch.setattr(m, "_assign_face_to_person", lambda *a: None)
    monkeypatch.setattr(m, "_update_person_stats", lambda *a: None)
    monkeypatch.setattr(m, "_update_person_appearance", lambda *a: None)
    monkeypatch.setattr(m.time, "sleep", lambda s: rec["sleeps"].append(s))

    def state(indexed, **kw):
        st = {"db": _Db(indexed), "shard_dir": str(store), "topk": 10, "counter": 0,
              "rerank_exact": True, "respect_anchors": False, "zero_retry_wait_s": 2.0,
              "shard_fail_streak": 0, "faiss_fail_streak": 0, "faiss_api_url": "x",
              "threshold_image": 0.75, "threshold_video": 0.65}
        st.update(kw)
        return st

    rec["state"] = state
    rec["store"] = store
    return rec


def test_usable_vector(m):
    assert m._usable_vector(_vec("ok"))
    assert not m._usable_vector(_vec("zero"))
    assert not m._usable_vector(_vec("nan"))


def test_shard_store_present(m, tmp_path):
    assert not m._shard_store_present(str(tmp_path / "nope"))
    assert not m._shard_store_present(str(tmp_path))          # マウントが外れた空のフォルダー
    (tmp_path / "other.txt").write_text("x")
    assert not m._shard_store_present(str(tmp_path))
    (tmp_path / "emb_shard_3.bin").write_bytes(b"")
    assert m._shard_store_present(str(tmp_path))


def test_unreadable_face_fails_instead_of_skip(m, env):
    env["reads"].update({1: ["fail"], 2: ["ok"]})
    out = m.process_batch([_T(1), _T(2)], None, env["state"]({1, 2}))
    assert out[0]["retry"] == "shard_read_failed" and "_error" in out[0] and "skip" not in out[0]
    assert out[1]["action"] == "created"
    assert env["created"] == [2]                                 # 読めない顔の person は作らない


def test_empty_store_fails_whole_batch_before_writing(m, env):
    for p in env["store"].iterdir():
        p.unlink()
    env["reads"].update({1: ["fail"], 2: ["ok"]})
    st = env["state"]({1, 2})
    with pytest.raises(m.ShardStoreUnavailable):
        m.process_batch([_T(1), _T(2)], None, st)
    assert env["created"] == [] and env["faiss"] == 0             # 1 行も書いていない
    assert st["shard_fail_streak"] == 1 and env["sleeps"]         # backoff している
    with pytest.raises(m.ShardStoreUnavailable):
        m.process(_T(1), None, st)


def test_setup_refuses_empty_store(m, tmp_path):
    empty = tmp_path / "embeds"
    empty.mkdir()
    envf = tmp_path / ".env"
    envf.write_text(f"DB_HOST=h\nDB_PORT=3306\nDB_USER=u\nDB_PASS=p\nFAISS_EMBEDS_DIR={empty}\n",
                    encoding="utf-8")
    with pytest.raises(m.ShardStoreUnavailable):
        m.setup(db_env_file=str(envf))


def test_zero_vector_is_reread_at_end_of_batch(m, env):
    env["reads"].update({1: ["zero", "ok"], 2: ["ok"]})
    out = m.process_batch([_T(1), _T(2)], None, env["state"]({1, 2}))
    assert out[0]["action"] == "created" and out[0].get("reread") is True and "_error" not in out[0]
    assert out[1]["action"] == "created"
    assert sorted(env["created"]) == [1, 2]
    assert len(env["sleeps"]) == 1 and 0 < env["sleeps"][0] <= 2.0


def test_zero_vector_still_zero_fails(m, env):
    env["reads"].update({1: ["zero"], 2: ["ok"]})
    out = m.process_batch([_T(1), _T(2)], None, env["state"]({1, 2}))
    assert out[0]["retry"] == "zero_vector" and "_error" in out[0]
    assert env["created"] == [2]                                 # 重心 0 の person を作らない


def test_reread_error_does_not_fail_written_faces(m, env, monkeypatch):
    env["reads"].update({1: ["zero", "ok"], 2: ["ok"]})
    calls = {"n": 0}

    def faiss(state, emb, topk):
        calls["n"] += 1
        return ([], []) if calls["n"] == 1 else None             # 読み直しの回だけ FAISS 不通

    monkeypatch.setattr(m, "_faiss_knn", faiss)
    out = m.process_batch([_T(1), _T(2)], None, env["state"]({1, 2}))
    assert out[1]["action"] == "created"                          # 書いた顔は成功のまま
    assert out[0]["retry"] == "zero_vector" and "_error" in out[0]
    assert env["created"] == [2]


def test_process_single_zero_vector_fails(m, env):
    env["reads"].update({7: ["zero"]})
    out = m.process(_T(7), None, env["state"]({7}))
    assert out["retry"] == "zero_vector" and "_error" in out
    assert env["created"] == []


def test_executor_treats_retry_as_failure(m, env):
    from pipeline.executors.python_module import PythonModuleExecutor

    env["reads"].update({1: ["fail"], 2: ["ok"]})
    ex = PythonModuleExecutor.__new__(PythonModuleExecutor)
    ex._module = m
    ex._module_name = "link_main"
    ex._state = env["state"]({1, 2})
    res = ex.run_batch([_T(1), _T(2)], None)
    assert [r.success for r in res] == [False, True]
    assert "shard_read_failed" in res[0].error


# ------------------------------------------ 古い shard の 0 は待たずに終える --

def _old_shard_state(env, indexed, newest):
    """フィクスチャの顔は全部 shard 0。 最新 shard を newest にしておく (cache 済み扱い)。"""
    import time as _t
    return env["state"](indexed, newest_shard_id=newest, newest_shard_at=_t.monotonic())


def test_zero_in_old_shard_is_final_skip_not_failure(m, env):
    env["reads"].update({1: ["zero"], 2: ["ok"]})
    out = m.process_batch([_T(1), _T(2)], None, _old_shard_state(env, {1, 2}, newest=311))
    assert out[0]["skip"] == "zero_vector_permanent" and "_error" not in out[0]
    assert out[0]["zero_shard"] == 0
    assert out[1]["action"] == "created"
    assert env["created"] == [2]                                 # 重心 0 の person は作らない
    assert env["sleeps"] == []                                   # 読み直しを待たない


def test_zero_in_recent_shard_still_retries(m, env):
    """書き込み中 (と 1 つ前) の shard の 0 は flush 待ちかもしれないので従来どおり。"""
    env["reads"].update({1: ["zero"]})
    out = m.process_batch([_T(1)], None, _old_shard_state(env, {1}, newest=1))
    assert out[0]["retry"] == "zero_vector" and "_error" in out[0]


def test_unknown_newest_shard_keeps_old_behaviour(m, env):
    """最新 shard を読めない (DB が行を返さない) なら古さを判定しない。"""
    env["reads"].update({1: ["zero"]})
    out = m.process_batch([_T(1)], None, env["state"]({1}))
    assert out[0]["retry"] == "zero_vector" and "_error" in out[0]


def test_process_single_zero_in_old_shard_is_final(m, env):
    env["reads"].update({7: ["zero"]})
    out = m.process(_T(7), None, _old_shard_state(env, {7}, newest=311))
    assert out["skip"] == "zero_vector_permanent" and "_error" not in out
    assert env["created"] == []


def test_executor_treats_final_zero_as_success(m, env):
    from pipeline.executors.python_module import PythonModuleExecutor

    env["reads"].update({1: ["zero"], 2: ["ok"]})
    ex = PythonModuleExecutor.__new__(PythonModuleExecutor)
    ex._module = m
    ex._module_name = "link_main"
    ex._state = _old_shard_state(env, {1, 2}, newest=311)
    res = ex.run_batch([_T(1), _T(2)], None)
    assert [r.success for r in res] == [True, True]             # 待ち行列から消える
