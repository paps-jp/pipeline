"""identity-expand: 一致したページの画像を、語の索引 (pages.parquet の画像 ID) から引いて顔に結ぶ
(identity personing 設計 §7.11 の流れ 4) を固定する。

- 索引の pages.parquet の読み方は page-keyword-compact の決まりどおり (month= のある月は day= を読まない。tick も読む)
- ページ → 画像 ID → 顔 を引き、identity_text_face に書いて判定する。顔が 2 つのページに載っていれば強いほうのページ
- 手がかりのあるページだけ・その相談者のページだけを結ぶ。索引に無いページは顔なしで進みだけ書く
- 1 ページは 2 回で終わり (2 回目は index_link_recheck_s 秒後。あとから検出された顔を拾う)。手がかりが強くなったら結び直し、
  手がかりが無くなったページの進みは消す
- 時間切れ・索引の読み取りの失敗は left にして次の巡で続ける
- 正解・しきい値が変わった相談者は、まだ判定の無い顔を判定し直す (初回は全員、時間切れなら続きから)
- index_link_mode=1 のときだけ動く。既定は止めておく
"""

from __future__ import annotations

import importlib.util
import sys
import time
from pathlib import Path

import numpy as np
import pytest

_IE = Path(__file__).resolve().parents[1] / "plugins" / "identity_expand" / "identity_main.py"
pytestmark = pytest.mark.skipif(not _IE.exists(), reason="plugins リポジトリ未チェックアウト")
K, K2 = "k" * 32, "j" * 32


def _has(mod: str) -> bool:
    if mod in sys.modules:
        return True
    try:
        return importlib.util.find_spec(mod) is not None
    except (ImportError, ValueError):
        return False


needs_duck = pytest.mark.skipif(not (_has("duckdb") and _has("pyarrow")), reason="DuckDB / pyarrow が無い")


@pytest.fixture(scope="module")
def m():
    spec = importlib.util.spec_from_file_location("identity_expand_index_link_test", _IE)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _pages_file(path, rows):
    """rows = [(crawl_id, [画像 ID])]"""
    import pyarrow as pa
    import pyarrow.parquet as pq
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"crawl_id": pa.array([r[0] for r in rows], pa.int64()),
                             "site": pa.array(["ex"] * len(rows), pa.string()),
                             "n_terms": pa.array([3] * len(rows), pa.uint16()),
                             "image_ids": pa.array([r[1] for r in rows], pa.list_(pa.int64()))}), str(path))


def _ident(**kw):
    d = {"paused": False, "G": np.ones((3, 4), dtype=np.float32), "N": None, "aliases": [("山田花子", "山田花子")],
         "self": [1, 2, 3], "not": [], "refs": [], "excluded": set()}
    d.update(kw)
    return d


class FakeDb:
    def __init__(self):
        self.clue: dict[tuple[str, int], int] = {}          # identity_text_page の (相談者, ページ) → 手がかりの強さ
        self.link: dict[tuple[str, int], tuple] = {}        # identity_index_link (version, clue, passes, images, faces, at)
        self.faces: dict[int, int] = {}                     # crawl_face: 顔 → 画像
        self.text_face: dict[tuple[str, int], tuple[int, int]] = {}   # (相談者, 顔) → (ページ, 強さ)
        self.matched: set[tuple[str, int]] = set()          # identity_match のある (相談者, 顔)
        self.sql: list[str] = []

    def q(self, db, sql, params=()):
        self.sql.append(sql.split()[0] + " " + sql.split("FROM")[1].split()[0] if "FROM" in sql else sql[:30])
        s = " ".join(sql.split())
        if s.startswith("SELECT h.identity_key, h.crawl_id, MAX("):
            assert "HAVING MAX(" in s and "> 0" in s
            return [(k, c, v) for (k, c), v in self.clue.items() if k in params and v > 0]
        if s.startswith("SELECT identity_key, crawl_id, clue, passes, checked_at FROM identity_index_link"):
            ver, keys = params[0], params[1:]
            return [(k, c, v[1], v[2], v[5]) for (k, c), v in self.link.items() if v[0] == ver and k in keys]
        if s.startswith("SELECT id, image_id FROM crawl_face WHERE image_id IN"):
            return [(f, i) for f, i in self.faces.items() if i in params]
        if s.startswith("SELECT tf.face_id FROM identity_text_face tf LEFT JOIN identity_match m"):
            key, last = params
            ids = sorted(f for (k, f) in self.text_face if k == key and f > last and (k, f) not in self.matched)
            return [(f,) for f in ids[:5000]]
        raise AssertionError(sql)

    def exec(self, db, sql, params=()):
        s = " ".join(sql.split())
        if s.startswith("DELETE FROM identity_index_link WHERE identity_key = ? AND crawl_id IN"):
            key, cids = params[0], params[1:]
            return sum(1 for c in cids if self.link.pop((key, c), None) is not None)
        raise AssertionError(sql)

    def exec_many(self, db, sql, rows):
        if "INSERT INTO identity_text_face" in sql:
            for k, f, c, s in rows:
                old = self.text_face.get((k, f))
                self.text_face[(k, f)] = (old[0], max(old[1], s)) if old else (c, s)      # strength は GREATEST
        elif "INSERT INTO identity_index_link" in sql:
            for k, c, ver, clue, passes, images, faces, at in rows:
                self.link[(k, c)] = (ver, clue, passes, images, faces, at)
        else:
            raise AssertionError(sql)


@pytest.fixture
def env(m, tmp_path, monkeypatch):
    fdb = FakeDb()
    monkeypatch.setattr(m, "_q", fdb.q)
    monkeypatch.setattr(m, "_exec", fdb.exec)
    monkeypatch.setattr(m, "_exec_many", fdb.exec_many)
    judged: list[tuple[str, tuple[int, ...]]] = []

    def write_candidates(state, db, key, ident, cand, rule, index_version):
        assert rule == "page" and index_version is None
        judged.append((key, tuple(sorted(cand))))
        return {"candidates": len(cand), "auto": 0, "review": len(cand)}
    monkeypatch.setattr(m, "write_candidates", write_candidates)
    state = {"index_root": str(tmp_path), "index_memory_limit": "256MB", "index_threads": 1, "index_link_budget_s": 30,
             "index_link_batch": 1000, "index_link_recheck_s": 86400, "auto_threshold": 0.6, "review_floor": 0.6,
             "text_floor": 0.2, "text_floor_weak": 0.5}
    return fdb, state, tmp_path, judged


def test_kw_page_files_skip_days_of_merged_months(m, tmp_path):
    for p in ("month=2026-10/pages-0000.parquet", "month=2026-10/terms-0000.parquet", "day=2026-10-31/hour=23/pages.parquet",
              "day=2026-11-01/hour=00/pages.parquet", "day=2026-11-01/hour=00/terms.parquet",
              "work/2026-11-01/01/pages-1-1.parquet", "work/2026-11-01/01/terms-1-1.parquet"):
        (tmp_path / p).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / p).write_bytes(b"")
    got = [Path(f).relative_to(tmp_path).as_posix() for f in m.kw_page_files(str(tmp_path))]
    assert got == ["month=2026-10/pages-0000.parquet", "day=2026-11-01/hour=00/pages.parquet",
                   "work/2026-11-01/01/pages-1-1.parquet"]


@needs_duck
def test_page_image_ids_merges_the_same_page_from_two_files(m, tmp_path):
    import duckdb
    _pages_file(tmp_path / "day=2026-11-23/hour=00/pages.parquet", [(1, [10, 11]), (2, []), (4, [40])])
    _pages_file(tmp_path / "work/2026-11-23/01/pages-1-1.parquet", [(1, [11, 12])])
    con = duckdb.connect()
    got = m.page_image_ids(con, m.kw_page_files(str(tmp_path)), [1, 2, 3])
    assert got == {1: {10, 11, 12}, 2: set()}            # 3 は索引に無い。4 は聞いていない
    assert m.page_image_ids(con, [], [1]) == {} and m.page_image_ids(con, m.kw_page_files(str(tmp_path)), []) == {}


@needs_duck
def test_link_index_faces_links_page_images_to_faces_and_judges_them(m, env):
    fdb, state, root, judged = env
    _pages_file(root / "day=2026-11-23/hour=00/pages.parquet", [(1, [10, 11]), (2, [11, 12]), (4, [10])])
    fdb.clue = {(K, 1): m.STRONG, (K, 2): m.WEAK, (K, 3): m.WEAK,      # 3 は索引に無いページ
                (K, 5): 0,                                             # 手がかりの無いページ (サイト共通の欄など)
                (K2, 4): m.STRONG}                                     # 正解の無い相談者のページ
    fdb.faces = {100: 10, 101: 11, 102: 12, 103: 99}
    idents = {K: _ident(), K2: _ident(G=np.zeros((0, 4), dtype=np.float32))}
    st = m.link_index_faces(state, None, idents, time.time() + 60)
    assert fdb.text_face == {(K, 100): (1, m.STRONG), (K, 101): (1, m.STRONG),     # 2 つのページに載る顔は強いほうのページ
                             (K, 102): (2, m.WEAK)}
    assert judged == [(K, (100, 101, 102))]
    assert {k: v[:5] for k, v in fdb.link.items()} == {
        (K, 1): (m.INDEX_LINK_VERSION, m.STRONG, 1, 2, 2), (K, 2): (m.INDEX_LINK_VERSION, m.WEAK, 1, 2, 2),
        (K, 3): (m.INDEX_LINK_VERSION, m.WEAK, 1, 0, 0)}
    assert (st["pages"], st["absent"], st["images"], st["faces"], st["review"], st["left"]) == (3, 1, 4, 3, 3, 0)
    # すぐもう 1 度呼んでも何もしない
    st = m.link_index_faces(state, None, idents, time.time() + 60)
    assert st["pages"] == 0 and len(judged) == 1


@needs_duck
def test_link_index_faces_looks_a_page_up_twice_then_stops(m, env):
    fdb, state, root, judged = env
    _pages_file(root / "day=2026-11-23/hour=00/pages.parquet", [(1, [10])])
    fdb.clue = {(K, 1): m.WEAK}
    fdb.faces = {100: 10}
    idents = {K: _ident()}
    m.link_index_faces(state, None, idents, time.time() + 60)
    assert fdb.link[(K, 1)][2] == 1
    fdb.faces[104] = 10                                   # あとから検出された顔
    old = fdb.link[(K, 1)]
    fdb.link[(K, 1)] = (*old[:5], time.time() - 86401)    # recheck 秒たった
    st = m.link_index_faces(state, None, idents, time.time() + 60)
    assert st["pages"] == 1 and (K, 104) in fdb.text_face and fdb.link[(K, 1)][2] == 2
    fdb.link[(K, 1)] = (*fdb.link[(K, 1)][:5], time.time() - 10 * 86400)
    assert m.link_index_faces(state, None, idents, time.time() + 60)["pages"] == 0      # 2 回引いたら終わり
    # 手がかりが強くなったら、終わったページも結び直す (顔の強さが上がる)
    fdb.clue[(K, 1)] = m.STRONG
    st = m.link_index_faces(state, None, idents, time.time() + 60)
    assert st["pages"] == 1 and fdb.text_face[(K, 100)] == (1, m.STRONG) and fdb.link[(K, 1)][1:3] == (m.STRONG, 2)
    # 手がかりが無くなったページ (語を消した・サイト共通の欄と分かった) は進みを消す。また付いたら結び直す
    fdb.clue[(K, 1)] = 0
    st = m.link_index_faces(state, None, idents, time.time() + 60)
    assert st["dropped"] == 1 and st["pages"] == 0 and fdb.link == {}
    fdb.clue[(K, 1)] = m.WEAK
    assert m.link_index_faces(state, None, idents, time.time() + 60)["pages"] == 1 and fdb.link[(K, 1)][2] == 1
    # 版が違う進みは無いものとして、最初から
    fdb.link[(K, 1)] = (m.INDEX_LINK_VERSION - 1, m.WEAK, 2, 1, 1, time.time())
    assert m.link_index_faces(state, None, idents, time.time() + 60)["pages"] == 1
    assert fdb.link[(K, 1)][0] == m.INDEX_LINK_VERSION


def test_link_index_faces_skips_identities_without_labels_or_aliases(m, env):
    fdb, state, _root, judged = env
    fdb.clue = {(K, 1): m.STRONG}
    for ident in (_ident(paused=True), _ident(G=np.zeros((0, 4), dtype=np.float32)), _ident(aliases=[])):
        st = m.link_index_faces(state, None, {K: ident}, time.time() + 60)
        assert st["pages"] == 0
    assert fdb.sql == [] and judged == [] and fdb.link == {}


@needs_duck
def test_link_index_faces_resumes_after_running_out_of_time_or_a_read_failure(m, env, monkeypatch):
    fdb, state, root, judged = env
    _pages_file(root / "day=2026-11-23/hour=00/pages.parquet", [(1, [10]), (2, [11]), (3, [12])])
    fdb.clue = {(K, 1): m.WEAK, (K, 2): m.WEAK, (K, 3): m.WEAK}
    fdb.faces = {100: 10, 101: 11, 102: 12}
    idents = {K: _ident()}
    state["index_link_batch"] = 1
    state["index_link_budget_s"] = 10
    real = time.time
    t = {"now": real()}

    def clock():                       # 呼ぶたびに 4 秒進む: 1 ページ目は引けて、3 ページ目の前で時間切れ
        t["now"] += 4
        return t["now"]
    monkeypatch.setattr(m.time, "time", clock)
    st = m.link_index_faces(state, None, idents, t["now"] + 1000)
    monkeypatch.setattr(m.time, "time", real)
    assert st["left"] == 1 and 0 < st["pages"] < 3 and set(fdb.link) == {(K, c) for c in range(1, st["pages"] + 1)}
    st2 = m.link_index_faces(state, None, idents, time.time() + 60)
    assert st2["left"] == 0 and st["pages"] + st2["pages"] == 3 and len(fdb.link) == 3
    # 索引の読み取りの失敗 (まとめ直しの最中にファイルが消えた、など) は進みを書かずに次の巡へ
    fdb.clue[(K, 4)] = m.WEAK

    def boom(con, files, cids):
        raise OSError("gone")
    monkeypatch.setattr(m, "page_image_ids", boom)
    st = m.link_index_faces(state, None, idents, time.time() + 60)
    assert (st["errors"], st["left"], st["pages"]) == (1, 1, 0) and (K, 4) not in fdb.link


def test_rescore_text_faces_rejudges_unjudged_faces_when_labels_change(m, env, monkeypatch):
    fdb, state, _root, judged = env
    fdb.text_face = {(K, f): (1, m.WEAK) for f in (100, 101, 102)} | {(K2, 200): (2, m.STRONG)}
    fdb.matched = {(K, 101)}                           # もう判定がある顔は rescore_existing が受け持つ
    idents = {K: _ident(), K2: _ident(paused=True)}
    st = m.rescore_text_faces(state, None, idents, time.time() + 60)
    assert judged == [(K, (100, 102))] and (st["faces"], st["review"], st["left"]) == (2, 2, 0)   # 初回は全員。止めた相談者は見ない
    assert m.rescore_text_faces(state, None, idents, time.time() + 60)["faces"] == 0 and len(judged) == 1
    idents[K] = _ident(self=[1, 2, 3, 4])              # 職員が本人の正解を 1 つ足した
    assert m.rescore_text_faces(state, None, idents, time.time() + 60)["faces"] == 2 and len(judged) == 2
    state["text_floor"] = 0.25                         # しきい値が変わっても見直す
    assert m.rescore_text_faces(state, None, idents, time.time() + 60)["faces"] == 2
    idents[K2] = _ident()                              # 止めていた相談者が動き出した
    assert m.rescore_text_faces(state, None, idents, time.time() + 60)["faces"] == 1 and judged[-1] == (K2, (200,))
    # 時間切れなら「変わった」のままにして、次の巡で続ける
    idents[K] = _ident(self=[1, 2, 3, 4, 5])
    st = m.rescore_text_faces(state, None, idents, time.time() - 1)
    assert st["left"] == 1 and st["faces"] == 0
    assert m.rescore_text_faces(state, None, idents, time.time() + 60)["faces"] == 2


def test_run_pass_links_only_in_index_link_mode_and_stays_busy_while_left(m, monkeypatch):
    monkeypatch.setattr(m, "sync_labels", lambda state, db: {})
    monkeypatch.setattr(m, "load_aliases", lambda state, db: {K: m.prepare_aliases(["ハナコ"])})
    monkeypatch.setattr(m, "load_sitewide", lambda db: set())
    monkeypatch.setattr(m, "_faiss", lambda state: ([], None))
    monkeypatch.setattr(m, "match_new_faces", lambda state, db, idents, deadline: {"new_faces": 0, "auto": 0, "review": 0})
    monkeypatch.setattr(m, "sync_persons", lambda state, db, idents: {})
    monkeypatch.setattr(m, "daily_eval", lambda state, db, idents: 0)
    monkeypatch.setattr(m, "scan_text_hits", lambda state, db, aliases, deadline: {"scanned_to": 0})
    monkeypatch.setattr(m, "consume_page_candidates", lambda state, db, aliases, idents, deadline: {"left": 0})
    monkeypatch.setattr(m, "detect_sitewide", lambda state, db: {})
    monkeypatch.setattr(m, "refresh_alias_stats", lambda state, db, aliases: 0)
    order: list[str] = []
    left = {"link": 1, "re": 0}
    monkeypatch.setattr(m, "link_index_faces", lambda state, db, idents, deadline:
                        order.append("link") or {"pages": 4, "faces": 9, "left": left["link"]})
    monkeypatch.setattr(m, "scan_text_faces", lambda state, db, idents, deadline: order.append("scan") or {"sites_left": 0})
    monkeypatch.setattr(m, "rescore_text_faces", lambda state, db, idents, deadline:
                        order.append("rescore") or {"faces": 2, "left": left["re"]})
    state = {"auto_threshold": 0.6, "review_floor": 0.6, "text_floor": 0.2, "newface_batch": 100}
    _out, busy = m.run_pass(state, None, deadline=time.time() + 5)
    assert order == ["scan"] and not busy
    order.clear()
    state["index_link_mode"] = True
    out, busy = m.run_pass(state, None, deadline=time.time() + 5)
    # 結ぶ → 手がかりの無くなった顔を外す (scan_text_faces の頭) → 判定し直す、の順
    assert order == ["link", "scan", "rescore"] and busy
    assert out["link_pages"] == 4 and out["link_faces"] == 9 and out["retext_faces"] == 2 and "link_left" not in out
    left["link"] = 0
    assert not m.run_pass(state, None, deadline=time.time() + 5)[1]
    left["re"] = 1
    assert m.run_pass(state, None, deadline=time.time() + 5)[1]


def test_link_index_faces_says_why_it_did_nothing(m, env):
    """何もしないで戻るときも理由を返す (tick の記録に出す。2026-12-04 に 11-29 から 1 件も結んでいなかったのが
    記録から分からなかった)。"""
    fdb, state, _root, judged = env
    fdb.clue = {(K, 1): m.STRONG, (K, 2): m.WEAK}
    st = m.link_index_faces(state, None, {K: _ident(G=np.zeros((0, 4), dtype=np.float32))}, time.time() + 60)
    assert st["nokeys"] == 1 and st["want"] == 0
    st = m.link_index_faces(state, None, {K: _ident()}, time.time() - 1)       # 前の工程で時間が尽きていた
    assert (st["want"], st["todo"], st["late"], st["left"], st["pages"]) == (2, 2, 1, 1, 0)
    assert fdb.link == {} and judged == []


def test_run_pass_records_time_per_step_and_modes(m, monkeypatch):
    monkeypatch.setattr(m, "sync_labels", lambda state, db: {})
    monkeypatch.setattr(m, "load_aliases", lambda state, db: {K: m.prepare_aliases(["ハナコ"])})
    monkeypatch.setattr(m, "load_sitewide", lambda db: set())
    monkeypatch.setattr(m, "_faiss", lambda state: ([], None))
    monkeypatch.setattr(m, "match_new_faces", lambda state, db, idents, deadline:
                        time.sleep(0.03) or {"new_faces": 0, "auto": 0, "review": 0})
    monkeypatch.setattr(m, "sync_persons", lambda state, db, idents: {})
    monkeypatch.setattr(m, "daily_eval", lambda state, db, idents: 0)
    monkeypatch.setattr(m, "scan_text_hits", lambda state, db, aliases, deadline: {"scanned_to": 0})
    monkeypatch.setattr(m, "consume_page_candidates", lambda state, db, aliases, idents, deadline: {"left": 0})
    monkeypatch.setattr(m, "detect_sitewide", lambda state, db: {})
    monkeypatch.setattr(m, "refresh_alias_stats", lambda state, db, aliases: 0)
    monkeypatch.setattr(m, "scan_text_faces", lambda state, db, idents, deadline: {"sites_left": 0})
    monkeypatch.setattr(m, "rescore_text_faces", lambda state, db, idents, deadline: {"faces": 0, "left": 0})

    def boom(state, db, idents, deadline):
        raise RuntimeError("x")
    monkeypatch.setattr(m, "link_index_faces", boom)
    state = {"auto_threshold": 0.6, "review_floor": 0.6, "text_floor": 0.2, "newface_batch": 100}
    out, _busy = m.run_pass(state, None, deadline=time.time() + 5)
    assert out["modes"] == "-"
    steps = ("labels", "rescore", "seed", "newface", "person", "text", "index", "ingest", "sitewide", "link",
             "textface", "retext", "aliasstat", "eval")
    assert all(isinstance(out[f"ms_{s}"], int) for s in steps) and out["ms_newface"] >= 25
    state.update(index_link_mode=True, sitewide_mode=True)
    out, _busy = m.run_pass(state, None, deadline=time.time() + 5)
    assert out["modes"] == "index_link_mode,sitewide_mode"
    assert out["link_failed"] == 1                       # 失敗も数として記録に出る


def test_index_link_mode_is_off_by_default(m, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("DB_PASS=x\nFAISS_EMBEDS_DIR=/tmp\n")
    monkeypatch.setattr(m, "_reconnect", lambda state: None)
    monkeypatch.setattr(m, "_q", lambda db, sql, params=(): [])
    monkeypatch.setattr(m, "_self_enqueue_next_tick", lambda *a: None)
    st = m.setup(db_env_file=str(env_file))
    assert st["index_link_mode"] is False
    assert (st["index_link_budget_s"], st["index_link_batch"], st["index_link_recheck_s"]) == (30.0, 1000, 86400.0)
    m.teardown(st)
    # 索引の置き場所が無ければ、1 にしても止める
    st = m.setup(db_env_file=str(env_file), index_link_mode=1, index_root=str(tmp_path / "nope"))
    assert st["index_link_mode"] is False
    m.teardown(st)
