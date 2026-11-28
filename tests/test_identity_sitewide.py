"""identity-expand: 登録語がサイト共通の欄 (タグの一覧など) や本文だけに出ているページの扱い (identity personing 設計 §7.12) を固定する。

- 顔の手がかりの強さ (text_clue): 上の欄 (タイトル・説明文・見出し・JSON-LD) はそのまま、本文・alt だけは WEAK まで、
  サイト共通の欄は NONE。SQL の CLUE_SQL も同じ決まり
- 取り込み (consume_page_candidates): 本文だけのページの画像は WEAK。サイト共通の欄と判定済みのサイトでは sitewide=1 で
  画像を書かない (画像の alt に語がそのまま出ていれば STRONG のまま)。上の欄に出ていれば印のあるサイトでも手がかり
- 索引 (_write_index_hits) も印のあるサイトの本文だけのページに sitewide=1
- 判定 (find_sitewide / detect_sitewide): ある日のサイトのページのうち、上の欄以外で語が出たページが ratio 以上
  (min_pages ページ以上の日) なら印。割合の一番高い日を残す。一度付けたら読み直さない。
  手がかりの決め方の版 (TEXT_CLUE_VERSION) が変わったら、画像の強さを 1 回だけ付け直す
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import sys
import time
from pathlib import Path

import numpy as np
import pytest

_IE = Path(__file__).resolve().parents[1] / "plugins" / "identity_expand" / "identity_main.py"
pytestmark = pytest.mark.skipif(not _IE.exists(), reason="plugins リポジトリ未チェックアウト")
K = "k" * 32
DIM = 512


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
    spec = importlib.util.spec_from_file_location("identity_expand_sitewide_test", _IE)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_text_clue(m):
    S, W, N = m.STRONG, m.WEAK, m.NONE
    for f in ("title", "description", "h1", "ld"):
        assert m.text_clue(S, f) == S and m.text_clue(W, f) == W
    for f in ("body", "alt", ""):
        assert m.text_clue(S, f) == W and m.text_clue(W, f) == W
    assert m.text_clue(S, "title", True) == N and m.text_clue(S, "body", 1) == N
    assert m.text_clue(N, "title") == N


def test_clue_sql_follows_the_same_rule(m):
    sql = m.CLUE_SQL.format(p="h")
    assert sql.startswith("(CASE WHEN h.sitewide = 1 THEN 0 WHEN h.field NOT IN ('title','description','h1','ld')")
    assert "THEN LEAST(h.strength, 1) ELSE h.strength END)" in sql
    assert set(m.HEAD_FIELDS) == {"title", "description", "h1", "ld"}


def _consume(m, monkeypatch, rows, flags=frozenset()):
    calls = {"q": 0}
    written = {}

    def q(db, sql, params=()):
        if sql.startswith("SELECT id, crawl_id"):
            calls["q"] += 1
            return rows if calls["q"] == 1 else []
        return []
    monkeypatch.setattr(m, "_q", q)
    monkeypatch.setattr(m, "_exec", lambda db, sql, params=(): 0)
    monkeypatch.setattr(m, "_exec_many", lambda db, sql, r: written.setdefault(sql.split()[2], []).extend(r))
    state = {"page_cand_budget_s": 5, "page_cand_batch": 10, "sitewide_flags": set(flags)}
    st = m.consume_page_candidates(state, None, {K: m.prepare_aliases(["ハナコ"])}, {}, deadline=time.time() + 5)
    return written, st


def _sha(u):
    return hashlib.sha256(u.encode()).digest()


def test_consume_body_only_pages_give_weak_images_and_alt_stays_strong(m, monkeypatch):
    imgs = [{"u": "https://cdn/a.jpg", "alt": "ハナコ"}, {"u": "https://cdn/b.jpg", "alt": "別の作品"}]
    rows = [(1, 500, "https://ex.test/v/1", "別の作品の紹介", None, None, None, "出演 ハナコ ほか", json.dumps(imgs), "ex")]
    written, st = _consume(m, monkeypatch, rows)
    assert written["identity_text_page"] == [(K, 500, "ハナコ", m.STRONG, "body", "", 0, "ingest")]
    got = {r[1]: (r[3], r[4]) for r in written["identity_text_image"]}
    assert got == {_sha("https://cdn/a.jpg"): (m.STRONG, 1), _sha("https://cdn/b.jpg"): (m.WEAK, 0)}
    assert st["strong"] == 1 and st["sitewide"] == 0


def test_consume_on_a_flagged_site_marks_body_only_pages_and_skips_their_images(m, monkeypatch):
    imgs = [{"u": "https://cdn/a.jpg", "alt": "ハナコ"}, {"u": "https://cdn/b.jpg", "alt": ""}]
    rows = [(1, 500, "https://ex.test/v/1", "別の作品", None, None, None, "タグ: ハナコ ほか", json.dumps(imgs), "ex"),
            (2, 501, "https://ex.test/v/2", "ハナコ 新作", None, None, None, "タグ: ハナコ", json.dumps(imgs[1:]), "ex"),
            (3, 502, "https://other.test/v/3", "別の作品", None, None, None, "ハナコ", json.dumps(imgs[1:]), "other")]
    written, st = _consume(m, monkeypatch, rows, {(K, "ハナコ", "ex")})
    pages = {r[1]: (r[3], r[4], r[6]) for r in written["identity_text_page"]}
    assert pages == {500: (m.STRONG, "body", 1), 501: (m.STRONG, "title", 0), 502: (m.STRONG, "body", 0)}
    # 500 の画像は alt に語がある a だけ (STRONG)。b は 501 (タイトルにある → STRONG) と 502 (印の無いサイトの本文だけ
    # → WEAK) に載っていて、強いほう (501) が残る
    img = {r[1]: (r[2], r[3]) for r in written["identity_text_image"]}
    assert img == {_sha("https://cdn/a.jpg"): (500, m.STRONG), _sha("https://cdn/b.jpg"): (501, m.STRONG)}
    assert st["sitewide"] == 1 and st["pages"] == 3


def test_write_index_hits_marks_body_only_pages_of_flagged_sites(m, monkeypatch):
    monkeypatch.setattr(m, "_q", lambda db, sql, params=(): [(10, "https://ex.test/1", "ex"), (11, "https://ex.test/2", "ex"),
                                                              (12, "https://o.test/3", "o")])
    written = []
    monkeypatch.setattr(m, "_exec_many", lambda db, sql, rows: written.extend(rows))
    st = {"pages": 0, "strong": 0, "weak": 0, "search": 0}
    body, title = m._KW_FIELDS.index("body"), m._KW_FIELDS.index("title")
    m._write_index_hits(None, K, "ハナコ", {10: (m.WEAK, body), 11: (m.STRONG, title), 12: (m.WEAK, body)}, st,
                        {(K, "ハナコ", "ex")})
    assert sorted((r[1], r[4], r[6]) for r in written) == [(10, "body", 1), (11, "title", 0), (12, "body", 0)]
    assert all(r[7] == "index" for r in written) and st["pages"] == 3


def test_find_sitewide_uses_the_share_of_the_days_pages(m):
    day_pages = {("2026-11-27", "ex"): set(range(100)), ("2026-11-28", "ex"): set(range(100, 110)),
                 ("2026-11-27", "few"): set(range(200, 205)), ("2026-11-27", "o"): set(range(300, 400))}
    groups = {(K, "ハナコ", "ex"): set(range(40)) | set(range(100, 108)),     # 27 日は 40%、28 日は 80%
              (K, "ハナコ", "few"): set(range(200, 205)),                     # 全部だが 5 ページの日しか無い
              (K, "ハナコ", "o"): set(range(300, 306)),                       # 6%
              (K, "ハナコ", "none"): {1, 2, 3, 4, 5}}                         # 索引にサイトが無い
    got = m.find_sitewide(day_pages, groups, 0.5, 8)
    assert got == {(K, "ハナコ", "ex"): ("2026-11-28", 10, 8)}
    assert m.find_sitewide(day_pages, groups, 0.3, 8)[(K, "ハナコ", "ex")] == ("2026-11-28", 10, 8)
    assert (K, "ハナコ", "few") in m.find_sitewide(day_pages, groups, 0.5, 5)


def test_detect_sitewide_without_the_index_only_reclasses_images_once(m, monkeypatch):
    cursor = {}
    execs = []
    monkeypatch.setattr(m, "_cursor_get", lambda db, name: cursor.get(name))
    monkeypatch.setattr(m, "_cursor_set", lambda db, name, v: cursor.__setitem__(name, v))
    monkeypatch.setattr(m, "_exec", lambda db, sql, params=(): execs.append(sql) or 5)
    monkeypatch.setattr(m, "_q", lambda db, sql, params=(): pytest.fail("索引を使わないときはページを読まない"))
    state = {"sitewide_mode": False}
    st = m.detect_sitewide(state, None)
    assert st["images"] == 5 and cursor["textclue"] == str(m.TEXT_CLUE_VERSION)
    assert any(s.lstrip().startswith("UPDATE identity_text_image") for s in execs)
    execs.clear()
    assert m.detect_sitewide(state, None)["images"] == 0 and execs == []


def _write_pages(root: Path, day: str, hour: str, rows: list[tuple[int, str]]) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq
    d = root / f"day={day}" / f"hour={hour}"
    d.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"crawl_id": pa.array([r[0] for r in rows], pa.int64()),
                             "site": pa.array([r[1] for r in rows], pa.string()),
                             "n_terms": pa.array([10] * len(rows), pa.int32()),
                             "image_ids": pa.array([[] for _ in rows], pa.list_(pa.int64()))}), d / "pages.parquet")


@needs_duck
def test_detect_sitewide_flags_from_the_index_and_marks_pages(m, monkeypatch, tmp_path):
    # ex: 27 日 20 ページ中 15 ページに本文だけで出る。o: 20 ページ中 2 ページ
    _write_pages(tmp_path, "2026-11-27", "01", [(i, "ex") for i in range(10)] + [(100 + i, "o") for i in range(20)])
    _write_pages(tmp_path, "2026-11-27", "02", [(i, "ex") for i in range(10, 20)])
    hits = [(K, "ハナコ", "ex", i) for i in range(15)] + [(K, "ハナコ", "o", 100), (K, "ハナコ", "o", 101)]
    cursor = {"textclue": str(m.TEXT_CLUE_VERSION)}
    execs = []
    monkeypatch.setattr(m, "_cursor_get", lambda db, name: cursor.get(name))
    monkeypatch.setattr(m, "_cursor_set", lambda db, name, v: cursor.__setitem__(name, v))
    monkeypatch.setattr(m, "_q", lambda db, sql, params=(): hits if "FROM identity_text_page p" in sql else [])
    monkeypatch.setattr(m, "_exec", lambda db, sql, params=(): execs.append((sql, tuple(params))) or 15)
    state = {"sitewide_mode": True, "sitewide_every_s": 3600, "sitewide_min_pages": 8, "sitewide_ratio": 0.5,
             "sitewide_days": 3, "index_root": str(tmp_path), "index_memory_limit": "256MB", "index_threads": 1}
    st = m.detect_sitewide(state, None)
    assert st["flagged"] == 1 and state["sitewide_flags"] == {(K, "ハナコ", "ex")}
    ins = [p for s, p in execs if "INSERT IGNORE INTO identity_text_sitewide" in s]
    assert ins == [(K, "ハナコ", "ex", "2026-11-27", 20, 15)]
    assert any("SET p.sitewide = 1" in s and p == (K, "ハナコ", "ex") for s, p in execs)
    assert st["images"] == 15          # 印を付けたので画像の強さを付け直す
    # 1 時間以内は読み直さない。印の付いた組はもう数えない
    execs.clear()
    assert m.detect_sitewide(state, None)["flagged"] == 0 and execs == []
    state["sitewide_at"] = 0
    assert m.detect_sitewide(state, None)["groups"] == 0


def test_scan_text_faces_uses_the_clue_of_the_page(m, monkeypatch):
    sqls = []
    monkeypatch.setattr(m, "_exec", lambda db, sql, params=(): sqls.append(sql) or 0)
    monkeypatch.setattr(m, "_q", lambda db, sql, params=(): sqls.append(sql) or [])
    idents = {K: {"paused": False, "G": np.zeros((3, DIM), np.float32), "aliases": m.prepare_aliases(["ハナコ"])}}
    m.scan_text_faces({"text_face_budget_s": 5, "text_face_batch": 1000}, None, idents, deadline=time.time() + 5)
    clue = m.CLUE_SQL.format(p="h")
    assert f"AND {clue} > 0" in sqls[0] and sqls[0].lstrip().startswith("DELETE tf")
    assert sqls[1].lstrip().startswith("UPDATE identity_text_face tf") and "SET tf.strength = p.c" in sqls[1]
    assert f"MAX({clue})" in sqls[2]


def test_alias_stats_split_site_wide_and_body_only_pages(m, monkeypatch):
    sqls = []
    monkeypatch.setattr(m, "_exec", lambda db, sql, params=(): sqls.append(sql) or 1)
    monkeypatch.setattr(m, "_q", lambda db, sql, params=(): [])
    m.refresh_alias_stats({"alias_stat_every_s": 600}, None, {K: m.prepare_aliases(["ハナコ"])})
    sql = sqls[0]
    for col in ("pages_sitewide", "sites_sitewide", "pages_body"):
        assert col in sql and f"{col} = VALUES({col})" in sql
    assert "SUM(p.strength = 2 AND p.sitewide = 0)" in sql


def test_run_pass_rescores_when_a_site_is_flagged(m, monkeypatch):
    ident = {"self": [1], "not": [], "refs": [], "paused": False, "G": np.zeros((3, DIM), np.float32), "excluded": set()}
    monkeypatch.setattr(m, "sync_labels", lambda state, db: {K: dict(ident)})
    monkeypatch.setattr(m, "load_aliases", lambda state, db: {K: m.prepare_aliases(["ハナコ"])})
    flags = {"now": set()}
    monkeypatch.setattr(m, "load_sitewide", lambda db: set(flags["now"]))
    rescored = []
    monkeypatch.setattr(m, "rescore_existing", lambda state, db, key, ident: rescored.append(key) or {"kept": 0})
    monkeypatch.setattr(m, "_faiss", lambda state: ([], None))
    monkeypatch.setattr(m, "match_new_faces", lambda state, db, idents, deadline: {"new_faces": 0})
    monkeypatch.setattr(m, "sync_persons", lambda state, db, idents: {})
    monkeypatch.setattr(m, "daily_eval", lambda state, db, idents: 0)
    monkeypatch.setattr(m, "scan_text_hits", lambda state, db, aliases, deadline: {"scanned_to": 0})
    monkeypatch.setattr(m, "consume_page_candidates", lambda state, db, aliases, idents, deadline: {"left": 0})
    monkeypatch.setattr(m, "detect_sitewide", lambda state, db: {"flagged": 0})
    monkeypatch.setattr(m, "scan_text_faces", lambda state, db, idents, deadline: {"sites_left": 0})
    monkeypatch.setattr(m, "refresh_alias_stats", lambda state, db, aliases: 0)
    state = {"auto_threshold": 0.6, "review_floor": 0.6, "text_floor": 0.2, "newface_batch": 100}
    m.run_pass(state, None, deadline=time.time() + 5)
    m.run_pass(state, None, deadline=time.time() + 5)
    assert rescored == [K]
    flags["now"] = {(K, "ハナコ", "ex")}
    m.run_pass(state, None, deadline=time.time() + 5)
    assert rescored == [K, K] and state["sitewide_flags"] == {(K, "ハナコ", "ex")}
