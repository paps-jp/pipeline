"""pages の Parquet の隣に置く .lookup (ページの番号 → サイト・画像の番号) を固定する。

なぜ: テキスト検索 (protection_ai の indexapi) は「このページたちの画像」を pages の Parquet から DuckDB で引いており、
画像の一覧の列を全部読んでいた (2026-12-01 の実測で 11 月分 1 本だけ 6.3 秒、検索 1 回 11.2 秒のうち 6.9 秒)。
page-keyword-compact が .lookup を作り、探す側は番号で直接引く。

守りたいこと:
  - 引いた結果が、今の読み方 (DuckDB の ANY_VALUE(site)・ARG_MAX(image_ids, len(image_ids))) と同じ
  - 同じページが 2 行あれば画像の多い行を採る (batch の境目をまたいでも)
  - 番号の順に並んでいない Parquet からは作らない (何も残さない)
  - 元の Parquet が変わった・.lookup が壊れている・無いときは None (呼ぶ側は元を読む)
  - 画像の番号が 32 ビットに入らなければ 8 バイトで書く
  - 決まった入力から決まったバイト列になる (indexapi の写しのテストが同じバイト列を読む)
  - page-keyword-compact: pages_lookup_mode=1 のとき 1 時間・月のまとめに作り、work/ の tick には作らない。
    元が変われば作り直す。置き場所が埋まっていれば作らない。まとめ直しで入りを消すとき .lookup も消す。既定では作らない
"""

from __future__ import annotations

import base64
import importlib.util
import random
import sys
from pathlib import Path

import pytest

_PKC = Path(__file__).resolve().parents[1] / "plugins" / "page_keyword_compact" / "compact_main.py"
pytestmark = pytest.mark.skipif(not _PKC.exists(), reason="plugins リポジトリ未チェックアウト")


def _has(mod: str) -> bool:
    if mod in sys.modules:
        return True
    try:
        return importlib.util.find_spec(mod) is not None
    except (ImportError, ValueError):
        return False


needs_arrow = pytest.mark.skipif(not (_has("pyarrow") and _has("numpy")), reason="pyarrow / numpy が無い")
needs_duck = pytest.mark.skipif(not (_has("duckdb") and _has("pyarrow") and _has("numpy")),
                                reason="DuckDB / pyarrow / numpy が無い")


@pytest.fixture(scope="module")
def pkc():
    spec = importlib.util.spec_from_file_location("page_keyword_compact_lookup_test", _PKC)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def plk(pkc):
    return pkc._plk


def _write_pages(path, rows, row_group_size=3):
    """rows = [(crawl_id, site or None, [image ids] or None)] を pages の Parquet の形で書く (並べ替えない)。"""
    import pyarrow as pa
    import pyarrow.parquet as pq
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    t = pa.table({
        "crawl_id": pa.array([r[0] for r in rows], pa.int64()),
        "site": pa.array([r[1] for r in rows], pa.string()),
        "n_terms": pa.array([7] * len(rows), pa.int32()),
        "image_ids": pa.array([r[2] for r in rows], pa.list_(pa.int64())),
    })
    pq.write_table(t, str(path), row_group_size=row_group_size)


def _random_rows(seed=5, n=300):
    rnd = random.Random(seed)
    rows, cid = [], 1000
    for _ in range(n):
        cid += rnd.randint(1, 4)
        site = rnd.choice(["a.example", "b.example", None, ""])
        k = rnd.choice([0, 1, 3, 10, 40])
        rows.append((cid, site, None if rnd.random() < 0.05 else [rnd.randint(1, 900_000_000) for _ in range(k)]))
        if rnd.random() < 0.08:     # 同じページがもう 1 行 (画像の数は必ず違う。サイトは同じ)
            k2 = k + rnd.randint(1, 5) if rnd.random() < 0.5 else max(0, k - 1)
            if k2 != k:
                rows.append((cid, site, [rnd.randint(1, 900_000_000) for _ in range(k2)]))
    return rows


@needs_duck
def test_lookup_matches_the_duckdb_reading(plk, tmp_path):
    import duckdb
    rows = _random_rows()
    src = tmp_path / "pages.parquet"
    _write_pages(src, rows)
    st = plk.build(src, batch_rows=7)          # batch の境目をたくさん作る
    assert st["dups"] > 0
    ids = sorted({r[0] for r in rows})
    q = ids[::3] + [5, 999_999_999]             # 載っていない番号も混ぜる
    got = plk.lookup(src, q)
    con = duckdb.connect()
    want = {int(c): (str(s or ""), [int(i) for i in (imgs or [])]) for c, s, imgs in con.execute(
        f"SELECT crawl_id, ANY_VALUE(site), ARG_MAX(image_ids, len(image_ids)) FROM read_parquet('{src}') "
        f"WHERE crawl_id IN ({','.join(map(str, q))}) GROUP BY crawl_id").fetchall()}
    assert got == want
    assert len(got) == len(ids[::3])


@needs_arrow
def test_duplicates_across_batches_keep_the_row_with_more_images(plk, tmp_path):
    src = tmp_path / "pages.parquet"
    _write_pages(src, [(1, "s", [1]), (2, "s", [2]), (2, "s", [3, 4, 5]), (2, "s", [6, 7]), (3, None, [])],
                 row_group_size=1)
    st = plk.build(src, batch_rows=1)
    assert st == {**st, "pages": 3, "images": 4, "dups": 2}
    assert plk.lookup(src, [1, 2, 3]) == {1: ("s", [1]), 2: ("s", [3, 4, 5]), 3: ("", [])}


@needs_arrow
def test_unsorted_input_is_rejected_and_leaves_nothing(plk, tmp_path):
    src = tmp_path / "pages.parquet"
    _write_pages(src, [(5, "s", [1]), (3, "s", [2])])
    with pytest.raises(plk.NotSorted):
        plk.build(src)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["pages.parquet"]


@needs_arrow
def test_stale_broken_or_missing_lookup_returns_none(plk, tmp_path):
    src = tmp_path / "pages.parquet"
    assert plk.lookup(src, [1]) is None                     # 元も .lookup も無い
    _write_pages(src, [(1, "s", [1, 2])])
    assert plk.lookup(src, [1]) is None and plk.needs_build(src)
    plk.build(src)
    assert plk.lookup(src, [1]) == {1: ("s", [1, 2])} and not plk.needs_build(src)
    lk = Path(plk.lookup_path(src))
    good = lk.read_bytes()
    lk.write_bytes(good[:50])                               # 途中で切れた
    assert plk.lookup(src, [1]) is None and plk.needs_build(src)
    lk.write_bytes(b"X" + good[1:])                         # 形式の印が違う
    assert plk.lookup(src, [1]) is None
    lk.write_bytes(good)
    _write_pages(src, [(1, "s", [1, 2, 3])])                # 元が変わった (大きさが変わる)
    assert plk.lookup(src, [1]) is None and plk.needs_build(src)


@needs_arrow
def test_wide_image_ids_are_written_with_8_bytes(plk, tmp_path):
    src = tmp_path / "pages.parquet"
    big = 5_000_000_000
    _write_pages(src, [(1, "s", [1, big]), (2, "t", [7])])
    plk.build(src)
    assert plk.read_meta(plk.lookup_path(src))["m"] == 3
    assert plk.lookup(src, [2, 1]) == {1: ("s", [1, big]), 2: ("t", [7])}
    with open(plk.lookup_path(src), "rb") as f:
        assert plk.HEADER.unpack(f.read(plk.HEADER.size))[4] == 8


# 決まった入力から作った .lookup。protection_ai の tests/test_index_api.py が同じバイト列を読んで確かめる。
# 形式を変えたら、両方の値と VERSION を変えること
GOLDEN_ROWS = [(10, "a.example", [100, 101]), (11, None, []), (11, None, [102]), (40, "b.example", [4294967295])]
GOLDEN_STAT = (1234, 5678)
GOLDEN_B64 = (
    "UFhQR0xLMDEBAAAAAAAAAAMAAAAAAAAABAAAAAAAAAAEAAAAAAAAALgAAAAAAAAARwAAAAAAAABgAAAAAAAAAHgAAAAAAAAAiAAA"
    "AAAAAACoAAAAAAAAAAAAAAAAAAAACgAAAAAAAAALAAAAAAAAACgAAAAAAAAAAAAAAP////8BAAAAAAAAAAAAAAAAAAAAAgAAAAAA"
    "AAADAAAAAAAAAAQAAAAAAAAAZAAAAGUAAABmAAAA/////3sic2l0ZXMiOlsiYS5leGFtcGxlIiwiYi5leGFtcGxlIl0sInNyY19z"
    "aXplIjoxMjM0LCJzcmNfbXRpbWVfbnMiOjU2Nzh9"
)


@needs_arrow
def test_golden_bytes(plk, tmp_path):
    src = tmp_path / "pages.parquet"
    _write_pages(src, GOLDEN_ROWS)
    plk.build(src, src_stat=GOLDEN_STAT)
    assert base64.b64encode(Path(plk.lookup_path(src)).read_bytes()).decode() == GOLDEN_B64


# ---- page-keyword-compact への組み込み ------------------------------------------------------------------

def _state(pkc, root, **kw):
    return {"root": str(root), "part_budget_s": 30.0, "pages_lookup_mode": 1, "lookup_disk_max_pct": 90.0, **kw}


@needs_arrow
def test_lookup_pass_builds_hour_and_month_files_but_not_ticks(pkc, plk, tmp_path):
    import time
    hour = tmp_path / "day=2026-12-01" / "hour=03" / "pages.parquet"
    month = tmp_path / "month=2026-11" / "pages-0000.parquet"
    tick = tmp_path / "work" / "2026-12-01" / "05" / "pages-abc.parquet"
    for p in (hour, month, tick):
        _write_pages(p, [(1, "s", [1]), (2, "s", [2, 3])])
    st = pkc._lookup_pass(_state(pkc, tmp_path), time.time() + 600)
    assert st["lookups"] == 2 and st["lookup_pages"] == 4 and st["lookup_errors"] == 0
    assert Path(plk.lookup_path(hour)).exists() and Path(plk.lookup_path(month)).exists()
    assert not Path(plk.lookup_path(tick)).exists()
    assert pkc._lookup_pass(_state(pkc, tmp_path), time.time() + 600)["lookups"] == 0     # 作ってあれば何もしない
    _write_pages(hour, [(1, "s", [1]), (2, "s", [2, 3]), (9, "s", [9])])                  # 元が変わった
    assert pkc._lookup_pass(_state(pkc, tmp_path), time.time() + 600)["lookups"] == 1
    assert plk.lookup(hour, [9]) == {9: ("s", [9])}


@needs_arrow
def test_lookup_pass_leaves_month_files_to_the_next_task_when_time_is_short(pkc, tmp_path):
    import time
    _write_pages(tmp_path / "month=2026-11" / "pages-0000.parquet", [(1, "s", [1])])
    st = pkc._lookup_pass(_state(pkc, tmp_path, part_budget_s=300.0), time.time() + 60)
    assert st["lookups"] == 0 and st["lookups_pending"] == 1


@needs_arrow
def test_lookup_pass_does_not_write_when_the_disk_is_full(pkc, tmp_path):
    import time
    _write_pages(tmp_path / "day=2026-12-01" / "hour=03" / "pages.parquet", [(1, "s", [1])])
    orig = pkc._disk_used_pct
    pkc._disk_used_pct = lambda p: 95.0
    try:
        st = pkc._lookup_pass(_state(pkc, tmp_path), time.time() + 600)
    finally:
        pkc._disk_used_pct = orig
    assert st["lookups"] == 0 and st["lookup_disk_full"] == 1


@needs_arrow
def test_remove_inputs_also_removes_the_lookup_and_empty_dirs(pkc, plk, tmp_path):
    hd = tmp_path / "day=2026-11-30" / "hour=23"
    pages, terms = hd / "pages.parquet", hd / "terms.parquet"
    _write_pages(pages, [(1, "s", [1])])
    terms.write_bytes(b"x")
    plk.build(pages)
    (hd / ".pages.lookup.crawl.tmp").write_bytes(b"left")   # 作りかけで落ちた残り
    pkc._remove_inputs({"terms": [str(terms)], "pages": [str(pages)]})
    assert not hd.exists() and not hd.parent.exists()


@needs_duck
def test_lookup_is_off_by_default(pkc, tmp_path):
    st = pkc.setup(root=str(tmp_path), control_url="http://127.0.0.1:9")
    assert st["pages_lookup_mode"] == 0
    assert "lookups" not in pkc.run_pass({**st, "grace_s": 300}, 0.0)
