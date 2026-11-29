"""語の番号 (kw_term.term_id) を 32 ビットから 64 ビットに広げる (identity personing 設計 §7.11)。

1 日に約 390 万個の番号を使うので、INT UNSIGNED (42.9 億) は約 3 年で尽きる。番号を 64 ビットにしたあとは、
古いファイル (32 ビット) と新しいファイル (64 ビット) が索引に混ざる。固定するのは:
  1. 新しく作る表の番号は BIGINT UNSIGNED
  2. tick の Parquet の番号は 64 ビット。32 ビットに入らない番号も書ける
  3. 切り替えた時間・月 (32 ビットと 64 ビットのファイルが混ざる) も、行を落とさずにまとまる
  4. 全部 64 ビットになったあとは、まとめた出も 64 ビットのまま (32 ビットに入らない番号を落とさない)
  5. 探す側 (identity-expand の kw_pages) は、古い 32 ビットのファイルが先にあっても、32 ビットに入らない番号の
     あるファイルを読める (DuckDB は何も付けないと最初のファイルの型に合わせて読み、そこで失敗する)
pyarrow・DuckDB が無い手元では飛ばす (使い捨ての容器で通す)。
"""

from __future__ import annotations

import importlib.util
import sys
import time
import types
from collections import Counter
from pathlib import Path

import pytest

_PLUG = Path(__file__).resolve().parents[1] / "plugins"
_IP = _PLUG / "paprika_image_pull"
_PKC = _PLUG / "page_keyword_compact" / "compact_main.py"
_IE = _PLUG / "identity_expand" / "identity_main.py"
pytestmark = pytest.mark.skipif(not _IE.exists(), reason="plugins リポジトリ未チェックアウト")
BIG = 5_000_000_000            # 32 ビット (42.9 億) に入らない番号


def _has(mod: str) -> bool:
    if mod in sys.modules:
        return True
    try:
        return importlib.util.find_spec(mod) is not None
    except (ImportError, ValueError):
        return False


needs_arrow = pytest.mark.skipif(not _has("pyarrow"), reason="pyarrow が無い")
needs_duck = pytest.mark.skipif(not (_has("duckdb") and _has("pyarrow")), reason="DuckDB / pyarrow が無い")


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def im():
    if not _has("PIL"):
        pil = types.ModuleType("PIL")
        img = types.ModuleType("PIL.Image")
        pil.Image = img
        sys.modules.setdefault("PIL", pil)
        sys.modules.setdefault("PIL.Image", img)
    return _load("image_main_kw_width_test", _IP / "image_main.py")


@pytest.fixture(scope="module")
def pkc():
    return _load("page_keyword_compact_kw_width_test", _PKC)


@pytest.fixture(scope="module")
def ie():
    return _load("identity_expand_kw_width_test", _IE)


class _Db:
    """kw_term の偽物。SELECT は IN の語を引き、INSERT IGNORE は無い語だけ足す (番号は続きから)。"""

    def __init__(self, terms=None):
        self.terms = dict(terms or {})
        self.rows: list = []

    def cursor(self):
        return self

    def execute(self, sql, params=()):
        self.rows = [(t, self.terms[t]) for t in params if t in self.terms] if sql.startswith("SELECT term, term_id") else []

    def executemany(self, sql, rows):
        if sql.startswith("INSERT IGNORE INTO kw_term"):
            for t, _day in rows:
                self.terms.setdefault(t, max(self.terms.values(), default=0) + 1)

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


def _terms_file(path: Path, rows, typ) -> str:
    """rows = [(crawl_id, term_id, field)]。番号の型だけを変えて、索引と同じ列のファイルを書く。"""
    import pyarrow as pa
    import pyarrow.parquet as pq
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"crawl_id": pa.array([r[0] for r in rows], pa.int64()),
                             "term_id": pa.array([r[1] for r in rows], typ),
                             "field": pa.array([r[2] for r in rows], pa.uint8()),
                             "weight": pa.array([16] * len(rows), pa.uint8()),
                             "tf": pa.array([1] * len(rows), pa.uint16())}), str(path))
    return str(path)


def _pages_file(path: Path, crawl_ids) -> str:
    import pyarrow as pa
    import pyarrow.parquet as pq
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"crawl_id": pa.array(crawl_ids, pa.int64()),
                             "site": pa.array([f"s{c}" for c in crawl_ids]),      # サイトを分ける (共通語として落とさない)
                             "n_terms": pa.array([1] * len(crawl_ids), pa.uint16()),
                             "image_ids": pa.array([[] for _ in crawl_ids], pa.list_(pa.int64()))}), str(path))
    return str(path)


# ---- 1. 表 ------------------------------------------------------------------------
def test_new_kw_term_table_uses_a_64_bit_id(im):
    assert "term_id    BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY" in im.KW_TERM_DDL
    assert "INT UNSIGNED" not in im.KW_TERM_DDL.replace("BIGINT UNSIGNED", "")


# ---- 2. 書く側 --------------------------------------------------------------------
@needs_arrow
def test_page_kw_write_writes_64_bit_ids_beyond_the_32_bit_range(im, tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    db = _Db(terms={"写真集": BIG})
    st: dict = {}
    im._page_kw_init(st, {"page_kw_mode": 0, "page_kw_root": str(tmp_path)}, db)
    st["page_kw_mode"] = 1
    s: Counter = Counter()
    im._page_kw_write(st, db, [(11, "s1", [("写真集", 0, 1), ("はなこ", 5, 2)], [])], s)   # 「はなこ」は新しい語 = BIG + 1
    t = pq.read_table(next((tmp_path / "work").rglob("terms-*.parquet")))
    assert t.schema.field("term_id").type == pa.uint64()
    assert [(r["term_id"], r["crawl_id"]) for r in t.to_pylist()] == [(BIG, 11), (BIG + 1, 11)]
    assert s["kw_rows"] == 2 and s["kw_new_terms"] == 1


# ---- 3. 切り替えた時間・月 ----------------------------------------------------------
@needs_duck
def test_compact_hour_merges_32_bit_and_64_bit_ticks_of_the_switch_hour(pkc, tmp_path):
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    wd = tmp_path / "work" / "2026-12-01" / "03"
    _terms_file(wd / "terms-1-1.parquet", [(1, 7, 0), (2, 9, 5)], pa.uint32())      # 切り替える前の tick
    _terms_file(wd / "terms-2-1.parquet", [(3, 7, 5), (4, 8, 5)], pa.uint64())      # 切り替えた後の tick
    _pages_file(wd / "pages-1-1.parquet", [1, 2, 3, 4])
    st = pkc.compact_hour(duckdb.connect(), tmp_path, "2026-12-01", "03", wd, min_site_pages=8, common_ratio=0.5)
    rows = pq.read_table(str(tmp_path / "day=2026-12-01" / "hour=03" / "terms.parquet")).to_pylist()
    assert [(r["term_id"], r["crawl_id"]) for r in rows] == [(7, 1), (7, 3), (8, 4), (9, 2)]
    assert st["rows_in"] == 4 and st["rows_out"] == 4 and not wd.exists()


@needs_duck
def test_merge_unit_merges_32_bit_and_64_bit_hours_of_the_switch_month(pkc, tmp_path):
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    a = tmp_path / "day=2026-12-01" / "hour=02"
    b = tmp_path / "day=2026-12-01" / "hour=03"
    inputs = {"terms": [_terms_file(a / "terms.parquet", [(1, 7, 0), (2, 9, 5)], pa.uint32()),
                        _terms_file(b / "terms.parquet", [(3, 7, 5), (4, 8, 5)], pa.uint64())],
              "pages": [_pages_file(a / "pages.parquet", [1, 2]), _pages_file(b / "pages.parquet", [3, 4])]}
    final = tmp_path / "month=2026-12"
    st = pkc.merge_unit(duckdb.connect(), inputs, tmp_path / ".month=2026-12.tmp", final, target_rows=1_000_000,
                        row_group_size=1000, deadline=time.time() + 60, part_budget_s=1)
    assert st["done"] and st["rows"] == 4 + 4
    rows = pq.read_table(str(final / "terms-0000.parquet")).to_pylist()
    assert [(r["term_id"], r["crawl_id"]) for r in rows] == [(7, 1), (7, 3), (8, 4), (9, 2)]
    assert not a.exists() and not b.exists()


# ---- 4. 全部 64 ビットになったあと ---------------------------------------------------
@needs_duck
def test_compaction_keeps_64_bit_ids_beyond_the_32_bit_range(pkc, tmp_path):
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    con = duckdb.connect()
    for hour, rows, pages in (("02", [(1, BIG, 0), (2, 9, 5)], [1, 2]), ("03", [(3, BIG + 5, 5), (4, BIG, 5)], [3, 4])):
        wd = tmp_path / "work" / "2029-12-01" / hour
        _terms_file(wd / "terms-1-1.parquet", rows, pa.uint64())
        _pages_file(wd / "pages-1-1.parquet", pages)
        pkc.compact_hour(con, tmp_path, "2029-12-01", hour, wd, min_site_pages=8, common_ratio=0.5)
    hours = sorted(tmp_path.glob("day=2029-12-01/hour=*"))
    assert pq.read_schema(str(hours[0] / "terms.parquet")).field("term_id").type == pa.uint64()
    inputs = {"terms": [str(h / "terms.parquet") for h in hours], "pages": [str(h / "pages.parquet") for h in hours]}
    final = tmp_path / "month=2029-12"
    st = pkc.merge_unit(con, inputs, tmp_path / ".month=2029-12.tmp", final, target_rows=1_000_000,
                        row_group_size=1000, deadline=time.time() + 60, part_budget_s=1)
    assert st["done"]
    t = pq.read_table(str(final / "terms-0000.parquet"))
    assert t.schema.field("term_id").type == pa.uint64()
    assert [(r["term_id"], r["crawl_id"]) for r in t.to_pylist()] == [(9, 2), (BIG, 1), (BIG, 4), (BIG + 5, 3)]


# ---- 5. 探す側 --------------------------------------------------------------------
@needs_duck
def test_kw_pages_reads_old_32_bit_files_together_with_64_bit_ids_beyond_the_range(ie, tmp_path):
    import duckdb
    import pyarrow as pa
    _terms_file(tmp_path / "month=2026-11" / "terms-0000.parquet", [(1, 7, 0), (2, 9, 5)], pa.uint32())   # 古い月
    _terms_file(tmp_path / "day=2029-12-01" / "hour=03" / "terms.parquet", [(3, 7, 5), (4, BIG, 0)], pa.uint64())
    _terms_file(tmp_path / "work" / "2029-12-01" / "04" / "terms-1-1.parquet", [(5, BIG, 5)], pa.uint64())
    files = ie.kw_files(str(tmp_path))
    assert files[0].endswith("terms-0000.parquet")            # 古い 32 ビットのファイルが先に来る並び
    con = duckdb.connect()
    assert ie.kw_pages(con, files, 7) == {1: 0, 3: 5}
    assert ie.kw_pages(con, files, BIG) == {4: 0, 5: 5}
    assert ie.kw_pages(con, files, BIG + 1) == {}
