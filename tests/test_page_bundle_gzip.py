"""ページの束を 1 行ずつ gzip にする (page_bundle_gzip=1、2026-12-04)。

束の置き場が 1 日約 12 GiB 増えるため、ユーザーが「小さな単位ごとに圧縮し、ファイル全体は圧縮しない」と決めた
(Common Crawl の WARC・Lucene の保存欄と同じ考え方)。ここで固定すること:

  1. 1 行 = 1 つの gzip member。つないだ物は gzip.decompress (zcat) で元の行の並びに戻る
  2. member の位置と長さだけを切り出せば、その 1 ページだけを解凍できる (範囲 GET の代わり)
  3. 同じ行からは同じバイト列 (mtime=0)
  4. キーは .jsonl.gz、Content-Type は application/gzip。Content-Encoding は付けない
  5. 大きさの上限は圧縮後の大きさに効く。元の大きさと圧縮後の大きさを数える
  6. 既定はしない (.jsonl のまま)。image-pull と page-text-refetch の両方に設定がある
"""

from __future__ import annotations

import gzip
import json
import sys
import zlib
from datetime import UTC, datetime
from pathlib import Path

import pytest

_PL = Path(__file__).resolve().parents[1] / "plugins"
_DIR = _PL / "paprika_image_pull"
pytestmark = pytest.mark.skipif(not (_DIR / "page_text_store.py").exists(), reason="plugins リポジトリ未チェックアウト")

NOW = datetime(2026, 12, 2, 3, 4, 5, 678000, tzinfo=UTC)


@pytest.fixture(scope="module")
def pts():
    sys.path.insert(0, str(_DIR))
    import page_text_store
    return page_text_store


class _Client:
    def __init__(self):
        self.calls = []

    def put_object(self, **kw):
        kw["data"] = kw["data"].read()
        self.calls.append(kw)


def _lines(pts, n=5):
    text = {"title": "写真集", "h1": "見出し", "ld": "", "description": "説明", "alt": "一枚目",
            "body": "本文の行。" * 200}
    return [pts.bundle_line(i, "ex.test", pts.bundle_time(NOW), text, [i]) for i in range(1, n + 1)]


def _members(blob: bytes) -> list:
    """つないだ gzip を member ごとの (位置, 長さ) に分ける (読む側が索引に持つもの)。"""
    out = []
    pos = 0
    while pos < len(blob):
        d = zlib.decompressobj(wbits=31)
        d.decompress(blob[pos:])
        used = len(blob) - pos - len(d.unused_data)
        out.append((pos, used))
        pos += used
    return out


def test_one_member_per_line_and_zcat_reads_the_whole(pts):
    lines = _lines(pts)
    blob = b"".join(pts.bundle_gzip_line(ln) for ln in lines)
    assert gzip.decompress(blob) == b"".join(lines)            # zcat と同じ
    assert len(_members(blob)) == len(lines)


def test_a_single_member_decompresses_to_its_page(pts):
    lines = _lines(pts)
    blob = b"".join(pts.bundle_gzip_line(ln) for ln in lines)
    for (off, ln_), want in zip(_members(blob), lines):
        assert gzip.decompress(blob[off:off + ln_]) == want      # 範囲 GET した分だけで 1 ページ
        assert json.loads(gzip.decompress(blob[off:off + ln_]))["crawl_id"] == json.loads(want)["crawl_id"]


def test_same_line_same_bytes(pts):
    ln = _lines(pts, 1)[0]
    assert pts.bundle_gzip_line(ln) == pts.bundle_gzip_line(ln)
    assert len(pts.bundle_gzip_line(ln)) < len(ln)


def test_writer_gzip_key_type_and_stats(pts):
    c = _Client()
    w = pts.PageBundleWriter(c, "pages", "pages/", limit=1 << 20, host="h", gzip_lines=True)
    lines = _lines(pts)
    w.write(lines, NOW)
    assert w.flush(5)
    (x,) = c.calls
    assert x["object_name"].endswith(".jsonl.gz") and x["object_name"].startswith("pages/2026-12-02/03/")
    assert x["content_type"] == "application/gzip"
    assert "content_encoding" not in x and "metadata" not in x  # Content-Encoding を付けない
    assert gzip.decompress(x["data"]) == b"".join(lines)
    s = w.take_stats()
    assert s["raw_bytes"] == sum(len(ln) for ln in lines)
    assert s["gz_bytes"] == len(x["data"]) == s["put_bytes"]
    assert s["gz_bytes"] < s["raw_bytes"] and s["put_pages"] == len(lines)
    w.close(5)


def test_limit_applies_to_the_compressed_size(pts):
    """元の大きさでは上限を超えても、圧縮後に収まるなら 1 つの物にする。"""
    c = _Client()
    lines = _lines(pts, 40)
    raw = sum(len(ln) for ln in lines)
    w = pts.PageBundleWriter(c, "pages", "pages/", limit=1 << 20, host="h", gzip_lines=True)
    w.limit = raw // 2                                          # 元の半分 (圧縮後はそれより小さい)
    w.write(lines, NOW)
    assert w.flush(5)
    assert len(c.calls) == 1 and gzip.decompress(c.calls[0]["data"]) == b"".join(lines)
    w.close(5)


def test_default_is_plain_jsonl(pts):
    c = _Client()
    w = pts.PageBundleWriter(c, "pages", "pages/", limit=1 << 20, host="h")
    lines = _lines(pts, 2)
    w.write(lines, NOW)
    assert w.flush(5)
    (x,) = c.calls
    assert x["object_name"].endswith(".jsonl") and x["content_type"] == "application/x-ndjson"
    assert x["data"] == b"".join(lines)
    assert "raw_bytes" not in w.take_stats()
    w.close(5)


@pytest.mark.parametrize("plugin,main", [("paprika_image_pull", "image_main.py"),
                                         ("page_text_refetch", "refetch_main.py")])
def test_both_writers_have_the_setting_off_by_default(plugin, main):
    yml = (_PL / plugin / "plugin.yaml").read_text(encoding="utf-8")
    i = yml.index("key: page_bundle_gzip")
    assert "default: 0" in yml[i:i + 200]
    src = (_PL / plugin / main).read_text(encoding="utf-8")
    assert "page_bundle_gzip" in src and "gzip_lines=" in src
