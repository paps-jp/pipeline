"""image-pull がページの束を pinion に書く試し (identity personing 設計 §7.15)。

pinion の中の検索 (pinion-search-text) の精度と速さを、本番の実データで今の索引・画面と比べるため、
解析したページを 1 ページ 1 行の JSON にして tick ごとにまとめ、S3 互換の pinion に PUT する。ここで固定するのは:

  1. 解析が、登録語に当たらないページでも 6 欄 (title・h1・ld・description・alt・body) を返すこと (want_text)
  2. 束の 1 行の形 (crawl_id・site・fetched_at・6 欄・image_ids) と、物のキー・大きさの上限での分け方
  3. PUT は背景のスレッドで、tick は待たない。書けない・待ち行列があふれたときは数えるだけで、例外を出さない
  4. tick 末の集め方: 画像の番号は語の索引と 1 度だけ引き、今の書きこみはそのまま。既定は止めてある
"""

from __future__ import annotations

import importlib.util
import json
import sys
import threading
import types
from concurrent.futures import Future
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

_DIR = Path(__file__).resolve().parents[1] / "plugins" / "paprika_image_pull"
_IM = _DIR / "image_main.py"
pytestmark = pytest.mark.skipif(not (_DIR / "page_text_store.py").exists(), reason="plugins リポジトリ未チェックアウト")


@pytest.fixture(scope="module")
def pt():
    sys.path.insert(0, str(_DIR))
    import imgpull_page_text
    return imgpull_page_text


@pytest.fixture(scope="module")
def pts():
    sys.path.insert(0, str(_DIR))
    import page_text_store
    return page_text_store


@pytest.fixture(scope="module")
def im():
    if "PIL" not in sys.modules:
        pil = types.ModuleType("PIL")
        img = types.ModuleType("PIL.Image")
        img.open = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("stub"))
        pil.Image = img
        sys.modules["PIL"] = pil
        sys.modules["PIL.Image"] = img
    spec = importlib.util.spec_from_file_location("image_main_page_bundle_test", _IM)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


HTML = """<html><head><title>写真集 | サイト</title><meta name="description" content="新作の説明">
<script type="application/ld+json">{"@type": "Movie", "name": "作品A", "actor": [{"name": "テスト花子"}]}</script>
</head><body><main><h1>見出し</h1><img src="/a.jpg" alt="一枚目"><p>本文の 1 行目。<br>2 行目</p></main>
<img src="/b.jpg" alt="二枚目"></body></html>"""

NOW = datetime(2026, 12, 2, 3, 4, 5, 678000, tzinfo=UTC)


# ---- 1. 解析 -------------------------------------------------------------------------------
def test_parse_page_returns_all_six_fields_even_without_a_hit(pt):
    r = pt.parse_page(HTML.encode(), "https://ex.test/p", [], pt.norm_aliases(["当たらない語"]), want_text=True)
    assert r["hit"] is False and r["body"] == ""               # 照合用の本文は今までどおり hit のときだけ
    t = r["text"]
    assert list(t) == list(pt.KW_FIELDS)                       # title, h1, ld, description, alt, body
    assert t["title"] == "写真集 | サイト" and t["h1"] == "見出し" and t["description"] == "新作の説明"
    assert t["ld"] == "作品A / テスト花子"
    assert t["alt"] == "一枚目\n二枚目"                         # ページの全画像の alt
    assert "本文の 1 行目。" in t["body"] and "2 行目" in t["body"]
    assert "text" not in pt.parse_page(HTML.encode(), "https://ex.test/p", [], [])   # 頼まなければ返さない


# ---- 2. 行・キー・分け方 ------------------------------------------------------------------
def test_bundle_line_shape(pts):
    text = {"title": "T", "h1": "H", "ld": "L", "description": "D", "alt": "a\nb", "body": "本文\n\"引用\""}
    ln = pts.bundle_line(123, "ex.test", pts.bundle_time(NOW), text, [5, 7])
    assert ln.endswith(b"\n") and ln.count(b"\n") == 1           # 欄の改行は \n に逃がして 1 行
    assert "本文".encode() in ln                                  # \uXXXX にしない (大きさ)
    d = json.loads(ln)
    assert d == {"crawl_id": 123, "site": "ex.test", "fetched_at": "2026-12-02T03:04:05Z",
                 "title": "T", "h1": "H", "ld": "L", "description": "D", "alt": "a\nb",
                 "body": "本文\n\"引用\"", "image_ids": [5, 7]}
    d = json.loads(pts.bundle_line(1, None, "2026-12-02T03:04:05Z", {}, []))
    assert d["site"] == "" and d["body"] == "" and d["image_ids"] == []


def test_bundle_time_is_rfc3339_utc(pts):
    jst = timezone(timedelta(hours=9))
    assert pts.bundle_time(datetime(2026, 12, 2, 9, 0, 0, tzinfo=jst)) == "2026-12-02T00:00:00Z"


def test_bundle_key(pts):
    assert pts.bundle_key("pages/", NOW, "ai-gpu1", 42) == "pages/2026-12-02/03/1796180645678-ai-gpu1-42.jsonl"
    assert pts.bundle_key("", NOW, "h", 1, 2) == "2026-12-02/03/1796180645678-h-1-2.jsonl"


def test_bundle_parts_splits_at_the_limit_and_skips_a_line_over_it(pts):
    lines = [b"a" * 40 + b"\n", b"b" * 40 + b"\n", b"c" * 200 + b"\n", b"d" * 10 + b"\n"]
    parts, big = pts.bundle_parts(lines, 90)
    assert big == 1
    assert [n for _b, n in parts] == [2, 1]
    assert parts[0][0] == lines[0] + lines[1] and parts[1][0] == lines[3]
    assert all(len(b) <= 90 for b, _n in parts)
    parts, big = pts.bundle_parts(lines, 100)                   # 41 + 41 + 11 は 100 に入る
    assert big == 1 and [n for _b, n in parts] == [3]
    assert pts.bundle_parts([], 100) == ([], 0)


def test_bundle_limit_stays_under_what_pinion_skips(pts):
    assert pts.BUNDLE_LIMIT < 50 << 20
    w = pts.PageBundleWriter(_Client(), "pages", "pages/", limit=1 << 30, start=False)
    assert w.limit == pts.BUNDLE_LIMIT


# ---- 3. PUT ------------------------------------------------------------------------------
class _Client:
    def __init__(self, fail=False, gate=None):
        self.calls = []
        self.fail = fail
        self.gate = gate

    def put_object(self, **kw):
        if self.gate is not None:
            self.gate.wait(5)
        if self.fail:
            raise OSError("connection refused")
        kw["data"] = kw["data"].read()
        self.calls.append(kw)


def test_writer_puts_each_part_in_the_background(pts):
    c = _Client()
    w = pts.PageBundleWriter(c, "pages", "pages/", limit=1 << 20, host="h")
    big = b"x" * (700 << 10) + b"\n"
    w.write([big, big, b"{}\n"], NOW)
    assert w.flush(5)
    assert [x["object_name"] for x in c.calls] == [f"pages/2026-12-02/03/1796180645678-h-{_pid()}.jsonl",
                                                   f"pages/2026-12-02/03/1796180645678-h-{_pid()}-1.jsonl"]
    assert c.calls[0]["bucket_name"] == "pages" and c.calls[0]["data"] == big
    assert c.calls[1]["data"] == big + b"{}\n"
    for x in c.calls:
        assert x["length"] == len(x["data"]) and x["content_type"] == "application/x-ndjson"
        assert x["part_size"] >= x["length"]                    # 1 回の PUT (multipart にしない)
    s = w.take_stats()
    assert s["put"] == 2 and s["put_pages"] == 3 and s["put_bytes"] == 2 * len(big) + 3 and s["queued"] == 0
    assert "put_ms" in s and "put_ms_max" in s
    assert w.take_stats() == {"queued": 0}                      # 受け取ったら 0 から数え直す
    w.close(5)


def _pid():
    import os
    return os.getpid()


def test_writer_counts_failures_and_does_not_raise(pts):
    w = pts.PageBundleWriter(_Client(fail=True), "pages", "pages/", host="h")
    w.write([b"{}\n", b"{}\n"], NOW)
    assert w.flush(5)
    s = w.take_stats()
    assert s["put_err"] == 1 and s["put_err_pages"] == 2 and "put" not in s
    w.close(5)


def test_writer_does_not_make_the_tick_wait_and_drops_when_the_queue_is_full(pts):
    """pinion が止まっていても tick は待たない。待ち行列があふれた束は捨てて数える。"""
    gate = threading.Event()
    c = _Client(gate=gate)
    w = pts.PageBundleWriter(c, "pages", "pages/", queue_max=1, host="h")
    w.write([b"{}\n"], NOW)                                     # スレッドが取り出して PUT で止まる
    for _ in range(200):
        if w.q.qsize() == 0:
            break
        threading.Event().wait(0.01)
    t0 = datetime.now()
    w.write([b"{}\n"], NOW)                                     # 待ち行列へ
    w.write([b"{}\n", b"{}\n"], NOW)                            # あふれる
    assert (datetime.now() - t0).total_seconds() < 1
    s = w.take_stats()
    assert s["dropped"] == 2 and s["dropped_objects"] == 1
    gate.set()
    assert w.flush(5)
    assert w.take_stats()["put"] == 2
    w.close(5)


def test_writer_counts_a_line_over_the_limit(pts):
    c = _Client()
    w = pts.PageBundleWriter(c, "pages", "", limit=1 << 20, host="h")
    w.write([b"x" * (2 << 20) + b"\n", b"{}\n"], NOW)
    assert w.flush(5)
    s = w.take_stats()
    assert s["too_big"] == 1 and s["put_pages"] == 1
    w.close(5)


def test_bundle_client_reads_endpoint_scheme(pts):
    pytest.importorskip("minio")
    c = pts.bundle_client("https://pinion.test:9000/", "ak", "sk")
    assert c._base_url.host == "pinion.test:9000" and c._base_url.is_https
    c = pts.bundle_client("127.0.0.1:9000", "ak", "sk")
    assert not c._base_url.is_https


# ---- 4. tick 末と設定 ----------------------------------------------------------------------
class _Cur:
    def __init__(self, db):
        self.db = db
        self._rows = []

    def execute(self, sql, params=()):
        self.db.log.append((" ".join(sql.split()), tuple(params)))
        if "FROM crawl_image" in sql:
            if self.db.fail_img:
                raise RuntimeError("db down")
            self._rows = [(h, self.db.img[h]) for h in params if h in self.db.img]
        else:
            self._rows = []

    def executemany(self, sql, rows):
        self.db.log.append((" ".join(sql.split()), list(rows)))

    def fetchone(self):
        return (0,)

    def fetchall(self):
        return self._rows

    def close(self):
        pass


class _Db:
    def __init__(self, img=None, fail_img=False):
        self.log = []
        self.img = img or {}
        self.fail_img = fail_img

    def cursor(self):
        return _Cur(self)

    def commit(self):
        pass

    def rollback(self):
        pass


class _Writer:
    def __init__(self):
        self.got = []

    def write(self, lines, now):
        self.got.append((lines, now))

    def take_stats(self):
        return {"put": 3, "queued": 0}


def _done(r):
    f = Future()
    f.set_result(r)
    return f


def _res(text=None, title="T"):
    r = {"title": title, "description": "", "h1": "", "ld": "", "body": "", "body_len": 10, "imgs": [],
         "imgs_dom": 0, "imgs_matched": 0, "hit": False, "cpu_ms": 1.0}
    if text is not None:
        r["text"] = text
    return r


def _state(im, mode=1, **kw):
    st = {}
    im._page_text_init(st, {"page_text_mode": mode, "page_text_wait_s": 0.01, **kw}, _Db())
    im._page_kw_init(st, {}, _Db())
    im._page_ng_init(st, {})
    return st


TEXT = {"title": "T", "h1": "H", "ld": "", "description": "D", "alt": "a", "body": "本文"}


def test_collect_hands_a_line_per_page_to_the_writer(im, pts):
    st = _state(im, 1)
    w = _Writer()
    st["pb_writer"] = w
    a1, a2, a3 = "https://cdn/1.jpg", "https://cdn/2.jpg", "https://cdn/3.jpg"
    st["pt_pending"] = [
        (_done(_res(TEXT)), 10, "ex.test", "https://ex.test/1", "j1", [a2, a1, a3]),
        (_done(_res(TEXT)), 11, "ex.test", "https://ex.test/2", "j2", []),
        (_done({"error": "TimeoutError"}), 12, "ex.test", "https://ex.test/3", "j3", []),
        (_done(_res(None)), 13, "ex.test", "https://ex.test/4", "j4", []),     # 束を書く前に投げた解析
    ]
    db = _Db(img={pts.url_sha(a1): 101, pts.url_sha(a2): 102})           # 3 はまだ crawl_image に無い
    out = {}
    im._page_text_collect(st, db, out)
    assert len(w.got) == 1
    lines, now = w.got[0]
    docs = [json.loads(x) for x in lines]
    assert [d["crawl_id"] for d in docs] == [10, 11]
    assert docs[0]["image_ids"] == [101, 102] and docs[1]["image_ids"] == []
    assert docs[0]["fetched_at"] == pts.bundle_time(now) and docs[0]["site"] == "ex.test"
    assert {k: docs[0][k] for k in TEXT} == TEXT
    pt = out["page_text"]
    assert pt["bundle_pages"] == 2 and pt["bundle_no_text"] == 1 and pt["parse_err"] == 1
    assert pt["bundle_put"] == 3 and pt["bundle_queued"] == 0 and "bundle_build_ms" in pt
    assert not [x for x in db.log if x[0].startswith(("UPDATE", "INSERT"))]      # mode=1 は今までどおり書かない
    assert len([x for x in db.log if "FROM crawl_image" in x[0]]) == 1


def test_collect_shares_the_image_lookup_with_the_keyword_index(im, pts, monkeypatch):
    st = _state(im, 1)
    st["page_kw_mode"] = 1
    st["pb_writer"] = _Writer()
    seen = {}
    monkeypatch.setattr(im, "_page_kw_write", lambda state, db, pages, s, img=None: seen.update(img=img))
    r = _res(TEXT)
    r["kw"] = [("語", 0, 1)]
    a = "https://cdn/1.jpg"
    st["pt_pending"] = [(_done(r), 10, "s", "u", "j", [a])]
    db = _Db(img={pts.url_sha(a): 7})
    im._page_text_collect(st, db, {})
    assert seen["img"] == {pts.url_sha(a): 7}
    assert json.loads(st["pb_writer"].got[0][0][0])["image_ids"] == [7]


def test_collect_writes_the_bundle_without_image_ids_when_the_lookup_fails(im):
    st = _state(im, 2)
    st["pb_writer"] = _Writer()
    st["pt_pending"] = [(_done(_res(TEXT)), 10, "s", "u", "j", ["https://cdn/1.jpg"])]
    out = {}
    im._page_text_collect(st, _Db(fail_img=True), out)
    assert json.loads(st["pb_writer"].got[0][0][0])["image_ids"] == []
    assert out["page_text"]["bundle_img_err"] == 1


def test_collect_keeps_going_when_the_writer_breaks(im):
    st = _state(im, 2)

    class _Broken(_Writer):
        def write(self, lines, now):
            raise RuntimeError("boom")

    st["pb_writer"] = _Broken()
    st["pt_pending"] = [(_done(_res(TEXT, title="タイトル")), 10, "s", "u", "j", [])]
    db, out = _Db(), {}
    im._page_text_collect(st, db, out)
    assert out["page_text"]["bundle_err"] == 1
    assert [x for x in db.log if x[0].startswith("UPDATE crawl SET title")]        # 今の書きこみは続く


def test_collect_without_a_writer_asks_nothing_more(im):
    st = _state(im, 1)
    im._page_bundle_init(st, {}, {})
    st["pt_pending"] = [(_done(_res(TEXT)), 10, "s", "u", "j", ["https://cdn/1.jpg"])]
    db, out = _Db(), {}
    im._page_text_collect(st, db, out)
    assert db.log == [] and not [k for k in out["page_text"] if k.startswith("bundle_")]


def test_page_bundle_is_off_by_default_and_needs_text_mode_endpoint_and_keys(im, monkeypatch):
    made = []
    monkeypatch.setattr(im._pts, "bundle_client", lambda *a: made.append(a) or _Client())
    full = {"page_bundle_mode": 1, "page_bundle_endpoint": "127.0.0.1:9000",
            "page_bundle_access_key": "ak", "page_bundle_secret_key": "sk"}
    for st, kw, env in [
        (_state(im, 2), {}, {}),                                          # 既定
        (_state(im, 0), full, {}),                                        # page_text_mode=0
        (_state(im, 2), {**full, "page_bundle_endpoint": ""}, {}),        # 書き先なし
        (_state(im, 2), {**full, "page_bundle_secret_key": ""}, {}),      # 鍵なし
    ]:
        im._page_bundle_init(st, kw, env)
        assert st["pb_writer"] is None and st["page_bundle_mode"] == 0
    assert made == []
    st = _state(im, 1)
    im._page_bundle_init(st, {**full, "page_bundle_max_mb": 4, "page_bundle_queue_max": 3},
                         {"PAGE_BUNDLE_ACCESS_KEY": "env-ak", "PAGE_BUNDLE_SECRET_KEY": "env-sk"})
    w = st["pb_writer"]
    assert made == [("127.0.0.1:9000", "env-ak", "env-sk", "us-east-1", 30.0)]    # .env の鍵が先
    assert w.bucket == "pages" and w.prefix == "pages/" and w.limit == 4 << 20 and w.q.maxsize == 3
    im.teardown(st)
    assert st["pb_writer"] is None


def test_page_bundle_stays_off_when_the_client_cannot_be_made(im, monkeypatch):
    monkeypatch.setattr(im._pts, "bundle_client", lambda *a: (_ for _ in ()).throw(ImportError("minio")))
    st = _state(im, 1)
    im._page_bundle_init(st, {"page_bundle_mode": 1, "page_bundle_endpoint": "h:1", "page_bundle_access_key": "a",
                              "page_bundle_secret_key": "s"}, {})
    assert st["pb_writer"] is None and st["page_bundle_mode"] == 0


def test_submit_asks_for_all_fields_when_writing_bundles(im):
    st = _state(im, 1)
    st["pb_writer"] = _Writer()

    class _Resp:
        def read(self, n):
            return b"<title>x</title>"

        def close(self):
            pass

        def release_conn(self):
            pass

    st.update({"hub_ram_client": types.SimpleNamespace(get_object=lambda b, k: _Resp()), "hub_bucket": "paprika"})
    sent = []
    st["pt_pool"] = types.SimpleNamespace(submit=lambda req: sent.append(req) or _done(_res()), restarts=0)
    st["pt_alias_at"] = 1e18                                              # 登録語は読みに行かない
    im._page_text_submit(st, _Db(), "j1", 10, "s", "https://ex.test/1", [])
    assert sent[0][6] is True
