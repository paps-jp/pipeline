"""page-text-refetch (identity personing 設計 §7.13): 文字の無い期間のページを HTTP の GET だけで取り直す。

ここで固定するのは:
  1. 日本語の入った URL をそのまま GET できる形にする (試しで 6/90 がこれで落ちた)
  2. Shift_JIS・EUC-JP のページを UTF-8 に直してから解析する (parse_page は UTF-8 として読む)
  3. 応答の分け方 (取れた / 消えた / 断られた / あとで取り直す / サイトが無い)
  4. parse_page に画像の URL を渡さなければ、DOM の <img> の URL (image-pull と同じ正規化) を使う
  5. 1 サイト分の取り方: 同じサイトは間隔をあける・取れたページだけ書く物に入れる・続けて断られた数を数える
  6. 書きこみ: mode=1 は何も書かない (待ち行列も進めない)。mode=2 は image-pull と同じ書き先に書き、待ち行列から消す
  7. 1 日の上限に届いたら取りに行かない
  8. ページの束 (§7.15): image-pull と同じ行に src・refetched_at を足し、fetched_at は元の取り込みの時刻 (UTC)。
     1 回の取り直しごとに 1 つにまとめて渡す。mode=1 では作らない。書き先が無ければ止まる
"""

from __future__ import annotations

import importlib.util
import json
import sys
from collections import Counter
from pathlib import Path

import pytest

_PLUG = Path(__file__).resolve().parents[1] / "plugins"
_RM = _PLUG / "page_text_refetch" / "refetch_main.py"
_IPDIR = _PLUG / "paprika_image_pull"
pytestmark = pytest.mark.skipif(not _RM.exists(), reason="plugins リポジトリ未チェックアウト")


@pytest.fixture(scope="module")
def rm():
    sys.path.insert(0, str(_IPDIR))
    spec = importlib.util.spec_from_file_location("refetch_main_test", _RM)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def pt():
    sys.path.insert(0, str(_IPDIR))
    import imgpull_page_text
    return imgpull_page_text


@pytest.fixture(scope="module")
def store():
    sys.path.insert(0, str(_IPDIR))
    import page_text_store
    return page_text_store


# ---- 1. URL ----
def test_quote_url_encodes_japanese_path_query_and_host(rm):
    u = rm.quote_url("https://例え.jp/作品/ハナコ 01?q=花子&x=1#frag")
    assert u.startswith("https://xn--")
    assert "%E4%BD%9C%E5%93%81/" in u and "%E8%8A%B1%E5%AD%90" in u and "%20" in u
    assert "#" not in u
    u.encode("ascii")


def test_quote_url_keeps_already_encoded_urls(rm):
    u = "https://ex.test/a/%E4%BD%9C?x=%E8%8A%B1&y=1"
    assert rm.quote_url(u) == u


# ---- 2. 文字コード ----
def test_to_utf8_from_header_and_meta(rm):
    html = "<html><head><title>ハナコ</title></head></html>"
    sj = html.encode("cp932")
    assert rm.to_utf8(sj, "text/html; charset=Shift_JIS").decode("utf-8") == html
    meta = ('<html><head><meta charset="EUC-JP"><title>ハナコ</title></head></html>')
    assert "ハナコ" in rm.to_utf8(meta.encode("euc_jp"), "text/html").decode("utf-8")
    meta2 = '<meta http-equiv="Content-Type" content="text/html; charset=shift_jis"><title>花子</title>'
    assert "花子" in rm.to_utf8(meta2.encode("cp932"), "").decode("utf-8")
    u8 = html.encode("utf-8")
    assert rm.to_utf8(u8, "text/html; charset=UTF-8") is u8
    assert rm.to_utf8(u8, "text/html") is u8               # 何も書いていなければ UTF-8 とみなす
    assert rm.to_utf8(b"<meta charset=nonsense>x", "") == b"<meta charset=nonsense>x"


# ---- 3. 分け方 ----
@pytest.mark.parametrize("status,err,kind", [
    (200, None, "ok"), (404, None, "gone"), (410, None, "gone"), (403, None, "block"), (401, None, "block"),
    (429, None, "retry"), (503, None, "retry"), (None, "timeout", "retry"), (None, "conn", "retry"),
    (None, "dns", "dead"), (301, None, "skip"), (418, None, "skip"),
])
def test_classify(rm, status, err, kind):
    assert rm.classify(status, err) == kind


def test_is_html(rm):
    assert rm.is_html("text/html; charset=utf-8") and rm.is_html("") and rm.is_html("application/xhtml+xml")
    assert not rm.is_html("image/jpeg") and not rm.is_html("application/json")


# ---- 4. DOM の画像 ----
def test_parse_page_uses_dom_images_when_no_assets(pt):
    html = ('<html><head><title>ハナコ 作品</title></head><body><main>'
            '<img src="/img/a.jpg?w=200" alt="ハナコ"><img data-src="https://cdn.test/b.png"></main></body></html>').encode()
    r = pt.parse_page(html, "https://ex.test/p/1", None, pt.norm_aliases(["ハナコ"]))
    assert r["hit"] and r["dom_assets"]
    assert all(u.startswith("https://") for u in r["dom_assets"])
    assert [i["u"] for i in r["imgs"]] == r["dom_assets"] and r["imgs"][0]["alt"] == "ハナコ"
    r2 = pt.parse_page(html, "https://ex.test/p/1", [], [])
    assert "dom_assets" not in r2           # image-pull からの呼び方 (asset を渡す) は今までどおり


# ---- 5. 1 サイト分 ----
PAGE = ('<html><head><title>ハナコ 新作</title><meta name="description" content="説明"></head>'
        '<body><main><img src="https://cdn.test/a.jpg" alt="ハナコ"></main></body></html>').encode("cp932")


def _state(rm, store, responses, **kw):
    calls = []

    def fake_fetch(url, timeout_s, max_bytes):
        calls.append(url)
        return responses[url]
    st = {"fetch": fake_fetch, "timeout_s": 1.0, "max_bytes": 1 << 20, "domain_min_interval_ms": 0,
          "max_attempts": 3, "kw_mode": 0, "ng_mode": 0, "mode": 2, "block_after": 3, "retry_after_s": 3600,
          "pool": store.PageTextPool(1, 5.0), "store": store, "page_text_candidate_max": 100, "pt_cand_n": (0, 1e18)}
    st["pool"].inline = True          # 解析は同じプロセスで (テストの差し替えが子プロセスに届かないので)
    st.update(kw)
    return st, calls


def test_run_site_sorts_results_and_counts_refusals(rm, store, pt):
    ok_ct = "text/html; charset=Shift_JIS"
    resp = {
        "https://ex.test/1": (200, PAGE, ok_ct, None, "https://ex.test/1"),
        "https://ex.test/2": (404, b"", "", None, "https://ex.test/2"),
        "https://ex.test/3": (None, b"", "", "timeout", "https://ex.test/3"),
        "https://ex.test/4": (None, b"", "", "timeout", "https://ex.test/4"),
        "https://ex.test/5": (200, b"\xff\xd8", "image/jpeg", None, "https://ex.test/5"),
        "https://ex.test/6": (403, b"", "", None, "https://ex.test/6"),
        "https://ex.test/7": (403, b"", "", None, "https://ex.test/7"),
    }
    st, calls = _state(rm, store, resp)
    rows = [(1, "https://ex.test/1", 0), (2, "https://ex.test/2", 0), (3, "https://ex.test/3", 0),
            (4, "https://ex.test/4", 2), (5, "https://ex.test/5", 0), (6, "https://ex.test/6", 0),
            (7, "https://ex.test/7", 0)]
    res = rm.run_site(st, "ex", rows, pt.norm_aliases(["ハナコ"]), deadline=1e18)
    assert calls == [r[1] for r in rows]
    assert res["titles"] == [("ハナコ 新作", "説明", 1)]          # Shift_JIS を直してから読んでいる
    assert len(res["cands"]) == 1 and res["cands"][0][0] == 1 and res["cands"][0][3] == "refetch"
    assert json.loads(res["cands"][0][9])[0]["u"] == "https://cdn.test/a.jpg"
    assert res["retry"] == [3]                                     # 4 はもう 3 回目なので取り直さない
    assert sorted(res["done"]) == [1, 2, 4, 5, 6, 7]
    s = res["st"]
    assert (s["fetched"], s["ok"], s["titled"], s["hit"], s["gone"], s["not_html"]) == (7, 1, 1, 1, 1, 1)
    assert s["failed"] == 4 and s["block"] == 2
    assert res["block_streak"] == 2                                # 最後に取れてから続けて断られた数


def test_run_site_passes_keywords_with_dom_images(rm, store, pt, monkeypatch):
    resp = {"https://ex.test/1": (200, PAGE, "text/html; charset=shift_jis", None, "https://ex.test/1")}
    st, _ = _state(rm, store, resp, kw_mode=1)
    monkeypatch.setattr(pt, "extract_keywords", lambda fields: [("ハナコ", 0, 1)])
    res = rm.run_site(st, "ex", [(1, "https://ex.test/1", 0)], [], deadline=1e18)
    assert res["kw"] == [(1, "ex", [("ハナコ", 0, 1)], ["https://cdn.test/a.jpg"])]   # 画像は DOM の URL で索引の画像に結ぶ
    assert res["cands"] == []                                       # 登録語が無ければ候補にはしない
    assert res["titles"] == [("ハナコ 新作", "説明", 1)]
    monkeypatch.setattr(pt, "extract_keywords", lambda fields: None)   # Sudachi が無い → 索引には入れない
    res = rm.run_site(st, "ex", [(1, "https://ex.test/1", 0)], [], deadline=1e18)
    assert res["kw"] == [] and res["titles"]


def test_run_site_stops_before_the_deadline(rm, store):
    st, calls = _state(rm, store, {}, timeout_s=10.0)
    res = rm.run_site(st, "ex", [(1, "https://ex.test/1", 0)], [], deadline=0)
    assert calls == [] and res["done"] == [] and res["retry"] == []


# ---- 6. 書きこみ ----
class _Cur:
    def __init__(self, db):
        self.db = db
        self.description = None
        self.rowcount = 0
        self._rows = []

    def execute(self, sql, params=()):
        self.db.sql.append((" ".join(sql.split()), tuple(params)))
        self._rows = self.db.answer(sql, params)
        self.description = [("x",)] if self._rows is not None else None

    def executemany(self, sql, rows):
        self.db.sql.append((" ".join(sql.split()), [tuple(r) for r in rows]))

    def fetchall(self):
        return self._rows or []

    def fetchone(self):
        return (self._rows or [None])[0]

    def close(self):
        pass


class _Db:
    def __init__(self, streak=0):
        self.sql = []
        self.streak = streak
        self.commits = 0

    def answer(self, sql, params):
        if "SELECT fail_streak" in sql:
            return [(self.streak,)]
        if sql.strip().startswith("SELECT"):
            return []
        return None

    def cursor(self):
        return _Cur(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        pass


def _res(st=None, **kw):
    r = {"site": "ex", "done": [1, 2], "retry": [3], "titles": [("t", None, 1)], "cands": [], "kw": [], "ng": [],
         "st": Counter(st or {"fetched": 3, "ok": 1, "titled": 1, "failed": 1}), "last": "200",
         "block_streak": 0, "dead_streak": 0}
    r.update(kw)
    return r


def test_write_site_mode1_writes_nothing(rm, store):
    db = _Db()
    rm.write_site({"mode": 1, "store": store}, db, _res())
    assert db.sql == [] and db.commits == 0


def test_write_site_mode2_writes_like_image_pull_and_advances_the_queue(rm, monkeypatch):
    got = {}

    class FakeStore:
        def write_titles(self, db, titles, st):
            got["titles"] = titles

        def write_candidates(self, state, db, cands, st):
            got["cands"] = cands

        def page_kw_write(self, state, db, pages, st):
            got["kw"] = pages
            st["kw_pages"] += len(pages)

        def page_ng_write(self, state, pages, st):
            got["ng"] = pages

    db = _Db()
    res = _res(kw=[(1, "ex", [("ハナコ", 0, 1)], ["https://cdn.test/a.jpg"])])
    rm.write_site({"mode": 2, "store": FakeStore(), "retry_after_s": 60, "block_after": 20}, db, res)
    assert got["titles"] == [("t", None, 1)] and got["kw"][0][3] == ["https://cdn.test/a.jpg"] and "ng" not in got
    sqls = [s for s, _p in db.sql]
    assert any(s.startswith("DELETE FROM page_text_refetch_q WHERE crawl_id IN (%s,%s)") for s in sqls)
    assert any("SET attempts=attempts+1" in s for s in sqls)
    upd = next(p for s, p in db.sql if s.startswith("UPDATE page_text_refetch_site SET fetched"))
    assert upd[:5] == (3, 1, 1, 0, 1) and upd[-1] == "ex"
    assert any(s.startswith("INSERT INTO page_text_refetch_day") for s in sqls)
    assert not any("SET state=" in s for s in sqls)
    assert res["st"]["kw_pages"] == 1


def test_write_site_stops_a_site_that_keeps_refusing(rm, store, monkeypatch):
    class Quiet:
        def __getattr__(self, name):
            return lambda *a, **k: None
    db = _Db(streak=25)
    res = _res(st={"fetched": 5, "failed": 5}, block_streak=5, titles=[])
    rm.write_site({"mode": 2, "store": Quiet(), "retry_after_s": 60, "block_after": 20}, db, res)
    stop = [p for s, p in db.sql if "SET state=%s" in s]
    assert stop == [("blocked", "ex")] and res["st"]["sites_blocked"] == 1
    db2 = _Db(streak=25)
    res2 = _res(st={"fetched": 5, "failed": 5}, dead_streak=5, titles=[])
    rm.write_site({"mode": 2, "store": Quiet(), "retry_after_s": 60, "block_after": 20}, db2, res2)
    assert [p for s, p in db2.sql if "SET state=%s" in s] == [("dead", "ex")]
    db3 = _Db(streak=25)                       # 1 件でも取れていれば止めない
    rm.write_site({"mode": 2, "store": Quiet(), "retry_after_s": 60, "block_after": 20}, db3,
                  _res(st={"fetched": 5, "ok": 1, "failed": 4}, block_streak=4))
    assert not [p for s, p in db3.sql if "SET state=%s" in s]


# ---- 7. 1 日の上限 ----
def test_run_pass_does_nothing_when_the_daily_cap_is_reached(rm, monkeypatch):
    monkeypatch.setattr(rm, "seed_sites", lambda state, db: {"seed_sites": 0})
    monkeypatch.setattr(rm, "fill_queue", lambda state, db: {})
    monkeypatch.setattr(rm, "fetched_today", lambda db: 300)
    called = []
    monkeypatch.setattr(rm, "run_site", lambda *a, **k: called.append(a))

    class D:
        def close(self):
            pass
    st = {"seed_every_s": 3600, "seed_at": 0.0, "daily_max": 300, "sites_in_flight": 4, "per_site_batch": 50,
          "connect": lambda state: D()}
    out = rm.run_pass(st, deadline=1e18)
    assert called == [] and out["daily_left"] == 0


# ---- 8. ページの束 ----
class _Writer:
    def __init__(self):
        self.calls = []

    def write(self, lines, now):
        self.calls.append(list(lines))

    def take_stats(self):
        return {"put": len(self.calls)}

    def close(self, timeout_s=10.0):
        self.closed = True


def test_run_site_keeps_the_page_text_only_when_bundles_are_on(rm, store, pt):
    resp = {"https://ex.test/1": (200, PAGE, "text/html; charset=shift_jis", None, "https://ex.test/1")}
    st, _ = _state(rm, store, resp, pb_writer=_Writer())
    res = rm.run_site(st, "ex", [(1, "https://ex.test/1", 0)], [], deadline=1e18)
    (cid, site, text, assets), = res["pb"]
    assert (cid, site, assets) == (1, "ex", ["https://cdn.test/a.jpg"])
    assert text["title"] == "ハナコ 新作" and text["description"] == "説明" and set(text) == set(store.BUNDLE_FIELDS)
    st2, _ = _state(rm, store, resp)                     # 束を書かないときは 6 欄を作らせない
    assert rm.run_site(st2, "ex", [(1, "https://ex.test/1", 0)], [], deadline=1e18)["pb"] == []


class _BundleDb(_Db):
    def __init__(self, times, imgs):
        super().__init__()
        self.times = times
        self.imgs = imgs

    def answer(self, sql, params):
        if sql.startswith("SELECT id, downloaded_at"):
            return [(c, self.times[c], 9 * 3600) for c in params if c in self.times]
        if sql.startswith("SELECT url_sha256, id FROM crawl_image"):
            return [(h, self.imgs[h]) for h in params if h in self.imgs]
        return super().answer(sql, params)


def _pb_state(rm, store, **kw):
    got = {}

    class S:
        BUNDLE_FIELDS = store.BUNDLE_FIELDS
        page_image_ids = staticmethod(store.page_image_ids)
        kw_image_ids = staticmethod(store.kw_image_ids)

        def write_titles(self, db, titles, st):
            pass

        def write_candidates(self, state, db, cands, st):
            pass

        def page_kw_write(self, state, db, pages, st, img=None):
            got["kw_img"] = img

        def page_ng_write(self, state, pages, st):
            pass
    st = {"mode": 2, "store": S(), "retry_after_s": 60, "block_after": 20, "pb_writer": _Writer(), "pb_lines": [],
          "page_bundle_time": "crawl"}
    st.update(kw)
    return st, got


def test_write_site_makes_bundle_lines_with_the_original_ingest_time(rm, store):
    from datetime import datetime
    import hashlib
    sha = hashlib.sha256(b"https://cdn.test/a.jpg").digest()
    db = _BundleDb({1: datetime(2026, 7, 1, 18, 0, 5)}, {sha: 77})     # DB の時刻は UTC+9
    text = {f: "" for f in store.BUNDLE_FIELDS}
    text.update(title="ハナコ 新作", body="本文")
    pb = [(1, "ex", text, ["https://cdn.test/a.jpg", "https://cdn.test/none.jpg"]), (2, "ex", dict(text), [])]
    kw = [(1, "ex", [("ハナコ", 0, 1)], ["https://cdn.test/a.jpg"])]
    st, got = _pb_state(rm, store)
    res = _res(kw=kw, pb=pb)
    rm.write_site(st, db, res)
    assert got["kw_img"] == {sha: 77}                     # 画像の番号は語の索引と束で 1 度だけ引く
    assert sum(1 for s, _p in db.sql if s.startswith("SELECT url_sha256")) == 1
    l1, l2 = [json.loads(x) for x in st["pb_lines"]]
    assert l1["crawl_id"] == 1 and l1["site"] == "ex" and l1["fetched_at"] == "2026-07-01T09:00:05Z"
    assert l1["image_ids"] == [77] and l1["title"] == "ハナコ 新作" and l1["body"] == "本文"
    assert l1["src"] == "refetch" and l1["refetched_at"].endswith("Z")
    assert [k for k in l1][:3] == ["crawl_id", "site", "fetched_at"]
    assert l2["fetched_at"] == l2["refetched_at"]         # 元の時刻が引けなければ取り直した時刻
    assert res["st"]["bundle_pages"] == 2 and res["st"]["bundle_no_crawl_time"] == 1
    assert st["pb_writer"].calls == []                    # PUT するのは run_pass の終わり


def test_write_site_bundle_time_refetch_does_not_read_crawl(rm, store):
    db = _BundleDb({1: None}, {})
    text = {f: "x" for f in store.BUNDLE_FIELDS}
    st, _ = _pb_state(rm, store, page_bundle_time="refetch")
    rm.write_site(st, db, _res(pb=[(1, "ex", text, [])]))
    assert not any(s.startswith("SELECT id, downloaded_at") for s, _p in db.sql)
    line = json.loads(st["pb_lines"][0])
    assert line["fetched_at"] == line["refetched_at"]


def test_write_site_mode1_makes_no_bundle(rm, store):
    st, _ = _pb_state(rm, store, mode=1)
    db = _Db()
    rm.write_site(st, db, _res(pb=[(1, "ex", {f: "x" for f in store.BUNDLE_FIELDS}, [])]))
    assert st["pb_lines"] == [] and db.sql == []


def test_bundle_flush_hands_one_pass_to_the_writer_and_clears(rm):
    w = _Writer()
    st = {"pb_writer": w, "pb_lines": [b"a\n", b"b\n"]}
    rm.bundle_flush(st)
    rm.bundle_flush(st)                                   # 空なら渡さない
    assert w.calls == [[b"a\n", b"b\n"]] and st["pb_lines"] == []
    st2 = {"pb_writer": None, "pb_lines": [b"a\n"]}
    rm.bundle_flush(st2)
    assert st2["pb_lines"] == []


def test_run_pass_flushes_once_after_all_sites(rm, monkeypatch):
    monkeypatch.setattr(rm, "seed_sites", lambda state, db: {})
    monkeypatch.setattr(rm, "fill_queue", lambda state, db: {})
    monkeypatch.setattr(rm, "fetched_today", lambda db: 0)
    monkeypatch.setattr(rm, "_aliases", lambda state, db: [])
    monkeypatch.setattr(rm, "_q", lambda db, sql, p=(): [("a",), ("b",)] if "FROM page_text_refetch_site" in sql
                        else [(1, "u", 0)])
    monkeypatch.setattr(rm, "run_site", lambda state, site, rows, aliases, deadline: {"site": site, "st": Counter(fetched=1)})

    def fake_write(state, db, res):
        state["pb_lines"].append(res["site"].encode())
    monkeypatch.setattr(rm, "write_site", fake_write)

    class D:
        def close(self):
            pass
    w = _Writer()
    st = {"seed_every_s": 3600, "seed_at": 1e18, "daily_max": 300, "sites_in_flight": 4, "per_site_batch": 50,
          "connect": lambda state: D(), "pb_writer": w, "pb_lines": []}
    out = rm.run_pass(st, deadline=1e18)
    assert out["fetched"] == 2 and len(w.calls) == 1 and sorted(w.calls[0]) == [b"a", b"b"]


def test_bundle_init_needs_an_endpoint_and_keys(rm, store, monkeypatch):
    st = {"store": store}
    rm.bundle_init(st, {"page_bundle_mode": 1}, {})
    assert st["page_bundle_mode"] == 0 and st["pb_writer"] is None
    made = {}

    class FakeStore:
        @staticmethod
        def bundle_client(endpoint, access, secret, region, timeout_s):
            made["client"] = (endpoint, region, timeout_s)
            return "client"

        class PageBundleWriter:
            def __init__(self, client, bucket, prefix, limit, queue_max, gzip_lines=False):
                made["writer"] = (client, bucket, prefix, limit, queue_max, gzip_lines)
    st = {"store": FakeStore()}
    env = {"PAGE_BUNDLE_ENDPOINT": "http://pinion.test:9000", "PAGE_BUNDLE_ACCESS_KEY": "a", "PAGE_BUNDLE_SECRET_KEY": "s"}
    rm.bundle_init(st, {"page_bundle_mode": 1, "page_bundle_max_mb": 16}, env)
    assert st["page_bundle_mode"] == 1 and st["pb_writer"] is not None and st["page_bundle_time"] == "crawl"
    assert made["client"] == ("http://pinion.test:9000", "us-east-1", 30.0)
    assert made["writer"] == ("client", "pages", "pages/", 16 << 20, 8, False)   # gzip は既定でしない
    rm.bundle_init({"store": FakeStore()}, {"page_bundle_mode": 1, "page_bundle_gzip": 1}, env)
    assert made["writer"][-1] is True
    st0 = {"store": FakeStore()}
    rm.bundle_init(st0, {}, env)                          # 既定は止めておく
    assert st0["page_bundle_mode"] == 0 and st0["pb_writer"] is None
