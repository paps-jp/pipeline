"""採番の衝突の修正 (file_no_fix) と、 tick 内の同じ URL の取り直しの抑止 (tick_dedup)。

    python test_fileno_dedup.py              # 偽の DB / 偽の MinIO だけ (何にもつながない)
    python test_fileno_dedup.py --real-db    # 加えて本物の DB で LAST_INSERT_ID の性質を見る (SELECT のみ)
    python test_fileno_dedup.py --real-jobs  # 加えて、 まだ処理されていない本物のジョブで
                                             # tick_dedup が何件待たせるかを数える (読み取りのみ)

image_main.py と同じディレクトリに置いて、 プラグインの venv で走らせる。
一時ファイル (合成した JPEG) は /dev/shm が在ればそこに作る。
"""
from __future__ import annotations

import collections
import json
import os
import random
import shutil
import sys
import tempfile
import threading
from io import BytesIO
from pathlib import Path

import image_main as m


# ── 偽の DB ────────────────────────────────────────────────────────────────
class _DbErr(Exception):
    def __init__(self, errno, msg):
        super().__init__(msg)
        self.errno = errno


class _World:
    """サーバ側の状態 (全接続で共有)。"""

    def __init__(self, sites=("s1",), start=100):
        self.lock = threading.Lock()
        self.next_no = {s: start for s in sites}
        self.urls = {}                 # url -> image_id
        self.file_nos = set()          # (site, file_no)
        self.marked = set()            # image_id
        self.next_id = 1
        self.always_collide = False
        self.interleave = None         # UPDATE crawl_config の直後に 1 回だけ呼ぶ
        self.sql = []
        self.acquired = 0
        self.released = 0


class _Cur:
    def __init__(self, conn):
        self.c, self.rows, self.rowcount, self.lastrowid = conn, [], -1, None

    def execute(self, sql, params=()):
        w = self.c.world
        w.sql.append(sql)
        if "UPDATE crawl_config" in sql:
            site = params[0]
            with w.lock:
                if site not in w.next_no:
                    self.rowcount = 0
                    return
                w.next_no[site] += 1
                if "LAST_INSERT_ID(next_no + 1)" in sql:
                    self.c.last_insert_id = w.next_no[site]
                self.rowcount = 1
            hook, w.interleave = w.interleave, None
            if hook:
                hook()
        elif sql == "SELECT LAST_INSERT_ID()":
            self.rows = [(self.c.last_insert_id,)]
        elif "SELECT next_no FROM crawl_config" in sql:
            self.rows = [(w.next_no[params[0]],)] if params[0] in w.next_no else []
        elif "INSERT INTO crawl_image" in sql:
            url, _crawl_ids, site, file_no = params[:4]
            with w.lock:
                if url in w.urls:
                    raise _DbErr(1062, "Duplicate entry '\\xAB...' for key 'uidx_url_sha256'")
                if w.always_collide or (site, file_no) in w.file_nos:
                    raise _DbErr(1062, f"Duplicate entry '{site}-{file_no}' for key 'site_file_no'")
                w.file_nos.add((site, file_no))
                w.urls[url] = self.lastrowid = w.next_id
                w.next_id += 1
        elif "UPDATE crawl_image SET download_status=NULL" in sql:
            w.marked.add(params[0])
        elif "FROM crawl_image WHERE" in sql:
            self.rows = []
        else:
            raise AssertionError("unexpected SQL: " + sql[:80])

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def close(self):
        pass


class _Conn:
    def __init__(self, world):
        self.world, self.last_insert_id = world, 0

    def cursor(self):
        return _Cur(self)


class _Pool:
    def __init__(self, world):
        self.world = world

    def acquire(self):
        self.world.acquired += 1
        return _Conn(self.world)

    def release(self, conn, broken=False):
        self.world.released += 1
        assert not broken


# ── 偽の MinIO ─────────────────────────────────────────────────────────────
class _Resp:
    def __init__(self, data):
        self._d = data

    def read(self):
        return self._d

    def close(self):
        pass

    def release_conn(self):
        pass


class _Minio:
    def __init__(self, data=b""):
        self.data, self.gets, self.puts = data, [], []

    def get_object(self, bucket, key):
        self.gets.append(key)
        return _Resp(self.data)

    def fput_object(self, bucket, key, path, content_type=None):
        assert Path(path).exists()
        self.puts.append(key)


def _jpeg() -> bytes:
    from PIL import Image
    rnd = random.Random(7)
    img = Image.frombytes("RGB", (96, 96), bytes(rnd.randrange(256) for _ in range(96 * 96 * 3)))
    buf = BytesIO()
    img.save(buf, format="JPEG", quality=95)
    data = buf.getvalue()
    assert len(data) >= 2048
    return data


_TMP_BASE = "/dev/shm" if os.path.isdir("/dev/shm") else None


def _run_asset(world, *, fix, url="https://img.example/a.jpg", href="/jobs/J1/assets/a.jpg",
               site="s1", known=()):
    tmp = Path(tempfile.mkdtemp(prefix="imgpull-test-", dir=_TMP_BASE))
    hub, raw = _Minio(_jpeg()), _Minio()
    try:
        res = m._process_one_asset(
            asset={"url": url, "href": href, "mime": "image/jpeg"},
            site=site, crawl_id=1, parent_url="https://page.example/", known_urls=set(known),
            paprika_hub="http://hub.invalid", tmp_dir=tmp, dir_base=1000,
            raw_minio=raw, raw_bucket="raw", db_cfg={}, db_pool=_Pool(world),
            hub_minio=[hub], direct_minio=[hub], direct_labels=["minio:test"],
            hub_bucket="paprika", gc_after_ingest=True, job_id="J1", make_thumb=False,
            file_no_fix=fix)
        left = [p.name for p in tmp.iterdir()]
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return res, hub, raw, left


# ── 採番 ──────────────────────────────────────────────────────────────────
def test_old_allocator_hands_out_the_same_number_when_two_connections_interleave():
    w = _World(start=100)
    a, b = _Conn(w), _Conn(w)
    got_b = []
    w.interleave = lambda: got_b.append(m._next_file_no(b, "s1"))   # A の UPDATE と SELECT の間に B
    got_a = m._next_file_no(a, "s1")
    assert got_a == got_b[0] == 101, (got_a, got_b)                 # 2 本とも同じ番号、 100 は欠番
    assert w.next_no["s1"] == 102


def test_atomic_allocator_never_hands_out_the_same_number():
    w = _World(start=100)
    a, b = _Conn(w), _Conn(w)
    got_b = []
    w.interleave = lambda: got_b.append(m._next_file_no(b, "s1", atomic=True))
    got_a = m._next_file_no(a, "s1", atomic=True)
    assert (got_a, got_b[0]) == (100, 101), (got_a, got_b)
    assert w.next_no["s1"] == 102
    # 番号の意味は従来と同じ: 進める前の next_no
    w2 = _World(start=100)
    assert m._next_file_no(_Conn(w2), "s1") == m._next_file_no(_Conn(_World(start=100)), "s1", atomic=True) == 100


def test_atomic_allocator_under_threads_is_gapless_and_unique():
    w = _World(start=1)
    out, lock = [], threading.Lock()

    def work():
        c = _Conn(w)
        mine = [m._next_file_no(c, "s1", atomic=True) for _ in range(300)]
        with lock:
            out.extend(mine)
    ts = [threading.Thread(target=work) for _ in range(8)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert sorted(out) == list(range(1, 2401))


def test_allocator_returns_none_for_an_unknown_site_in_both_modes():
    for atomic in (False, True):
        assert m._next_file_no(_Conn(_World()), "nope", atomic=atomic) is None


def test_default_mode_issues_the_old_statements_only():
    w = _World()
    m._next_file_no(_Conn(w), "s1")
    assert not any("LAST_INSERT_ID" in s for s in w.sql), w.sql
    assert len(w.sql) == 2


# ── INSERT の 1062 を 2 種類に分ける ───────────────────────────────────────
def test_insert_tells_a_number_collision_from_a_url_duplicate():
    w = _World()
    c = _Conn(w)
    assert m._insert_crawl_image(c, "u1", 1, "s1", 100, None) == 1
    assert m._insert_crawl_image(c, "u1", 1, "s1", 101, None) is None          # URL の重複 → None (従来どおり)
    try:
        m._insert_crawl_image(c, "u2", 1, "s1", 100, None)                    # 番号の衝突
    except m._FileNoCollision:
        pass
    else:
        raise AssertionError("a (site, file_no) collision must not look like a duplicate")
    assert "u2" not in w.urls


def test_insert_still_raises_other_errors():
    class _Boom(_Cur):
        def execute(self, sql, params=()):
            raise _DbErr(1146, "Table doesn't exist")
    c = _Conn(_World())
    c.cursor = lambda: _Boom(c)
    try:
        m._insert_crawl_image(c, "u", 1, "s1", 1, None)
    except _DbErr as e:
        assert e.errno == 1146
    else:
        raise AssertionError("must raise")


# ── 1 枚ぶんの処理 ─────────────────────────────────────────────────────────
def test_today_a_collision_throws_the_image_away_as_a_duplicate():
    """file_no_fix=0 = 従来の挙動をそのまま残す (数だけ数える)。"""
    w = _World(start=100)
    w.file_nos.add(("s1", 100))                    # 別のスレッドが同じ番号を先に使った
    res, hub, raw, left = _run_asset(w, fix=False)
    assert (res["inserted"], res["dup"], res["dl_failed"]) == (0, 1, 0), res
    assert res["gc_key"] == "jobs/J1/assets/a.jpg"  # hub 側の実体を回収する = 取りこぼし
    assert res["file_no_collision"] == 1
    assert raw.puts == [] and "https://img.example/a.jpg" not in w.urls
    assert left == [] and w.acquired == w.released


def test_with_the_fix_a_collision_is_retried_and_the_image_goes_in():
    w = _World(start=100)
    w.file_nos.add(("s1", 100))
    res, hub, raw, left = _run_asset(w, fix=True)
    assert (res["inserted"], res["dup"], res["dl_failed"]) == (1, 0, 0), res
    assert res["file_no_collision"] == 1
    iid = w.urls["https://img.example/a.jpg"]
    assert ("s1", 101) in w.file_nos and iid in w.marked
    assert len(raw.puts) == 1 and raw.puts[0].endswith(f"/{iid}.jpg")
    assert res["gc_key"] == "jobs/J1/assets/a.jpg"  # 入った後なので回収してよい
    assert len(hub.gets) == 1                       # 取り直しのために .47 を読み直さない
    assert left == [] and w.acquired == w.released


def test_with_the_fix_a_persistent_collision_is_a_transient_failure_not_a_duplicate():
    w = _World(start=100)
    w.always_collide = True
    res, hub, raw, left = _run_asset(w, fix=True)
    assert (res["inserted"], res["dup"], res["dl_failed"]) == (0, 0, 1), res
    assert res["err"] == "proc_exc:_FileNoCollision"
    assert res["gc_key"] is None                    # 実体を消さない → 次の tick でもう一度
    assert res["file_no_collision"] == m.FILE_NO_RETRIES + 1
    assert raw.puts == [] and left == [] and w.acquired == w.released


def test_a_real_url_duplicate_is_handled_as_before_in_both_modes():
    for fix in (False, True):
        w = _World()
        w.urls["https://img.example/a.jpg"] = 999   # 事前判定の後に別の誰かが入れた
        res, hub, raw, left = _run_asset(w, fix=fix)
        assert (res["inserted"], res["dup"], res["dl_failed"]) == (0, 1, 0), res
        assert res["gc_key"] == "jobs/J1/assets/a.jpg" and "file_no_collision" not in res
        assert raw.puts == [] and left == [] and w.acquired == w.released


def test_no_collision_gives_the_same_result_in_both_modes():
    got = []
    for fix in (False, True):
        w = _World(start=100)
        res, hub, raw, left = _run_asset(w, fix=fix)
        assert res["inserted"] == 1 and "file_no_collision" not in res and left == []
        assert any("LAST_INSERT_ID" in s for s in w.sql) == fix
        got.append((sorted(w.file_nos), w.next_no["s1"], raw.puts, res["gc_key"]))
    assert got[0] == got[1], got


def test_unknown_site_is_a_no_op_in_both_modes():
    for fix in (False, True):
        res, hub, raw, left = _run_asset(_World(), fix=fix, site="nope")
        assert (res["inserted"], res["dup"], res["dl_failed"], res["gc_key"]) == (0, 0, 0, None)
        assert left == []


# ── tick 内の同じ URL ─────────────────────────────────────────────────────
def _task(url, job, n=0):
    return {"asset": {"url": url, "href": f"/jobs/{job}/assets/{n}.jpg"},
            "job_id": job, "gc_after_ingest": True}


def test_dedup_off_changes_nothing():
    d = m._TickDedup(False)
    ts = [_task("https://a.example/x.jpg", "J1"), _task("https://a.example/x.jpg", "J2")]
    assert all(d.plan(t, set()) for t in ts)
    assert d.settle(ts[0], {"inserted": 1}) == ([], None) and d.parked == 0 and d.left() == 0


def test_dedup_parks_repeats_and_settles_them_as_duplicates_when_the_first_goes_in():
    d = m._TickDedup(True)
    u = "https://a.example/x.jpg"
    a1, a2, a3 = _task(u, "J1"), _task(u, "J1", 1), _task(u, "J2")
    b, k, dt, e = (_task("https://a.example/y.jpg", "J1", 2), _task("https://a.example/k.jpg", "J2", 1),
                   _task("data:image/png;base64,AAAA", "J2", 2), _task("", "J2", 3))
    known = {m.normalize_image_url("https://a.example/k.jpg")}
    assert [d.plan(t, known) for t in (a1, a2, a3, b, k, dt, e)] == [True, False, False, True, True, True, True]
    assert d.parked == 2 and d.left() == 2
    assert d.settle(k, {"dup": 1}) == ([], None)            # 既知は先頭ではない
    dups, nxt = d.settle(a1, {"inserted": 1})
    assert dups == [a2, a3] and nxt is None and d.as_dup == 2 and d.left() == 0
    assert d.settle(b, {"inserted": 1}) == ([], None)


def test_dedup_runs_the_next_one_when_the_first_does_not_go_in():
    u = "https://a.example/x.jpg"
    for first in ({"dl_failed": 1, "inserted": 0, "dup": 0}, None, {"inserted": 0, "dup": 0, "dl_failed": 0}):
        d = m._TickDedup(True)
        a1, a2, a3 = _task(u, "J1"), _task(u, "J2"), _task(u, "J3")
        assert [d.plan(t, set()) for t in (a1, a2, a3)] == [True, False, False]
        assert d.settle(a1, first) == ([], a2) and d.promoted == 1 and d.left() == 1
        assert d.settle(a2, {"dup": 1}) == ([a3], None) and d.left() == 0
    d = m._TickDedup(True)
    a1, a2, a3 = _task(u, "J1"), _task(u, "J2"), _task(u, "J3")
    [d.plan(t, set()) for t in (a1, a2, a3)]
    assert d.settle(a1, None) == ([], a2) and d.settle(a2, None) == ([], a3)
    assert d.settle(a3, None) == ([], None) and d.promoted == 2 and d.as_dup == 0 and d.left() == 0


def test_dedup_does_not_trust_a_duplicate_that_was_really_a_number_collision():
    """tick_dedup=1 を file_no_fix=0 のまま入れても、 取りこぼしを後続に広げない。"""
    u = "https://a.example/x.jpg"
    d = m._TickDedup(True)
    a1, a2 = _task(u, "J1"), _task(u, "J2")
    [d.plan(t, set()) for t in (a1, a2)]
    # 従来の挙動: 採番の衝突は dup=1 で返る。 URL は DB に入っていない。
    assert d.settle(a1, {"inserted": 0, "dup": 1, "file_no_collision": 1}) == ([], a2)
    assert d.as_dup == 0 and d.promoted == 1
    # 修正ありで取り直して入った場合は、 ふつうの成功
    d = m._TickDedup(True)
    a1, a2 = _task(u, "J1"), _task(u, "J2")
    [d.plan(t, set()) for t in (a1, a2)]
    assert d.settle(a1, {"inserted": 1, "dup": 0, "file_no_collision": 2}) == ([a2], None)


def test_dedup_matches_on_the_normalised_url():
    pairs = [("https://a.example/x.jpg", "https://a.example/x.jpg#frag"),
             ("https://a.example/x.jpg", "HTTPS://A.EXAMPLE/x.jpg"),
             ("https://a.example/x.jpg", "https://a.example/x.jpg?")]
    same = [(p, q) for p, q in pairs if m.normalize_image_url(p) == m.normalize_image_url(q)]
    assert same, "no test pair normalises to the same URL; adjust the pairs"
    for p, q in same:
        d = m._TickDedup(True)
        assert d.plan(_task(p, "J1"), set()) is True and d.plan(_task(q, "J2"), set()) is False


def _simulate(tasks, known, fate, dedup, deadline_after=None):
    """DL ループの会計を、 順に 1 件ずつ走らせる形でなぞる。

    fate[id(task)] = "ok" / "fail" (一時的) / "bad" (読めない = 実体を回収)。
    1 件を走らせた結果は本物の _process_one_asset と同じ形にする。
    """
    db = set(known)
    d = m._TickDedup(dedup)
    acct = {"inserted": [], "dup": 0, "dl_failed": 0, "gc": [], "consumed": {}, "jdup": {},
            "failed": set(), "fetches": 0, "ran": 0, "as_dup_keys": [], "db": db}
    queue = collections.deque()
    for t in tasks:
        kn = known                                   # ジョブごとの known_urls (DB は同じ)
        if d.plan(t, kn):
            queue.append(t)
    ready = collections.deque()
    while queue or ready:
        if deadline_after is not None and acct["ran"] >= deadline_after:
            break
        t = ready.popleft() if ready else queue.popleft()
        acct["ran"] += 1
        key = m.normalize_image_url(t["asset"]["url"])
        gc = m._normalize_hub_key(t["asset"]["href"])
        res = {"inserted": 0, "dup": 0, "dl_failed": 0, "gc_key": None, "job_id": t["job_id"]}
        if key in known:
            res["dup"], res["gc_key"] = 1, gc        # 事前判定で既知: 取得しない
        else:
            acct["fetches"] += 1
            f = fate[id(t)]
            if f == "fail":
                res["dl_failed"] = 1
            elif f == "bad":
                res["dl_failed"], res["gc_key"] = 1, gc
            elif key in db:
                res["dup"], res["gc_key"] = 1, gc    # INSERT が url の 1062
            else:
                db.add(key)
                res["inserted"], res["gc_key"] = 1, gc
                acct["inserted"].append(key)
        # ── ここから下は process() の DL ループと同じ会計 ──
        acct["dup"] += res["dup"]
        acct["dl_failed"] += res["dl_failed"]
        if res.get("gc_key"):
            acct["gc"].append(res["gc_key"])
        jid = res["job_id"]
        if res["inserted"] or res["dup"] or res["gc_key"]:
            acct["consumed"][jid] = acct["consumed"].get(jid, 0) + 1
        if res["dl_failed"] and not res["gc_key"]:
            acct["failed"].add(jid)
        if res["dup"]:
            acct["jdup"][jid] = acct["jdup"].get(jid, 0) + 1
        dups, nxt = d.settle(t, res)
        for w in dups:
            acct["dup"] += 1
            acct["as_dup_keys"].append(m.normalize_image_url(w["asset"]["url"]))
            m._tick_dedup_as_dup(w, acct["gc"], acct["consumed"], acct["jdup"])
        if nxt is not None:
            ready.append(nxt)
    acct["left"] = len(queue) + len(ready) + d.left()
    acct["dedup"] = d
    return acct


def _random_tick(rnd, only_first_may_fail):
    urls = [f"https://s{rnd.randrange(4)}.example/i{rnd.randrange(30)}.jpg" for _ in range(40)]
    known = {m.normalize_image_url(u) for u in rnd.sample(urls, 8)}
    tasks = [_task(rnd.choice(urls), f"J{rnd.randrange(12)}", i) for i in range(rnd.randrange(60, 160))]
    fate, ok_seen = {}, set()
    for t in tasks:
        key = m.normalize_image_url(t["asset"]["url"])
        f = rnd.choices(["ok", "fail", "bad"], [6, 2, 2])[0]
        if only_first_may_fail and key in ok_seen:
            f = "ok"                 # 先に入った URL の後続は、 取得そのものは成功する
        if f == "ok":
            ok_seen.add(key)
        fate[id(t)] = f
    return tasks, known, fate


def test_dedup_gives_the_same_books_as_running_everything_and_fetches_less():
    """後続の取得が成功する限り、 帳簿は 1 件残らず同じで、 取得の回数だけが減る。"""
    rnd = random.Random(20261204)
    saved = 0
    for _ in range(400):
        tasks, known, fate = _random_tick(rnd, only_first_may_fail=True)
        off, on = _simulate(tasks, known, fate, False), _simulate(tasks, known, fate, True)
        assert sorted(off["inserted"]) == sorted(on["inserted"])
        for k in ("dup", "dl_failed", "consumed", "jdup", "failed"):
            assert off[k] == on[k], (k, off[k], on[k])
        assert sorted(off["gc"]) == sorted(on["gc"])
        assert on["left"] == 0 == off["left"]
        assert off["fetches"] - on["fetches"] == on["dedup"].as_dup
        saved += off["fetches"] - on["fetches"]
    assert saved > 0


def test_dedup_with_arbitrary_failures_never_does_worse():
    """違いが出るのは 1 か所だけ: 先頭が入った後の後続は、 自分の取得が失敗するはず
    だった場合でも重複として片付く (URL は DB に在るので、 それが正しい)。"""
    rnd = random.Random(99)
    differed = 0
    for _ in range(400):
        tasks, known, fate = _random_tick(rnd, only_first_may_fail=False)
        off, on = _simulate(tasks, known, fate, False), _simulate(tasks, known, fate, True)
        assert sorted(off["inserted"]) == sorted(on["inserted"])      # 入る画像は同じ
        assert on["dl_failed"] <= off["dl_failed"] and on["failed"] <= off["failed"]
        assert on["fetches"] <= off["fetches"] and on["left"] == 0
        for jid, n in off["consumed"].items():
            assert on["consumed"].get(jid, 0) >= n
        assert set(on["as_dup_keys"]) <= on["db"]                     # 重複扱いは DB に在る URL だけ
        differed += on["dl_failed"] != off["dl_failed"]
    assert differed > 0


def test_dedup_under_a_deadline_never_counts_what_did_not_run():
    rnd = random.Random(7)
    for _ in range(300):
        tasks, known, fate = _random_tick(rnd, only_first_may_fail=False)
        cut = rnd.randrange(1, len(tasks))
        on = _simulate(tasks, known, fate, True, deadline_after=cut)
        d = on["dedup"]
        # どの 1 件も、 走った / 重複として片付いた / 残った のどれか 1 つ
        assert on["ran"] + d.as_dup + on["left"] == len(tasks)
        expected = collections.Counter(t["job_id"] for t in tasks)
        for jid, n in on["consumed"].items():
            assert n <= expected[jid]
        assert set(on["as_dup_keys"]) <= on["db"]                     # 入っていない URL を重複にしない
        assert sum(on["consumed"].values()) <= on["ran"] + d.as_dup


# ── 設定の切り替え ─────────────────────────────────────────────────────────
def test_knobs_are_dynamic_default_off_and_clamped():
    assert m.DYN_KEYS["file_no_fix"] == ("file_no_fix", 0, 1)
    assert m.DYN_KEYS["tick_dedup"] == ("tick_dedup", 0, 1)

    class _R:
        def __init__(self, ik):
            self.b = json.dumps({"executor_config": {"init_kwargs": ik}}).encode()

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return self.b
    real = m.urllib.request.urlopen
    try:
        state = {"control_url": "http://x", "workload_slug": "s", "dyn_last_check": -1e9,
                 "file_no_fix": 0, "tick_dedup": 0}
        m.urllib.request.urlopen = lambda url, timeout=10: _R({"file_no_fix": 1, "tick_dedup": 7})
        changed = m._refresh_dynamic_tuning(state)
        assert state["file_no_fix"] == 1 and state["tick_dedup"] == 1, state
        assert changed == {"file_no_fix": [0, 1], "tick_dedup": [0, 1]}
        state["dyn_last_check"] = -1e9
        m.urllib.request.urlopen = lambda url, timeout=10: _R({"file_no_fix": 0, "tick_dedup": 0})
        m._refresh_dynamic_tuning(state)
        assert state["file_no_fix"] == 0 and state["tick_dedup"] == 0
    finally:
        m.urllib.request.urlopen = real


# ── 本物につなぐ確認 (読み取りのみ) ────────────────────────────────────────
def _real_env():
    import urllib.request
    wl = json.loads(urllib.request.urlopen(
        "http://127.0.0.1:8001/api/v1/workloads/paprika-image-pull", timeout=10).read())
    ik = wl["executor_config"]["init_kwargs"]
    env = m._load_env_file(ik.get("db_env_file"))
    import mariadb

    def conn():
        d = mariadb.connect(host=env.get("DB_HOST"), port=int(env.get("DB_PORT") or 3306),
                            user=env.get("DB_USER"), password=env.get("DB_PASS"),
                            database=env.get("DB_NAME"))
        d.autocommit = True
        return d
    return ik, conn


def real_db():
    """LAST_INSERT_ID(expr) が接続ごとの値であることと、 コードが当てにしている名前。SELECT のみ。"""
    _ik, conn = _real_env()
    a, b = conn(), conn()
    ca, cb = a.cursor(), b.cursor()
    ca.execute("SELECT LAST_INSERT_ID(424242)")
    ca.fetchone()
    cb.execute("SELECT LAST_INSERT_ID(7)")
    cb.fetchone()
    ca.execute("SELECT LAST_INSERT_ID()")
    va = ca.fetchone()[0]
    cb.execute("SELECT LAST_INSERT_ID()")
    vb = cb.fetchone()[0]
    assert (int(va), int(vb)) == (424242, 7), (va, vb)
    print("  real db: LAST_INSERT_ID(expr) is per connection (424242 / 7), read back as", type(va).__name__)
    ca.execute("SELECT INDEX_NAME, GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) FROM information_schema.STATISTICS "
               "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='crawl_image' AND NON_UNIQUE=0 GROUP BY INDEX_NAME")
    uniq = dict(ca.fetchall())
    assert uniq.get(m.FILE_NO_UNIQUE_KEY) == "site,file_no", uniq
    print("  real db: unique keys on crawl_image:", uniq)
    ca.execute("SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS "
               "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='crawl_config' AND COLUMN_NAME IN ('site','next_no')")
    cols = dict(ca.fetchall())
    assert set(cols) == {"site", "next_no"}, cols
    print("  real db: crawl_config columns:", cols)
    ca.execute("SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=DATABASE() "
               "AND EVENT_OBJECT_TABLE IN ('crawl_config','crawl_image')")
    print("  real db: triggers on crawl_config / crawl_image:", ca.fetchone()[0])
    a.close()
    b.close()


def real_jobs():
    """まだ処理されていない連続ジョブで、 tick_dedup が何件を待たせるか。 読み取りのみ。"""
    import datetime as dt
    import urllib.parse
    from concurrent.futures import ThreadPoolExecutor
    ik, conn = _real_env()
    db = conn()
    hub = ik["paprika_hub"].rstrip("/")
    cur = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=4)).strftime("%Y-%m-%dT%H:%M:%S.%f")
    jobs = []
    for _ in range(2):
        r = m._http_get_json("%s/jobs/completes?completed_after=%s&limit=400&status=%s" % (
            hub, urllib.parse.quote(cur), urllib.parse.quote("completed,review", safe="")), timeout=15.0)
        page = r.get("jobs") or []
        jobs += page
        if not page:
            break
        cur = m._parse_dt(r.get("next_cursor") or page[-1]["completed_at"]).strftime("%Y-%m-%dT%H:%M:%S.%f")

    def getres(j):
        try:
            return j, m._http_get_json("%s/jobs/%s/result" % (hub, j["job_id"]), timeout=5.0)
        except Exception:
            return j, None
    with ThreadPoolExecutor(8) as ex:
        res = list(ex.map(getres, jobs))
    sites = m._build_site_cache(db)
    off, on = m._TickDedup(False), m._TickDedup(True)
    n_known = n_off = n_on = 0
    for j, r in res:
        if not r or not m._site_for_domain(m._normalize_domain(j.get("url") or ""), sites):
            continue
        images = [x for x in (r.get("assets") or []) if m._is_image_asset(x)]
        urls = [m.normalize_image_url((x.get("url") or "").strip()) for x in images
                if (x.get("url") or "").strip() and not (x.get("url") or "").strip().startswith("data:")]
        if not urls:
            continue
        known = m._find_existing_images_batch(db, urls) | m._find_dead_urls_batch(db, urls)
        for x in images:
            t = {"asset": x, "job_id": j["job_id"], "gc_after_ingest": True}
            u = (x.get("url") or "").strip()
            is_known = bool(u) and not u.startswith("data:") and m.normalize_image_url(u) in known
            n_known += is_known
            a, b = off.plan(t, known), on.plan(t, known)
            assert a is True
            if not is_known:
                n_off += a
                n_on += b
    assert n_off - n_on == on.parked
    print("  real jobs: %d jobs, known by precheck %d, fetches today %d -> with tick_dedup %d (%d parked = %.0f%% fewer)" % (
        len(jobs), n_known, n_off, n_on, on.parked, 100.0 * on.parked / max(1, n_off)))
    db.close()


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    for n, f in tests:
        f()
        print("ok  ", n)
    print(f"{len(tests)} tests passed")
    if "--real-db" in sys.argv:
        real_db()
    if "--real-jobs" in sys.argv:
        real_jobs()
