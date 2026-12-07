"""取得と JPEG 化を子プロセスに出す (dl_procs) のテスト。

    python test_dl_procs.py        # 本物の子プロセスを起動する。 MinIO / DB にはつながない

image_main.py・test_fileno_dedup.py と同じディレクトリに置いて、 プラグインの venv で走らせる
(Linux。 子とのやりとりに select を使う)。 一時ファイルは /dev/shm が在ればそこに作る。
取得元は本物の MinIO の代わりにディレクトリを使う (init の source_dir)。
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path

import image_main as m
import test_fileno_dedup as h

_TMP_BASE = "/dev/shm" if os.path.isdir("/dev/shm") else None
BUCKET = "paprika"


def _png() -> bytes:
    from PIL import Image
    import random
    rnd = random.Random(3)
    img = Image.frombytes("RGB", (120, 90), bytes(rnd.randrange(256) for _ in range(120 * 90 * 3)))
    buf = BytesIO()
    img.save(buf, format="PNG")
    data = buf.getvalue()
    assert len(data) >= 2048
    return data


class _Env:
    def __init__(self):
        self.root = Path(tempfile.mkdtemp(prefix="imgpull-dlp-", dir=_TMP_BASE))
        self.src = self.root / "src"
        self.tmp = self.root / "tmp"
        self.tmp.mkdir()
        self.files = {
            "jobs/J1/assets/a.jpg": h._jpeg(),               # そのまま通る JPEG
            "jobs/J1/assets/b.png": _png(),                  # 再エンコードになる
            "jobs/J1/assets/tiny.jpg": b"x" * 100,           # 小さすぎる
            "jobs/J1/assets/junk.bin": b"not an image " * 400,   # 画像として読めない
        }
        for k, v in self.files.items():
            p = self.src / BUCKET / k
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(v)
        self.pools = []

    def init(self, **kw):
        d = {"source_dir": str(self.src), "tmp_dir": str(self.tmp), "jpeg_passthrough": True}
        d.update(kw)
        return d

    def pool(self, n=2, **kw):
        init = kw.pop("init", None) or self.init()
        p = m._DlProcPool(n, init, **kw)
        self.pools.append(p)
        return p

    def local(self, key):
        """親が自分で取りに行ったときの結果 (比べる相手)。"""
        return m._download_from_minio([m._DirSource(str(self.src))], BUCKET, key, self.tmp)

    def close(self):
        for p in self.pools:
            p.close()
        shutil.rmtree(self.root, ignore_errors=True)


def _case(fn):
    def run():
        saved = (m.DL_PROC_SPAWN_BACKOFF_S,)
        e = _Env()
        m._jpeg_stats_drain()
        try:
            fn(e)
        finally:
            e.close()
            (m.DL_PROC_SPAWN_BACKOFF_S,) = saved
    run.__name__ = fn.__name__
    return run


KEYS = ["jobs/J1/assets/a.jpg", "jobs/J1/assets/b.png", "jobs/J1/assets/tiny.jpg",
        "jobs/J1/assets/junk.bin", "jobs/J1/assets/missing.jpg"]


# ── 子が返す結果は、 親が自分で取ったときと同じ ──────────────────────────────
@_case
def test_the_child_returns_exactly_what_the_parent_would_get(e):
    pool = e.pool(1)
    for key in KEYS:
        want = e.local(key)
        got = pool.fetch(BUCKET, key)
        assert (got[0], got[1], got[3]) == (want[0], want[1], want[3]), (key, got, want)
        assert (got[2] is None) == (want[2] is None), (key, got, want)
        if want[2] is not None:
            assert isinstance(got[2], Path) and got[2].parent == e.tmp and got[2] != want[2]
            assert got[2].read_bytes() == want[2].read_bytes(), key      # 中身も 1 バイト単位で同じ
    assert [e.local(k)[1] for k in KEYS] == [None, None, "tiny_image", "save_error:UnidentifiedImageError",
                                              "minio:FileNotFoundError"]


@_case
def test_the_jpeg_counters_of_the_child_reach_the_parent(e):
    pool = e.pool(1)
    pool.fetch(BUCKET, KEYS[0]); pool.fetch(BUCKET, KEYS[0]); pool.fetch(BUCKET, KEYS[1])
    pool.fetch(BUCKET, KEYS[2])
    assert m._jpeg_stats_drain() == {"passthrough": 2, "reencoded": 1}
    assert m._jpeg_stats_drain() == {}


@_case
def test_the_passthrough_setting_is_applied_in_the_child(e):
    pool = e.pool(1, init=e.init(jpeg_passthrough=False))
    ok, err, path, idx = pool.fetch(BUCKET, KEYS[0])
    assert ok and m._jpeg_stats_drain() == {"reencoded": 1}       # 素直な JPEG でも再エンコードに回る


# ── 並行に使う ─────────────────────────────────────────────────────────────
@_case
def test_many_threads_share_a_few_children_and_every_fetch_gets_its_own_file(e):
    pool = e.pool(3)
    keys = [KEYS[i % 2] for i in range(300)]
    with ThreadPoolExecutor(32) as ex:
        res = list(ex.map(lambda k: pool.fetch(BUCKET, k), keys))
    assert all(r[0] for r in res)
    paths = [r[2] for r in res]
    assert len(set(paths)) == 300 and all(p.exists() for p in paths)
    s = pool.drain_stats()
    assert s["calls"] == 300 and s["spawned"] == 3 and s["alive"] == 3 and s["n"] == 3, s
    assert "fallback" not in s and s["ms_avg"] >= 0 and s["wait_ms_avg"] >= 0, s
    assert m._jpeg_stats_drain() == {"passthrough": 150, "reencoded": 150}
    assert pool.drain_stats()["calls"] == 0                      # 報告したらリセット


@_case
def test_children_start_only_when_used(e):
    pool = e.pool(4)
    assert pool.drain_stats() == {"n": 4, "alive": 0, "calls": 0}
    pool.fetch(BUCKET, KEYS[0])
    s = pool.drain_stats()
    assert s["spawned"] == 1 and s["alive"] == 1, s


# ── 子の不調 ───────────────────────────────────────────────────────────────
def _the_child(pool):
    with pool._lock:
        (p,) = list(pool._procs)
    return p


@_case
def test_a_child_that_died_between_requests_is_replaced_without_an_error(e):
    pool = e.pool(1)
    pool.fetch(BUCKET, KEYS[0])
    p = _the_child(pool)
    os.kill(p.pid, signal.SIGKILL); p.wait(5)
    ok, err, path, idx = pool.fetch(BUCKET, KEYS[0])              # 次の依頼は新しい子が受ける
    assert ok and path.exists()
    s = pool.drain_stats()
    assert s["spawned"] == 2 and s["restarts"] == 1 and "fallback" not in s, s


@_case
def test_a_reply_that_does_not_come_in_time_is_an_error_and_the_child_is_replaced(e):
    pool = e.pool(1, timeout_s=10.0)
    pool.fetch(BUCKET, KEYS[0])
    old = _the_child(pool)
    os.kill(old.pid, signal.SIGSTOP)                              # 子が固まった
    pool.timeout_s = 0.3
    t0 = time.time()
    try:
        pool.fetch(BUCKET, KEYS[0])
        raise AssertionError("時間切れにならなかった")
    except m._DlProcError:
        pass
    assert time.time() - t0 < 5
    assert old.poll() is not None                                # 固まった子は片付けた
    pool.timeout_s = 10.0
    assert pool.fetch(BUCKET, KEYS[0])[0] is True                 # 作り直した子で続く
    s = pool.drain_stats()
    assert s["fallback"] == 1 and s["restarts"] == 1 and s["spawned"] == 2, s


@_case
def test_a_child_that_cannot_start_is_not_retried_for_every_image(e):
    m.DL_PROC_SPAWN_BACKOFF_S = 60.0
    pool = e.pool(2, init=e.init(tmp_dir=None))                   # 起動の準備で失敗させる
    for _ in range(5):
        try:
            pool.fetch(BUCKET, KEYS[0])
            raise AssertionError("失敗にならなかった")
        except m._DlProcError:
            pass
    s = pool.drain_stats()
    assert s["spawned"] == 1 and s["fallback"] == 5 and s["spawn_backoff"] is True, s   # 起動を試したのは 1 回だけ
    pool._spawn_retry_at = 0.0                                    # 待ち時間が過ぎた
    pool.init = e.init()                                          # 設定が直った
    assert pool.fetch(BUCKET, KEYS[0])[0] is True


@_case
def test_a_child_is_recycled_after_its_quota(e):
    pool = e.pool(1, max_calls=3)
    pids = set()
    for _ in range(7):
        assert pool.fetch(BUCKET, KEYS[0])[0]
        pids.add(_the_child(pool).pid)
    s = pool.drain_stats()
    assert len(pids) == 3 and s["spawned"] == 3 and s["recycled"] == 2 and "fallback" not in s, (pids, s)


@_case
def test_close_stops_every_child_and_later_fetches_fail_fast(e):
    pool = e.pool(2)
    with ThreadPoolExecutor(2) as ex:
        list(ex.map(lambda k: pool.fetch(BUCKET, k), [KEYS[0], KEYS[1]]))
    with pool._lock:
        procs = list(pool._procs)
    assert len(procs) == 2
    pool.close()
    assert all(p.poll() is not None for p in procs)
    try:
        pool.fetch(BUCKET, KEYS[0])
        raise AssertionError("閉じたあとに取れた")
    except m._DlProcError:
        pass
    assert pool.drain_stats()["alive"] == 0


@_case
def test_the_child_exits_when_the_parent_side_goes_away(e):
    pool = e.pool(1)
    pool.fetch(BUCKET, KEYS[0])
    p = _the_child(pool)
    p.stdin.close()                                               # 親が居なくなったのと同じ
    assert p.wait(5) is not None


# ── _process_one_asset から使う ────────────────────────────────────────────
def _asset(e, world, pool, key="jobs/J1/assets/a.jpg", url="https://img.example/a.jpg"):
    raw = h._Minio()
    res = m._process_one_asset(
        asset={"url": url, "href": "/" + key, "mime": "image/jpeg"},
        site="s1", crawl_id=1, parent_url="https://page.example/", known_urls=set(),
        paprika_hub="http://hub.invalid", tmp_dir=e.tmp, dir_base=1000,
        raw_minio=raw, raw_bucket="raw", db_cfg={}, db_pool=h._Pool(world),
        hub_minio=[m._DirSource(str(e.src))], direct_minio=[m._DirSource(str(e.src))],
        direct_labels=["minio:test"], hub_bucket=BUCKET, gc_after_ingest=True, job_id="J1",
        make_thumb=False, file_no_fix=True, dl_procs=pool)
    return res, raw


def _strip(res):
    r = {k: v for k, v in res.items() if k not in ("stages", "dl_ms_by_path", "new_entry")}
    r["entry_id"] = (res.get("new_entry") or {}).get("image_id")
    return r


@_case
def test_an_asset_fetched_through_a_child_ends_the_same_as_one_fetched_by_the_parent(e):
    w1, w2 = h._World(), h._World()
    a, raw_a = _asset(e, w1, None)
    b, raw_b = _asset(e, w2, e.pool(1))
    assert _strip(a) == _strip(b), (a, b)
    assert a["inserted"] == 1 and b["via"] == "minio:test" and "dl_proc_fallback" not in b
    assert raw_a.puts == raw_b.puts == ["1000/1.jpg"] and w1.marked == w2.marked == {1}
    assert list(e.tmp.iterdir()) == []                            # 一時ファイルは残らない


@_case
def test_a_failure_reported_by_the_child_is_treated_like_the_parents_own_failure(e):
    # 画像として読めない → hub を 1 回引き直して (親の経路)、 それでも駄目なら回収する (従来どおり)
    saved = m._download_image
    m._download_image = lambda *a, **k: (False, "save_error:UnidentifiedImageError", None)
    try:
        a, _ = _asset(e, h._World(), None, key="jobs/J1/assets/junk.bin")
        b, _ = _asset(e, h._World(), e.pool(1), key="jobs/J1/assets/junk.bin")
    finally:
        m._download_image = saved
    assert _strip(a) == _strip(b), (a, b)
    assert b["dl_failed"] == 1 and b["gc_key"] == "jobs/J1/assets/junk.bin" and b["direct_miss"] == 1


@_case
def test_when_the_child_side_breaks_the_parent_fetches_the_asset_itself(e):
    pool = e.pool(1)
    pool.close()                                                  # 子が使えない状態
    w = h._World()
    res, raw = _asset(e, w, pool)
    assert res["inserted"] == 1 and res["dl_proc_fallback"] == 1 and res["via"] == "minio:test", res
    assert raw.puts == ["1000/1.jpg"] and w.marked == {1}
    assert pool.drain_stats()["fallback"] == 1


@_case
def test_without_a_pool_nothing_changes(e):
    res, raw = _asset(e, h._World(), None)
    assert res["inserted"] == 1 and "dl_proc_fallback" not in res
    assert raw.puts == ["1000/1.jpg"]


# ── tick の頭の準備と設定 ──────────────────────────────────────────────────
@_case
def test_the_tick_hook_follows_the_setting(e):
    st = {"dl_procs": 0, "direct_read": True, "dl_proc_pool": None, "tmp_dir": e.tmp,
          "_init_kwargs": {"x": 1}}
    assert m._dl_procs_tick(st) is None and st["dl_proc_pool"] is None
    st["dl_procs"] = 2
    p2 = m._dl_procs_tick(st)
    e.pools.append(p2)
    assert p2 is st["dl_proc_pool"] and p2.n == 2 and p2.init["kwargs"] == {"x": 1}
    assert p2.init["tmp_dir"] == str(e.tmp) and p2.init["jpeg_passthrough"] == bool(m._JPEG_PASSTHROUGH)
    assert m._dl_procs_tick(st) is p2                            # 同じ設定なら作り直さない
    st["dl_procs"] = 3
    p3 = m._dl_procs_tick(st)
    e.pools.append(p3)
    assert p3 is not p2 and p2.closed and p3.n == 3               # 数が変わったら畳んで作り直す
    st["dl_procs"] = 99
    p8 = m._dl_procs_tick(st)
    e.pools.append(p8)
    assert p8.n == m.DL_PROCS_MAX and p3.closed
    st["direct_read"] = False                                     # 直読みが無効なら使わない
    assert m._dl_procs_tick(st) is None and p8.closed and st["dl_proc_pool"] is None
    st["direct_read"] = True
    st["dl_procs"] = 0
    assert m._dl_procs_tick(st) is None


@_case
def test_teardown_stops_the_children(e):
    pool = e.pool(1)
    pool.fetch(BUCKET, KEYS[0])
    p = _the_child(pool)
    st = {"dl_proc_pool": pool, "tmp_dir": e.root / "nope"}
    m.teardown(st)
    assert st["dl_proc_pool"] is None and pool.closed and p.poll() is not None


def test_the_client_order_is_shared_with_setup():
    hub, raw = object(), object()
    assert m._direct_read_pairs(hub, "h:9000", raw, "r:9000") == [(hub, "h:9000"), (raw, "r:9000")]
    assert m._direct_read_pairs(raw, "r:9000", raw, "r:9000") == [(raw, "r:9000")]   # 未分離: 1 つだけ
    assert m._direct_read_pairs(hub, "h:9000", None, "") == [(hub, "h:9000")]
    src = Path(m.__file__).read_text(encoding="utf-8")
    assert src.count("_direct_read_pairs(") == 3                 # 定義 + setup() + 子


def test_knobs_are_dynamic_default_off_and_clamped():
    assert m.DYN_KEYS["dl_procs"] == ("dl_procs", 0, m.DL_PROCS_MAX)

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
        state = {"control_url": "http://x", "workload_slug": "s", "dyn_last_check": -1e9, "dl_procs": 0}
        m.urllib.request.urlopen = lambda url, timeout=10: _R({"dl_procs": 50})
        assert m._refresh_dynamic_tuning(state) == {"dl_procs": [0, m.DL_PROCS_MAX]}
        state["dyn_last_check"] = -1e9
        m.urllib.request.urlopen = lambda url, timeout=10: _R({"dl_procs": 0})
        m._refresh_dynamic_tuning(state)
        assert state["dl_procs"] == 0
    finally:
        m.urllib.request.urlopen = real


def test_the_tick_loop_is_wired_to_the_pool():
    """process() は通しでは走らせられないので、 要の箇所が在ることだけ確かめる。"""
    src = Path(m.__file__).read_text(encoding="utf-8")
    assert "_dl_pool = _dl_procs_tick(state)" in src
    assert '"dl_procs": _dl_pool,' in src
    assert 'out["dl_procs"] = _dl_pool.drain_stats()' in src
    assert src.count("dl_procs.fetch(hub_bucket, _hub_key)") == 1


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    for n, f in tests:
        f()
        print("ok  ", n)
    print(f"{len(tests)} tests passed")
