"""raw 保存をダウンロードの枠から切り離す (raw_async) のテスト。

    python test_raw_async.py        # 偽の DB / 偽の MinIO だけ (何にもつながない)

image_main.py・test_fileno_dedup.py と同じディレクトリに置いて、 プラグインの venv で走らせる。
一時ファイルは /dev/shm が在ればそこに作る (ディスクには書かない)。
"""
from __future__ import annotations

import json
import os
import shutil
import tempfile
import threading
import time
from pathlib import Path

import image_main as m
import test_fileno_dedup as h

_TMP_BASE = "/dev/shm" if os.path.isdir("/dev/shm") else None


# ── 偽物 ───────────────────────────────────────────────────────────────────
class _Raw:
    """保存先。 本物と同じく、 ファイルが無ければ FileNotFoundError。"""

    def __init__(self, world):
        self.world, self.lock = world, threading.Lock()
        self.puts, self.gate, self.fail, self.delay = [], None, 0, 0.0
        self.inflight = self.inflight_max = 0

    def fput_object(self, bucket, key, path, content_type=None):
        os.stat(path)
        iid = int(key.split("/")[1][:-4])
        assert iid not in self.world.marked, "保存より先に mark されている"
        with self.lock:
            self.inflight += 1
            self.inflight_max = max(self.inflight_max, self.inflight)
        try:
            if self.gate is not None:
                assert self.gate.wait(20), "テストが保存を止めたまま"
            if self.delay:
                time.sleep(self.delay)
            with self.lock:
                if self.fail > 0:
                    self.fail -= 1
                    raise RuntimeError("put boom")
                self.puts.append(key)
        finally:
            with self.lock:
                self.inflight -= 1


class _Pool:
    """h._Pool と同じだが、 acquire を n 回失敗させられる (broken 返却も受ける)。"""

    def __init__(self, world, fail=0):
        self.world, self.fail, self.broken = world, fail, 0

    def acquire(self):
        if self.fail > 0:
            self.fail -= 1
            raise RuntimeError("db boom")
        return h._Conn(self.world)

    def release(self, conn, broken=False):
        self.broken += bool(broken)


class _Env:
    """預け先 1 つぶんの道具立て。"""

    def __init__(self, *, parallel=4, max_queue=100, max_mb=64, pool_fail=0, start=True):
        self.world = h._World()
        self.root = Path(tempfile.mkdtemp(prefix="imgpull-rawq-", dir=_TMP_BASE))
        self.work = self.root / "image_pull_1"
        self.work.mkdir()
        self.spool = self.root / m.RAW_ASYNC_SPOOL_DIRNAME
        self.spool.mkdir()
        self.raw = _Raw(self.world)
        self.pool = _Pool(self.world, pool_fail)
        self.hashed = []
        self.up = m._RawUploader(self.spool)
        self.cfg = dict(client=self.raw, bucket="raw", dir_base=1000, db_pool=lambda: self.pool,
                        control_url="http://ctl", hash_chunk=100, parallel=parallel,
                        max_queue=max_queue, max_mb=max_mb)
        if start:
            self.up.configure(**self.cfg)

    def tmp(self, name="t.jpg", size=3000):
        p = self.work / name
        p.write_bytes(b"x" * size)
        return p

    def spooled(self):
        return sorted(p.name for p in self.spool.iterdir())

    def close(self):
        if self.raw.gate is not None:
            self.raw.gate.set()
        self.up.close(2.0)
        shutil.rmtree(self.root, ignore_errors=True)


def _wait(cond, timeout=8.0):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.01)
    return False


def _with_patches(fn):
    """hash への push を偽物にし、 やり直しの間隔を短くして走らせる。"""
    def run():
        saved = (m._enqueue_hash_batch, m.RAW_ASYNC_RETRY_BASE_S, m.RAW_ASYNC_HASH_FLUSH_S,
                 m.RAW_ASYNC_ADOPT_AGE_S, m.RAW_ASYNC_OFFER_WAIT_S)
        box = {}

        def fake_hash(url, ids, **kw):
            e = box.get("env")
            if e is not None:
                assert set(ids) <= e.world.marked, "mark より先に hash へ送っている"
                e.hashed.extend(ids)
            return len(ids)
        m._enqueue_hash_batch = fake_hash
        m.RAW_ASYNC_RETRY_BASE_S = 0.02
        m.RAW_ASYNC_HASH_FLUSH_S = 0.05
        m.RAW_ASYNC_OFFER_WAIT_S = 0.05
        try:
            fn(box)
        finally:
            if box.get("env") is not None:
                box["env"].close()      # 偽物を戻す前に畳む (畳むときにも hash へ送るため)
            (m._enqueue_hash_batch, m.RAW_ASYNC_RETRY_BASE_S, m.RAW_ASYNC_HASH_FLUSH_S,
             m.RAW_ASYNC_ADOPT_AGE_S, m.RAW_ASYNC_OFFER_WAIT_S) = saved
    run.__name__ = fn.__name__
    return run


def _asset(e, raw_async, url="https://img.example/a.jpg", inline_raw=None):
    hub = h._Minio(h._jpeg())
    inline = inline_raw if inline_raw is not None else _Raw(e.world)
    res = m._process_one_asset(
        asset={"url": url, "href": "/jobs/J1/assets/a.jpg", "mime": "image/jpeg"},
        site="s1", crawl_id=1, parent_url="https://page.example/", known_urls=set(),
        paprika_hub="http://hub.invalid", tmp_dir=e.work, dir_base=1000,
        raw_minio=inline, raw_bucket="raw", db_cfg={}, db_pool=h._Pool(e.world),
        hub_minio=[hub], direct_minio=[hub], direct_labels=["minio:test"],
        hub_bucket="paprika", gc_after_ingest=True, job_id="J1", make_thumb=False,
        file_no_fix=True, raw_async=raw_async)
    return res, inline


# ── 既定 (切り離さない) は今までどおり ──────────────────────────────────────
@_with_patches
def test_without_the_uploader_the_asset_is_saved_and_marked_on_the_spot(box):
    e = box["env"] = _Env(start=False)
    res, inline = _asset(e, None)
    assert res["inserted"] == 1 and "raw_deferred" not in res, res
    assert inline.puts == ["1000/1.jpg"] and e.world.marked == {1}
    assert set(res["stages"]) >= {"download", "db_insert", "thumb", "raw_put", "db_acq2", "db_mark"}
    assert list(e.work.iterdir()) == [] and e.spooled() == []
    assert res["gc_key"] == "jobs/J1/assets/a.jpg" and res["new_entry"]["image_id"] == 1


# ── 預ける ─────────────────────────────────────────────────────────────────
@_with_patches
def test_a_deferred_asset_returns_before_the_save_and_the_uploader_finishes_it(box):
    e = box["env"] = _Env()
    e.raw.gate = threading.Event()             # 保存先を止めておく
    res, inline = _asset(e, e.up)
    # 枠は返っている。 帳簿は 「入った」 で今までと同じ。 保存と mark はまだ。
    assert res["inserted"] == 1 and res["raw_deferred"] == 1 and res["dl_failed"] == 0, res
    assert res["gc_key"] == "jobs/J1/assets/a.jpg" and res["new_entry"]["image_id"] == 1
    assert "raw_defer" in res["stages"] and "raw_put" not in res["stages"] and "db_mark" not in res["stages"]
    assert inline.puts == [] and e.raw.puts == [] and e.world.marked == set() and e.hashed == []
    assert e.spooled() == ["1.jpg"] and list(e.work.iterdir()) == []
    e.raw.gate.set()                           # 保存先が動く
    assert _wait(lambda: e.hashed == [1]), (e.raw.puts, e.world.marked, e.hashed)
    assert e.raw.puts == ["1000/1.jpg"] and e.world.marked == {1} and e.spooled() == []
    s = e.up.drain_stats()
    assert s["offered"] == 1 and s["put_ok"] == 1 and s["marked"] == 1 and s["hash_pushed"] == 1, s
    assert s["depth"] == 0 and s["mb"] == 0.0 and "put_ms_avg" in s and "wait_ms_avg" in s, s
    assert e.up.drain_stats().get("put_ok") is None           # 報告したらリセット


@_with_patches
def test_when_the_spool_is_full_the_asset_is_saved_on_the_spot_as_before(box):
    e = box["env"] = _Env(max_queue=1)
    e.raw.gate = threading.Event()
    r1, _ = _asset(e, e.up, url="https://img.example/1.jpg")
    assert r1["raw_deferred"] == 1
    r2, inline = _asset(e, e.up, url="https://img.example/2.jpg")   # 席が無い
    assert r2["inserted"] == 1 and "raw_deferred" not in r2, r2
    assert inline.puts == ["1000/2.jpg"] and 2 in e.world.marked and 1 not in e.world.marked
    s = e.up.drain_stats()
    assert s["full"] == 1 and s["waited"] == 1 and s["offer_wait_s"] >= 0.0, s
    e.raw.gate.set()
    assert _wait(lambda: e.world.marked == {1, 2})


@_with_patches
def test_a_full_spool_makes_the_offer_wait_for_a_seat_instead_of_saving_on_the_spot(box):
    e = box["env"] = _Env(parallel=1, max_queue=2)
    m.RAW_ASYNC_OFFER_WAIT_S = 10.0
    e.raw.gate = threading.Event()
    assert e.up.offer(1, e.tmp("a.jpg")) and e.up.offer(2, e.tmp("b.jpg"))
    got = []
    th = threading.Thread(target=lambda: got.append(e.up.offer(3, e.tmp("c.jpg"))))
    th.start()
    time.sleep(0.2)
    assert th.is_alive() and got == []           # 席が無いので待っている (その場で保存しに行かない)
    assert e.raw.inflight == 1                   # 保存先へ同時に書く本数は parallel のまま
    e.raw.gate.set()                             # 保存が進む → 席が空く
    th.join(5)
    assert got == [True], got
    assert _wait(lambda: e.world.marked == {1, 2, 3})
    s = e.up.drain_stats()
    assert s["waited"] == 1 and s.get("full") is None and s["offer_wait_s"] >= 0.1, s
    assert e.raw.inflight_max == 1


@_with_patches
def test_close_sends_waiting_offers_back_to_save_on_the_spot(box):
    e = box["env"] = _Env(parallel=1, max_queue=1)
    m.RAW_ASYNC_OFFER_WAIT_S = 30.0
    e.raw.gate = threading.Event()
    assert e.up.offer(1, e.tmp("a.jpg"))
    got, p = [], e.tmp("b.jpg")
    th = threading.Thread(target=lambda: got.append(e.up.offer(2, p)))
    th.start()
    time.sleep(0.1)
    assert th.is_alive()
    t0 = time.time()
    e.up.close(0.1)
    th.join(5)
    assert got == [False] and p.exists() and time.time() - t0 < 5.0   # 30 秒待たずに帰る


@_with_patches
def test_the_byte_limit_also_falls_back(box):
    e = box["env"] = _Env(max_mb=1)
    e.raw.gate = threading.Event()
    assert e.up.offer(1, e.tmp("a.jpg", 700_000)) is True
    big = e.tmp("b.jpg", 700_000)
    assert e.up.offer(2, big) is False and big.exists()          # 待っても空かない → 断る (ファイルは元の場所)
    assert e.up.offer(3, e.tmp("c.jpg", 100_000)) is True
    s = e.up.drain_stats()
    assert s["depth"] == 2 and s["full"] == 1 and s["mb"] == 0.8, s


@_with_patches
def test_offer_refuses_a_missing_file_a_known_id_and_a_closed_uploader(box):
    e = box["env"] = _Env()
    e.raw.gate = threading.Event()
    assert e.up.offer(5, e.work / "nope.jpg") is False
    assert e.up.offer(5, e.tmp("a.jpg")) is True
    again = e.tmp("b.jpg")
    assert e.up.offer(5, again) is False and again.exists()       # 同じ id は二重に預からない
    e.raw.gate.set()
    assert _wait(lambda: e.world.marked == {5})
    e.up.close(1.0)
    last = e.tmp("c.jpg")
    assert e.up.offer(6, last) is False and last.exists()


@_with_patches
def test_an_offer_that_cannot_move_the_file_gives_the_seat_back(box):
    e = box["env"] = _Env()
    shutil.rmtree(e.spool)                      # 置き場が消えた (rename が失敗する)
    p = e.tmp()
    assert e.up.offer(1, p) is False and p.exists()
    s = e.up.drain_stats()
    assert s["depth"] == 0 and s["mb"] == 0.0, s
    e.spool.mkdir()


# ── 失敗してもやり直す。 順序は崩さない ────────────────────────────────────
@_with_patches
def test_a_failed_save_is_retried_and_nothing_is_marked_until_it_succeeds(box):
    e = box["env"] = _Env(parallel=1)
    e.raw.fail = 3
    assert e.up.offer(7, e.tmp()) is True
    assert _wait(lambda: e.raw.fail == 0)
    assert _wait(lambda: e.hashed == [7])
    assert e.raw.puts == ["1000/7.jpg"] and e.world.marked == {7} and e.spooled() == []
    s = e.up.drain_stats()
    assert s["put_err"] == 3 and s["put_ok"] == 1 and s["marked"] == 1, s


@_with_patches
def test_a_failed_mark_is_retried_without_saving_again(box):
    e = box["env"] = _Env(parallel=1, pool_fail=2)
    assert e.up.offer(8, e.tmp()) is True
    assert _wait(lambda: e.hashed == [8])
    assert e.raw.puts == ["1000/8.jpg"], e.raw.puts              # 保存は 1 回だけ
    assert e.world.marked == {8} and e.spooled() == []
    s = e.up.drain_stats()
    assert s["mark_err"] == 2 and s["marked"] == 1 and s["put_ok"] == 1, s


@_with_patches
def test_the_file_stays_in_the_spool_while_the_save_keeps_failing(box):
    e = box["env"] = _Env(parallel=1)
    e.raw.fail = 10 ** 6
    assert e.up.offer(9, e.tmp()) is True
    assert _wait(lambda: e.up.drain_stats().get("retry_wait") == 1)
    time.sleep(0.2)
    assert e.spooled() == ["9.jpg"] and e.world.marked == set() and e.hashed == []
    e.raw.fail = 0                              # 保存先が直った
    assert _wait(lambda: e.world.marked == {9} and e.spooled() == [])


@_with_patches
def test_a_file_that_vanished_is_dropped_without_a_mark(box):
    e = box["env"] = _Env(parallel=1, start=False)
    assert e.up.offer(4, e.tmp()) is True
    os.unlink(e.spool / "4.jpg")                # ほかの誰かが先に片付けた
    e.up.configure(**e.cfg)
    assert _wait(lambda: e.up.drain_stats().get("missing") == 1)
    assert e.raw.puts == [] and e.world.marked == set() and e.up.drain_stats()["depth"] == 0


@_with_patches
def test_a_waiting_file_older_than_the_limit_is_given_up(box):
    e = box["env"] = _Env(parallel=1, start=False)
    assert e.up.offer(3, e.tmp()) is True
    e.up.q[0]["t0"] = time.time() - m.RAW_ASYNC_MAX_AGE_S - 5
    e.up.configure(**e.cfg)
    assert _wait(lambda: e.spooled() == [])
    s = e.up.drain_stats()
    assert s["expired"] == 1 and s["depth"] == 0, s
    assert e.raw.puts == [] and e.world.marked == set() and e.hashed == []


# ── 落ちても拾い直す ───────────────────────────────────────────────────────
def _plant(e, name, age_s, size=2000):
    p = e.spool / name
    p.write_bytes(b"y" * size)
    t = time.time() - age_s
    os.utime(p, (t, t))
    return p


@_with_patches
def test_orphans_are_adopted_only_when_old_enough_and_named_by_id(box):
    e = box["env"] = _Env(parallel=2)
    m.RAW_ASYNC_ADOPT_AGE_S = 120.0
    _plant(e, "41.jpg", 300)                    # 前のワーカーの残り
    _plant(e, "42.jpg", 5)                      # 新しい: 持ち主がまだ動いているかもしれない
    _plant(e, "tmpabc.jpg", 300)                # 番号でない名前は触らない
    _plant(e, "43.part", 300)
    assert e.up.adopt_orphans() == 1
    assert _wait(lambda: e.hashed == [41])
    assert e.raw.puts == ["1000/41.jpg"] and e.world.marked == {41}
    assert e.spooled() == ["42.jpg", "43.part", "tmpabc.jpg"]
    assert e.up.adopt_orphans() == 0
    assert e.up.drain_stats()["adopted"] == 1


@_with_patches
def test_a_file_the_uploader_already_holds_is_not_adopted_twice(box):
    e = box["env"] = _Env(parallel=1)
    m.RAW_ASYNC_ADOPT_AGE_S = 0.0
    e.raw.gate = threading.Event()
    assert e.up.offer(11, e.tmp("a.jpg")) is True
    assert e.up.offer(12, e.tmp("b.jpg")) is True
    assert e.up.adopt_orphans() == 0             # 2 枚とも自分の列に在る
    e.raw.gate.set()
    assert _wait(lambda: e.world.marked == {11, 12})
    assert sorted(e.raw.puts) == ["1000/11.jpg", "1000/12.jpg"]


@_with_patches
def test_what_close_could_not_finish_is_left_on_disk_and_the_next_uploader_finishes_it(box):
    e = box["env"] = _Env(parallel=2)
    m.RAW_ASYNC_ADOPT_AGE_S = 0.0
    e.raw.gate = threading.Event()               # 保存先が固まったままワーカーが終わる
    for i in (21, 22, 23):
        assert e.up.offer(i, e.tmp(f"{i}.jpg")) is True
    t0 = time.time()
    left = e.up.close(0.3)
    assert left == 3 and time.time() - t0 < 4.0, (left, time.time() - t0)
    assert e.spooled() == ["21.jpg", "22.jpg", "23.jpg"] and e.world.marked == set()
    e.raw.gate.set()                             # 固まっていた古いスレッドを解放する
    assert _wait(lambda: not any(t.is_alive() for t in list(e.up.workers.values())))
    # 次のワーカー (新しい預け先) が同じ置き場を見る
    up2 = m._RawUploader(e.spool)
    up2.configure(**e.cfg)
    up2.adopt_orphans()
    assert _wait(lambda: e.world.marked == {21, 22, 23} and e.spooled() == []), (
        e.world.marked, e.spooled())
    assert set(e.raw.puts) == {"1000/21.jpg", "1000/22.jpg", "1000/23.jpg"}
    assert _wait(lambda: sorted(e.hashed) == [21, 22, 23])
    up2.close(2.0)


@_with_patches
def test_close_drains_what_it_can_and_then_takes_nothing(box):
    e = box["env"] = _Env(parallel=4)
    for i in range(1, 41):
        assert e.up.offer(i, e.tmp(f"{i}.jpg")) is True
    assert e.up.close(5.0) == 0
    assert e.world.marked == set(range(1, 41)) and e.spooled() == []
    assert sorted(e.hashed) == list(range(1, 41))                # close が残りを送り切る
    assert not any(t.is_alive() for t in list(e.up.workers.values()))


# ── 並列度と負荷 ───────────────────────────────────────────────────────────
@_with_patches
def test_parallelism_follows_the_setting_up_and_down(box):
    e = box["env"] = _Env(parallel=6)
    assert _wait(lambda: len(e.up.workers) == 6)
    e.up.configure(**{**e.cfg, "parallel": 2})
    assert _wait(lambda: len(e.up.workers) == 2), len(e.up.workers)
    e.raw.gate = threading.Event()
    for i in range(1, 9):
        assert e.up.offer(i, e.tmp(f"{i}.jpg")) is True
    assert _wait(lambda: e.raw.inflight == 2)
    time.sleep(0.1)
    assert e.raw.inflight_max == 2                               # 2 本より多くは同時に保存しない
    e.up.configure(**{**e.cfg, "parallel": 5})
    assert _wait(lambda: e.raw.inflight == 5)
    e.raw.gate.set()
    assert _wait(lambda: e.world.marked == set(range(1, 9)))


@_with_patches
def test_many_threads_offering_at_once_every_image_is_saved_exactly_once(box):
    e = box["env"] = _Env(parallel=8, max_queue=40)
    inline = _Raw(e.world)
    n, took, lock = 600, [], threading.Lock()

    def worker(k, lo, hi):
        for i in range(lo + k, hi + 1, 12):
            p = e.tmp(f"{i}.jpg", 1500 + i)
            if e.up.offer(i, p):
                with lock:
                    took.append(i)
            else:                                # 満杯: 今までどおりその場で保存
                inline.fput_object("raw", f"1000/{i}.jpg", str(p))
                h._Cur(h._Conn(e.world)).execute(
                    "UPDATE crawl_image SET download_status=NULL, downloaded_at=NOW() WHERE id=%s", (i,))
                p.unlink()
    def burst(lo, hi):
        ths = [threading.Thread(target=worker, args=(k, lo, hi)) for k in range(12)]
        for t in ths:
            t.start()
        for t in ths:
            t.join()
    e.raw.gate = threading.Event()               # 前半: 保存先が止まっている → 40 枚で満杯
    burst(1, 300)
    assert len(took) == 40 and len(inline.puts) == 260, (len(took), len(inline.puts))
    e.raw.gate.set()
    e.raw.gate, e.raw.delay = None, 0.002        # 後半: 遅いが動いている
    burst(301, 600)
    assert _wait(lambda: len(e.world.marked) == n, 20), len(e.world.marked)
    assert len(e.raw.puts) == len(set(e.raw.puts)) == len(took)
    assert len(inline.puts) == n - len(took) and len(took) > 40           # 後半でも預かれている
    assert _wait(lambda: sorted(e.hashed) == sorted(took), 5)
    s = e.up.drain_stats()
    assert s["depth"] == 0 and s["mb"] == 0.0 and s["depth_max"] <= 40, s
    assert e.spooled() == [] and list(e.work.iterdir()) == []


# ── tick の頭の準備と設定 ──────────────────────────────────────────────────
def _state(e, **kw):
    st = {"raw_uploader": None, "raw_spool_dir": e.spool, "raw_async": 0, "counter": 1,
          "raw_minio": e.raw, "raw_bucket": "raw", "dir_base": 1000, "db_pool": e.pool,
          "control_url": "http://ctl", "hash_push_chunk": 100,
          "raw_async_parallel": 3, "raw_async_max_queue": 7, "raw_async_max_mb": 20,
          "_raw_client_factory": None}
    st.update(kw)
    return st


@_with_patches
def test_off_and_nothing_left_behind_means_no_uploader_and_no_directory(box):
    e = box["env"] = _Env(start=False)
    shutil.rmtree(e.spool)
    for tick in (1, 2, 21, 40):
        assert m._raw_async_tick(_state(e, counter=tick)) is None
    assert not e.spool.exists()                  # 0 のままなら置き場も作らない
    e.spool.mkdir()
    assert m._raw_async_tick(_state(e, counter=1)) is None       # 空なら作らない


@_with_patches
def test_off_but_leftovers_exist_they_are_still_finished(box):
    e = box["env"] = _Env(start=False)
    m.RAW_ASYNC_ADOPT_AGE_S = 120.0
    _plant(e, "77.jpg", 600)
    st = _state(e, counter=2)
    assert m._raw_async_tick(st) is None         # 見に行くのは 20 tick に 1 回 (起動直後の tick 1 を含む)
    st["counter"] = 21
    up = m._raw_async_tick(st)
    assert up is not None and st["raw_uploader"] is up
    assert _wait(lambda: e.world.marked == {77} and e.spooled() == [])
    up.close(2.0)


@_with_patches
def test_on_creates_the_spool_and_applies_the_settings_every_tick(box):
    e = box["env"] = _Env(start=False)
    shutil.rmtree(e.spool)
    made = []
    st = _state(e, raw_async=1, counter=5,
                _raw_client_factory=lambda: (made.append(1), e.raw)[1])
    up = m._raw_async_tick(st)
    assert up is not None and e.spool.is_dir()
    assert (up.parallel, up.max_queue, up.max_bytes) == (3, 7, 20 * 1024 * 1024)
    assert up.cfg["client"] is e.raw and made == [1]
    st.update(raw_async_parallel=5, raw_async_max_queue=9)
    assert m._raw_async_tick(st) is up and made == [1]            # client は作り直さない
    assert (up.parallel, up.max_queue) == (5, 9)
    assert _wait(lambda: len(up.workers) == 5)
    up.close(2.0)


@_with_patches
def test_a_broken_client_factory_falls_back_to_the_shared_client(box):
    e = box["env"] = _Env(start=False)

    def boom():
        raise RuntimeError("no client")
    st = _state(e, raw_async=1, _raw_client_factory=boom)
    up = m._raw_async_tick(st)
    assert up.cfg["client"] is e.raw
    up.close(2.0)


@_with_patches
def test_teardown_closes_the_uploader_and_keeps_the_spool(box):
    e = box["env"] = _Env(parallel=1)
    e.raw.gate = threading.Event()
    assert e.up.offer(31, e.tmp()) is True
    saved = m.RAW_ASYNC_CLOSE_WAIT_S
    m.RAW_ASYNC_CLOSE_WAIT_S = 0.2
    try:
        st = {"raw_uploader": e.up, "tmp_dir": e.work}
        m.teardown(st)
    finally:
        m.RAW_ASYNC_CLOSE_WAIT_S = saved
    assert st["raw_uploader"] is None and e.up.closed
    assert e.spooled() == ["31.jpg"]             # 保存待ちは消さない
    assert not e.work.exists()                   # pid ごとの作業場所は今までどおり消す


def test_knobs_are_dynamic_default_off_and_clamped():
    assert m.DYN_KEYS["raw_async"] == ("raw_async", 0, 1)
    assert m.DYN_KEYS["raw_async_parallel"] == ("raw_async_parallel", 1, 96)
    assert m.DYN_KEYS["raw_async_max_queue"][1] >= 1 and m.DYN_KEYS["raw_async_max_mb"][1] >= 16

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
                 "raw_async": 0, "raw_async_parallel": 48, "raw_async_max_queue": 1500,
                 "raw_async_max_mb": 512}
        m.urllib.request.urlopen = lambda url, timeout=10: _R(
            {"raw_async": 9, "raw_async_parallel": 500, "raw_async_max_mb": 1})
        changed = m._refresh_dynamic_tuning(state)
        assert state["raw_async"] == 1 and state["raw_async_parallel"] == 96, state
        assert state["raw_async_max_mb"] == 16 and state["raw_async_max_queue"] == 1500
        assert set(changed) == {"raw_async", "raw_async_parallel", "raw_async_max_mb"}
        state["dyn_last_check"] = -1e9
        m.urllib.request.urlopen = lambda url, timeout=10: _R({"raw_async": 0})
        m._refresh_dynamic_tuning(state)
        assert state["raw_async"] == 0
    finally:
        m.urllib.request.urlopen = real


def test_the_tick_loop_keeps_deferred_images_out_of_its_own_hash_push():
    """process() の配線は通しでは走らせられないので、 要の 3 か所が在ることだけ確かめる。"""
    src = Path(m.__file__).read_text(encoding="utf-8")
    assert src.count("not in raw_deferred_ids") == 2             # 途中の push と tick 末の push
    assert '"raw_async": _raw_offer,' in src                      # 預け先を dl の仕事に渡す
    assert "_raw_up = _raw_async_tick(state)" in src and "_raw_up.drain_stats()" in src


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    for n, f in tests:
        f()
        print("ok  ", n)
    print(f"{len(tests)} tests passed")
