"""plan_assets の DB 参照を並列にしても、結果が直列と同じであること (plan_parallel)。

plan_assets はジョブ 1 件ごとに 1 本の接続で DB を 3 回引いていた (crawl id / 取得済み URL /
dead URL)。tick の約 18% がこの待ちだったので、ジョブを plan_parallel 本のスレッドに分け、
db_pool から借りた接続で同時に引くようにした (plugins 6b6d019)。ここで固定するのは:

  1. 既定の 1 は従来の経路 (メインの接続で直列、プールを借りない)
  2. 並列でも結果と順番が直列と同じ。借りるのはスレッド 1 本につき 1 回で、必ず返す
  3. 借りた接続がどの問い合わせで死んでも、引けなかったジョブだけメインで引き直し、結果は欠けない
     (取得済みの照会は失敗を握りつぶすので、確かめないと「全部未取得」を黙って返しうる)
  4. 取得済みの照会そのものが落ちたときは、従来どおり警告だけで dead のみを known にする
  5. 並列の幅はジョブ数・プールの大きさで頭打ち、プールが無ければ直列
  6. メインの接続が死んだら、従来どおり例外で tick が失敗する
  7. plan_parallel は DYN_KEYS (再起動なしで変わる)、既定は 1、teardown で plan_pool も止める

偽の DB だけを使い、何にもつながない。本物の DB で直列と並列を比べる手順 (SELECT のみ) は
side-session のノート image-pull-plan-parallel/test_plan_lookups.py の --real-db にある。
"""

from __future__ import annotations

import importlib.util
import sys
import threading
import types
from pathlib import Path

import pytest

_DIR = Path(__file__).resolve().parents[1] / "plugins" / "paprika_image_pull"
_IM = _DIR / "image_main.py"
pytestmark = pytest.mark.skipif(not _IM.exists(), reason="plugins リポジトリ未チェックアウト")

m = None  # image_main (モジュール単位で 1 度だけ読む)


@pytest.fixture(scope="module", autouse=True)
def _image_main():
    global m
    if "PIL" not in sys.modules:
        pil = types.ModuleType("PIL")
        img = types.ModuleType("PIL.Image")
        img.open = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("stub"))
        pil.Image = img
        sys.modules["PIL"] = pil
        sys.modules["PIL.Image"] = img
    sys.path.insert(0, str(_DIR))
    spec = importlib.util.spec_from_file_location("image_main_plan_parallel_test", _IM)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    yield m


# ── 偽の DB ────────────────────────────────────────────────────────────────
class _Cur:
    def __init__(self, conn):
        self.c = conn
        self.rows = []

    def execute(self, sql, params=()):
        c = self.c
        c.threads.add(threading.current_thread().name)
        c.queries += 1
        if c.fail_after is not None and c.queries > c.fail_after:
            raise RuntimeError(f"conn {c.name} is gone")
        if sql == "SELECT 1":
            self.rows = [(1,)]
        elif "FROM crawl WHERE" in sql:
            cid = c.world["crawl"].get(params[0])
            self.rows = [(cid,)] if cid else []
        elif "FROM crawl_image WHERE" in sql:
            if c.world.get("dedup_fails_for") and c.world["dedup_fails_for"] in params:
                raise RuntimeError("dedup query failed")
            self.rows = [(u,) for u in params if u in c.world["known"]]
        elif m.DEAD_LINK_TABLE in sql:
            assert params[0] == m.DEAD_LINK_ATTEMPTS
            self.rows = [(u,) for u in params[1:] if u in c.world["dead"]]
        else:
            raise AssertionError("unexpected SQL: " + sql[:80])

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return list(self.rows)

    def close(self):
        pass


class _Conn:
    def __init__(self, name, world, fail_after=None):
        self.name, self.world, self.fail_after = name, world, fail_after
        self.queries = 0
        self.threads = set()

    def cursor(self):
        return _Cur(self)


class _Pool:
    def __init__(self, world, size=32, fail_after=None):
        self.size = size
        self._lock = threading.Lock()
        self._world = world
        self.acquired, self.released = [], []
        self._fail_after = dict(fail_after or {})   # 何番目に借りた接続か -> fail_after

    def acquire(self):
        with self._lock:
            n = len(self.acquired)
            conn = _Conn(f"pool-{n}", self._world, self._fail_after.get(n))
            self.acquired.append(conn)
            return conn

    def release(self, conn, broken=False):
        with self._lock:
            self.released.append((conn, broken))


def _world(n_jobs=100, urls_per_job=12):
    world = {"crawl": {}, "known": set(), "dead": set()}
    planned = []
    for i in range(n_jobs):
        page = f"https://site{i % 7}.example/p/{i}"
        if i % 5:                                   # 5 件に 1 件は crawl に無いページ
            world["crawl"][page] = 1000 + i
        urls = [f"https://img.example/{i}/{k}.jpg" for k in range(urls_per_job + i % 4)]
        world["known"].update(urls[::2])
        world["dead"].update(urls[1::6])
        planned.append({"j": {"job_id": f"job{i}"}, "parent_url": page, "urls": urls})
    return world, planned


def _expected(world, planned):
    return [(world["crawl"].get(p["parent_url"], 0),
             {u for u in p["urls"] if u in world["known"] or u in world["dead"]})
            for p in planned]


def _state(pool, parallel):
    return {"db_pool": pool, "plan_parallel": parallel, "plan_pool": None}


def _shutdown(state):
    if state.get("plan_pool"):
        state["plan_pool"].shutdown(wait=True)


# ── 1. 既定は従来の経路 ───────────────────────────────────────────────────
def test_serial_is_the_old_path():
    world, planned = _world()
    pool, main = _Pool(world), _Conn("main", world)
    got, stats = m._plan_lookups(_state(pool, 1), main, planned)
    assert got == _expected(world, planned)
    assert stats["parallel"] == 1 and stats["jobs"] == 100
    assert pool.acquired == [], "直列ではプールを借りない"
    assert main.queries == 300, "1 ジョブ 3 回"
    assert main.threads == {threading.current_thread().name}


# ── 2. 並列でも結果と順番が同じ ───────────────────────────────────────────
def test_parallel_matches_serial_in_the_same_order():
    world, planned = _world()
    pool, main = _Pool(world), _Conn("main", world)
    state = _state(pool, 8)
    try:
        got, stats = m._plan_lookups(state, main, planned)
        assert got == _expected(world, planned)
        assert stats["parallel"] == 8 and "errors" not in stats and "serial_redo" not in stats
        assert len(pool.acquired) == 8, "借りるのはスレッド 1 本につき 1 回"
        assert sorted(c.name for c, _ in pool.released) == sorted(c.name for c in pool.acquired)
        assert not any(broken for _, broken in pool.released)
        assert main.queries == 0, "メインの接続は使わない"
        assert sum(c.queries for c in pool.acquired) == 300 + 8, "1 ジョブ 3 回 + 接続ごとの確認 1 回"
        names = set().union(*(c.threads for c in pool.acquired))
        assert all(n.startswith("imgpull-plan") for n in names), names
        first = state["plan_pool"]
        m._plan_lookups(state, main, planned)
        assert state["plan_pool"] is first, "スレッドプールは使い回す"
    finally:
        _shutdown(state)


# ── 3. 借りた接続が死んでも結果は欠けない ─────────────────────────────────
@pytest.mark.parametrize("dies_at", range(10))
def test_a_dead_pooled_connection_is_redone_serially(dies_at):
    """3 本目の接続は 3 ジョブ (問い合わせ 9 回 + 最後の確認 1 回) を受け持つ。
    その 10 か所のどこで死んでも、引けなかったジョブだけメインで引き直されること。"""
    world, planned = _world(n_jobs=12)
    pool = _Pool(world, fail_after={2: dies_at})
    main = _Conn("main", world)
    state = _state(pool, 4)
    try:
        got, stats = m._plan_lookups(state, main, planned)
        assert got == _expected(world, planned), f"{dies_at} 回目のあとで死ぬと結果が欠ける"
        assert stats["errors"] == 1 and 1 <= stats["serial_redo"] <= 3, stats
        assert main.queries == 3 * stats["serial_redo"]
        broken = [c.name for c, b in pool.released if b]
        assert broken == ["pool-2"], "死んだ接続だけ broken で返す"
        assert len(pool.released) == 4, "残りも必ず返す"
    finally:
        _shutdown(state)


# ── 4. 取得済みの照会が落ちたら従来どおり ─────────────────────────────────
@pytest.mark.parametrize("parallel", [1, 4])
def test_a_failed_dedup_query_degrades_like_before(parallel):
    world, planned = _world(n_jobs=20)
    world["dedup_fails_for"] = planned[9]["urls"][0]
    pool, main = _Pool(world), _Conn("main", world)
    state = _state(pool, parallel)
    try:
        got, stats = m._plan_lookups(state, main, planned)
        want = _expected(world, planned)
        want[9] = (want[9][0], {u for u in planned[9]["urls"] if u in world["dead"]})
        assert got == want, "取得済みの照会が落ちた job は dead だけを known にする"
        assert "errors" not in stats, "これは接続の故障として扱わない (従来どおり警告のみ)"
    finally:
        _shutdown(state)


# ── 5. 幅の頭打ち ─────────────────────────────────────────────────────────
@pytest.mark.parametrize("parallel,size,want", [
    (8, 32, 3),      # ジョブ数まで
    (8, 2, 2),       # プールの大きさまで
    (8, None, 1),    # プールが無ければ直列
    (0, 32, 1),
])
def test_the_width_is_clamped(parallel, size, want):
    world, planned = _world(n_jobs=3)
    main = _Conn("main", world)
    pool = _Pool(world, size=size) if size else None
    state = _state(pool, parallel)
    try:
        got, stats = m._plan_lookups(state, main, planned)
        assert got == _expected(world, planned)
        assert stats["parallel"] == want, stats
    finally:
        _shutdown(state)


def test_no_jobs_is_serial_and_empty():
    world, _ = _world(n_jobs=1)
    got, stats = m._plan_lookups(_state(_Pool(world), 8), _Conn("main", world), [])
    assert got == [] and stats["jobs"] == 0 and stats["parallel"] == 1


# ── 6. メインの接続が死んだら tick が失敗する ─────────────────────────────
def test_a_dead_main_connection_still_fails_the_tick():
    world, planned = _world(n_jobs=10)
    main = _Conn("main", world, fail_after=4)
    with pytest.raises(RuntimeError):
        m._plan_lookups(_state(_Pool(world), 1), main, planned)


# ── 7. ツマミ・既定・teardown ─────────────────────────────────────────────
def test_the_knob_is_dynamic_and_the_pool_is_torn_down():
    skey, lo, hi = m.DYN_KEYS["plan_parallel"]
    assert (skey, lo) == ("plan_parallel", 1) and hi == m.DYN_PLAN_PARALLEL_MAX
    assert m.DEFAULT_PLAN_PARALLEL == 1, "既定は直列 (入れただけでは挙動が変わらない)"
    src = _IM.read_text(encoding="utf-8")
    assert '"dl_pool", "fetch_pool", "plan_pool"' in src, "teardown で plan_pool も止める"
