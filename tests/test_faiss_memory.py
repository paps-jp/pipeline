"""faiss のメモリまわり (2026-12-06、faiss-api が reload で OOM した件)。

守るもの:
  - ビルドは IndexIDMap で作る (IDMap2 は id → 位置の表で常駐がファイルの約 2 倍になる)
  - faiss-api の reload の見積もりは、 ファイルの頭の 4 バイトで IDMap2 かを見分けて係数を変える
  - 新旧を並べる余裕が無いときは、 旧 index を先に捨ててから読む (その間 /search は 503)
  - 余裕があるとき・空きが読めないときは、 今までどおり新旧を並べて無停止で差し替える
  - 先に捨てた後で読み込みに失敗しても、 版は古いまま残る (= 次の tick が読み直しを続ける)
  - どちらの plugin も、 終わったら解放した領域を OS に返す

plugin は非公開リポジトリの入れ子 clone なので、未配置なら skip する。faiss / fastapi が無い環境でも skip する。
"""

from __future__ import annotations

import importlib.util
import json
import pathlib
import shutil

import numpy as np
import pytest

faiss = pytest.importorskip("faiss")
pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

_ROOT = pathlib.Path(__file__).resolve().parents[1] / "plugins"
_APP = _ROOT / "faiss_api" / "faiss_app.py"
_BUILD = _ROOT / "faiss_index_build" / "build_main.py"
pytestmark = pytest.mark.skipif(not (_APP.exists() and _BUILD.exists()),
                                reason="faiss plugin が未配置")

DIM = 512
GB = 1024 ** 3


def _load(path: pathlib.Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def app():
    return _load(_APP, "faiss_app_mem_under_test")


@pytest.fixture(scope="module")
def build():
    return _load(_BUILD, "faiss_build_mem_under_test")


def _write_index(build, path: pathlib.Path, n: int = 4000, seed: int = 0) -> None:
    """ビルドと同じ器 (_new_index) で小さな index を作って書く。"""
    index, ivf = build._new_index(faiss, {"nlist": 16, "pq_m": 16, "nbits": 8})
    rng = np.random.default_rng(seed)
    xb = rng.standard_normal((n, DIM)).astype("float32")
    faiss.normalize_L2(xb)
    index.train(xb)
    ivf.nprobe = 4
    index.add_with_ids(xb, np.arange(10_000, 10_000 + n).astype("int64"))
    faiss.write_index(index, str(path))


def _point(d: pathlib.Path, index_file: str, version: str) -> None:
    (d / "version.json").write_text(json.dumps({"index_file": index_file, "finished_at": version}))


class _State:
    """IndexState の環境に触る 2 か所 (空きメモリ・OS への返却) を差し替えたもの。"""

    @staticmethod
    def make(app, d: pathlib.Path, available: int | None):
        class S(app.IndexState):
            def mem_available(self):
                return available

            def release_memory(self):
                # 呼ばれた瞬間の状態を残す (先に捨てたなら index 無し・ready=False のはず)
                self.releases.append((self.ready, self.index is None))

        s = S(str(d), str(d / "version.json"))
        s.releases = []
        return s


# ----------------------------------------------------------------------
def test_build_makes_idmap_not_idmap2(tmp_path, build):
    index, ivf = build._new_index(faiss, {"nlist": 16, "pq_m": 16, "nbits": 8})
    assert type(faiss.downcast_index(index)).__name__ == "IndexIDMap"
    assert isinstance(faiss.downcast_index(index.index), faiss.IndexIVFPQ)
    assert index.metric_type == faiss.METRIC_INNER_PRODUCT
    _write_index(build, tmp_path / "a.index")
    assert (tmp_path / "a.index").read_bytes()[:4] == b"IxMp"


def test_build_release_memory_does_not_raise(build):
    assert build._release_memory() in (True, False)


def test_estimate_uses_idmap2_factor(tmp_path, app):
    xb = np.random.default_rng(1).standard_normal((500, 8)).astype("float32")
    for cls, name in ((faiss.IndexIDMap, "m1"), (faiss.IndexIDMap2, "m2")):
        idx = cls(faiss.IndexFlatIP(8))
        idx.add_with_ids(xb, np.arange(500).astype("int64"))
        faiss.write_index(idx, str(tmp_path / f"{name}.index"))
    p1, p2 = tmp_path / "m1.index", tmp_path / "m2.index"
    assert p2.read_bytes()[:4] == b"IxM2"
    assert app.estimate_load_bytes(p1) == int(p1.stat().st_size * app.LOAD_FACTOR_DEFAULT) + app.LOAD_HEADROOM_BYTES
    assert app.estimate_load_bytes(p2) == int(p2.stat().st_size * app.LOAD_FACTOR_IDMAP2) + app.LOAD_HEADROOM_BYTES


def test_mem_available_is_int_or_none(app):
    v = app.mem_available_bytes()
    assert v is None or (isinstance(v, int) and v > 0)


def test_reload_swaps_without_drop_when_memory_is_enough(tmp_path, app, build):
    _write_index(build, tmp_path / "old.index", seed=0)
    _write_index(build, tmp_path / "new.index", seed=1)
    _point(tmp_path, "old.index", "v1")
    st = _State.make(app, tmp_path, available=500 * GB)
    assert st.reload(force=True), st.last_error
    st.releases.clear()

    _point(tmp_path, "new.index", "v2")
    assert st.reload() is True
    assert st.dropped_before_load is False and st.version == "v2" and st.ready
    assert st.releases == [(True, False)], "差し替えた後に 1 回だけ返す (検索は止めない)"


def test_reload_drops_old_first_when_memory_is_short(tmp_path, app, build):
    _write_index(build, tmp_path / "old.index", seed=0)
    _write_index(build, tmp_path / "new.index", seed=1)
    _point(tmp_path, "old.index", "v1")
    st = _State.make(app, tmp_path, available=1)
    assert st.reload(force=True), st.last_error       # 初回は旧 index が無いので捨てる物が無い
    assert st.dropped_before_load is False
    st.releases.clear()

    _point(tmp_path, "new.index", "v2")
    assert st.reload() is True
    assert st.dropped_before_load is True
    assert st.last_drop["available_bytes"] == 1 and st.last_drop["need_bytes"] > app.LOAD_HEADROOM_BYTES
    assert st.releases[0] == (False, True), "読む前に旧 index を手放し、 ready を落としている"
    assert st.ready and st.version == "v2" and st.bundle[0] is st.index
    c = TestClient(app.build_app(st))
    x = np.random.default_rng(5).standard_normal(DIM).astype("float32").tolist()
    r = c.post("/search", json={"vector": [x], "topk": 5})
    assert r.status_code == 200 and len(r.json()["ids"]) == 5 and r.json()["version"] == "v2"


def test_no_drop_when_available_is_unknown(tmp_path, app, build):
    _write_index(build, tmp_path / "old.index", seed=0)
    shutil.copy(tmp_path / "old.index", tmp_path / "new.index")
    _point(tmp_path, "old.index", "v1")
    st = _State.make(app, tmp_path, available=None)
    assert st.reload(force=True)
    _point(tmp_path, "new.index", "v2")
    assert st.reload() is True and st.dropped_before_load is False and st.version == "v2"


def test_load_failure_after_drop_keeps_old_version_and_returns_503(tmp_path, app, build):
    _write_index(build, tmp_path / "old.index", seed=0)
    _point(tmp_path, "old.index", "v1")
    st = _State.make(app, tmp_path, available=1)
    assert st.reload(force=True)

    (tmp_path / "broken.index").write_bytes(b"IxMp" + b"\0" * 64)
    _point(tmp_path, "broken.index", "v2")
    assert st.reload() is False
    assert st.dropped_before_load is True and st.ready is False and st.index is None
    assert st.version == "v1", "版を進めない = 次の tick が「版が違う」として読み直す"
    assert "index load failed" in (st.last_error or "")
    c = TestClient(app.build_app(st))
    x = [0.1] * DIM
    assert c.post("/search", json={"vector": [x], "topk": 5}).status_code == 503
    assert c.get("/version").json()["ready"] is False

    _write_index(build, tmp_path / "fixed.index", seed=2)
    _point(tmp_path, "fixed.index", "v3")
    assert st.reload() is True and st.ready and st.version == "v3"
    assert c.post("/search", json={"vector": [x], "topk": 5}).status_code == 200
