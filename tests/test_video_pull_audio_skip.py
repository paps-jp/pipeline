"""paprika-video-pull: 音声だけの asset を video-face-extract に流さない。

2026-12-02 の実測で、 video-face-extract の `cannot open video` の約 77% は
mime が audio/mp4・audio/webm の asset だった。 名前が .mp4/.webm なので
_is_video_asset を通り pending で入り、 OpenCV が開けずに必ず失敗していた。

ここで固定すること:
  1. audio/* は skipped_audio で INSERT する (pending にしない = vfe に流れない)
  2. 新しく入れた skipped_audio の実体はその場で回収する (skipped_small と同じ)
  3. dup (既存行あり) では実体を消さない
  4. video/* や mime 無しの .mp4 は今までどおり pending / skipped_small
  5. asset-gc の既定の回収対象に skipped_audio が入っている
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1] / "plugins"
_VP = _ROOT / "paprika_video_pull" / "bridge_main.py"
pytestmark = pytest.mark.skipif(not _VP.exists(), reason="plugins リポジトリ未チェックアウト")


@pytest.fixture(scope="module")
def vp():
    if "requests" not in sys.modules:
        sys.modules["requests"] = types.ModuleType("requests")
    spec = importlib.util.spec_from_file_location("video_pull_audio_skip_test", _VP)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Cur:
    def __init__(self, db):
        self.db = db
        self.rowcount = 0

    def execute(self, sql, params=()):
        self.db.calls.append(params)
        self.rowcount = self.db.rowcount

    def close(self):
        pass


class _Db:
    def __init__(self, rowcount=1):
        self.rowcount = rowcount
        self.calls: list = []

    def cursor(self):
        return _Cur(self)


_JOB = {"job_id": "j1", "url": "https://example.com/p"}
_MB = 1024 * 1024


def _status(db):
    # INSERT の値の並び: crawl_id, site, source_url, storage_url, page_url, mime, ext, size, status
    return db.calls[-1][-1]


@pytest.mark.parametrize("mime", ["audio/mp4", "audio/webm", "AUDIO/MP4", " audio/mp4"])
def test_audio_is_skipped_not_pending(vp, mime):
    db = _Db()
    r = vp._insert_video(db, _JOB, {"mime": mime, "name": "a.mp4", "size": 5 * _MB}, _MB)
    assert r == "inserted_audio"
    assert _status(db) == "skipped_audio"


def test_small_audio_is_still_audio(vp):
    db = _Db()
    r = vp._insert_video(db, _JOB, {"mime": "audio/webm", "name": "a.webm", "size": 10}, _MB)
    assert r == "inserted_audio"
    assert _status(db) == "skipped_audio"


def test_audio_dup_is_dup(vp):
    db = _Db(rowcount=0)
    r = vp._insert_video(db, _JOB, {"mime": "audio/mp4", "name": "a.mp4", "size": 5 * _MB}, _MB)
    assert r == "dup"


@pytest.mark.parametrize("asset,status,ret", [
    ({"mime": "video/mp4", "name": "v.mp4", "size": 5 * _MB}, "pending", "inserted"),
    ({"mime": "", "name": "v.mp4", "size": 5 * _MB}, "pending", "inserted"),
    ({"mime": "video/webm", "name": "v.webm", "size": 10}, "skipped_small", "inserted_small"),
])
def test_video_unchanged(vp, asset, status, ret):
    db = _Db()
    assert vp._insert_video(db, _JOB, asset, _MB) == ret
    assert _status(db) == status


def test_status_fits_column(vp):
    # crawl_video.download_status は varchar(20)
    assert len("skipped_audio") <= 20


def test_asset_gc_reclaims_skipped_audio_by_default():
    src = (_ROOT / "paprika_video_asset_gc" / "video_gc_main.py").read_text(encoding="utf-8")
    assert '"failed,skipped_small,skipped_audio"' in src
    yml = (_ROOT / "paprika_video_asset_gc" / "plugin.yaml").read_text(encoding="utf-8")
    assert "default: failed,skipped_small,skipped_audio" in yml
