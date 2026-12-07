"""本番で直したときに書いた、 プラグインを直接 import して走らせるテスト。

2026-12-03〜04 に Pipeline (nas) の上で直接直して、 そのとき /root/<名前>-20261204/ に
置いたテストをそのまま持ってきた (直しは plugins に取りこみ済み)。 どれも
`python test_xxx.py` でも走り、 偽の DB / 偽の MinIO / 偽の HTTP だけを使う
(test_fileno_dedup.py の --real-db / --real-jobs だけは本物の DB を SELECT で読む)。

  - test_fileno_dedup.py  : image-pull の採番の衝突 (file_no_fix) と tick 内の同じ URL (tick_dedup)
  - test_raw_async.py     : image-pull の raw 保存を常駐スレッドに預ける (raw_async)
  - test_dl_procs.py      : image-pull の取得を子プロセスに出す (dl_procs)
  - test_embed_enqueue_batch.py : image-hash-extract の image-embed への受け渡しをまとめる

image-pull の 3 本は本物の Pillow / mariadb と POSIX (select・/dev/shm・子プロセス) が要る。
無い環境 (Windows の .venv など) では集めない。 子プロセスは `python -I` で起きるので、
`pipeline` パッケージが import できる環境 (pip install -e . か .pth) で走らせること。
"""

from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path

_HERE = Path(__file__).resolve().parent
_PLUGINS = _HERE.parents[1] / "plugins"
_IMGPULL = _PLUGINS / "paprika_image_pull"
_IMGHASH = _PLUGINS / "image_hash_extract"

collect_ignore: list[str] = []

_imgpull_ok = (
    os.name == "posix"
    and (_IMGPULL / "image_main.py").exists()
    and all(importlib.util.find_spec(m) is not None for m in ("PIL", "mariadb"))
)
if not _imgpull_ok:
    collect_ignore += ["test_fileno_dedup.py", "test_raw_async.py", "test_dl_procs.py"]
if not (_IMGHASH / "production_main.py").exists():
    collect_ignore += ["test_embed_enqueue_batch.py"]

for _d in (_HERE, _IMGHASH, _IMGPULL):
    if _d.exists() and str(_d) not in sys.path:
        sys.path.insert(0, str(_d))
