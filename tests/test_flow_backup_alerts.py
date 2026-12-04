"""Flow 赤ボックスのバックアップ成否 (2026-12-05)。

なぜ: 12-01〜12-03 に MariaDB の増分が 3 回続けて失敗したが journal に残るだけで誰にも
見えず、たまたま見つけた。 Zabbix には送り先が 1 つも無い。

仕組み:
  backup-stamp (各 unit の ExecStopPost)  → /var/lib/backup-status/<名前>.last / .ok
  backup-status-collect (nas、10 分おき)  → /var/lib/pipeline/backup-status.json
  flow._backup_judge                       → 赤い枠の行

守る性質:
  - 前回の実行が失敗した unit は crit。次に成功するまで出し続ける
  - 最後の成功が規則の上限より古ければ crit。MariaDB は増分と全体のどちらかの成功で足りる
    (日曜は増分が無い)。全体だけの規則は 8 日 + 6 時間
  - 失敗で出ている unit の規則には、古さの行を重ねない
  - ホストが読めない・集める役が止まった・記録が無いは warn
  - ファイルが無ければ未配備として何も出さない
  - 平常 (全部成功・新しい) なら何も出さない
"""

from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from pipeline.api import flow

_NOW = 1_796_500_000.0
_H = 3600.0

_OPS = Path(__file__).resolve().parents[1] / "plugins" / ".ops" / "host-files"
_COLLECT = _OPS / "usr" / "local" / "sbin" / "backup-status-collect"
_STAMP = _OPS / "usr" / "local" / "sbin" / "backup-stamp"


def _u(result="success", run_h=2.0, ok_h: float | None = 2.0, exit_="0"):
    return {"result": result, "exit": exit_, "run_at": _NOW - run_h * _H,
            "ok_at": None if ok_h is None else _NOW - ok_h * _H}


def _doc(nas=None, db=None, gen_age=60.0, db_ok=True):
    nas_units = {"backup-faiss": _u(), "backup-page-keywords": _u(),
                 "hotline-backup-pull": _u()}
    db_units = {"backup-mariadb-inc": _u(), "backup-mariadb-full": _u(run_h=50, ok_h=50)}
    nas_units.update(nas or {})
    db_units.update(db or {})
    return {"generated_at": _NOW - gen_age,
            "hosts": {"nas": {"ok": True, "units": nas_units},
                      ".20": ({"ok": True, "units": db_units} if db_ok
                              else {"ok": False, "error": "ssh: timed out", "units": {}})}}


def _names(alerts):
    return sorted((a["name"], a["severity"]) for a in alerts)


def test_all_fresh_is_quiet():
    assert flow._backup_judge(_doc(), _NOW) == []


def test_missing_file_is_quiet():
    assert flow._backup_judge(None, _NOW) == []


def test_failed_unit_is_crit_until_next_success():
    alerts = flow._backup_judge(
        _doc(db={"backup-mariadb-inc": _u(result="exit-code", exit_="1", run_h=1, ok_h=25)}), _NOW)
    assert _names(alerts) == [("backup-mariadb-inc", "crit")]
    a = alerts[0]
    assert a["kind"] == "backup" and a["endpoint"] == ".20"
    assert "exit-code" in a["error"] and "最後の成功" in a["error"]


def test_failure_does_not_also_raise_staleness():
    # 3 日失敗が続いた: 失敗の行だけで、 mariadb の古さの行は重ねない
    alerts = flow._backup_judge(
        _doc(db={"backup-mariadb-inc": _u(result="exit-code", exit_="1", run_h=1, ok_h=72)}), _NOW)
    assert _names(alerts) == [("backup-mariadb-inc", "crit")]


def test_sunday_gap_is_covered_by_full():
    # 日曜: 増分は土曜 (26h 前)、 全体が今朝成功 → 静か
    doc = _doc(db={"backup-mariadb-inc": _u(run_h=26, ok_h=26),
                   "backup-mariadb-full": _u(run_h=1, ok_h=1)})
    assert flow._backup_judge(doc, _NOW) == []


def test_mariadb_stale_when_nothing_succeeded_for_30h():
    doc = _doc(db={"backup-mariadb-inc": _u(run_h=31, ok_h=31)})
    alerts = flow._backup_judge(doc, _NOW)
    assert _names(alerts) == [("mariadb", "crit")]
    assert "31 時間" in alerts[0]["error"]


def test_full_older_than_8_days():
    doc = _doc(db={"backup-mariadb-full": _u(run_h=8 * 24 + 7, ok_h=8 * 24 + 7)})
    assert _names(flow._backup_judge(doc, _NOW)) == [("mariadb-full", "crit")]


def test_daily_backup_stale_after_26h():
    doc = _doc(nas={"backup-faiss": _u(run_h=27, ok_h=27)})
    assert _names(flow._backup_judge(doc, _NOW)) == [("faiss", "crit")]
    doc = _doc(nas={"backup-faiss": _u(run_h=25, ok_h=25)})
    assert flow._backup_judge(doc, _NOW) == []


def test_unreadable_host_is_warn_and_not_judged():
    alerts = flow._backup_judge(_doc(db_ok=False), _NOW)
    assert _names(alerts) == [("backup-status:.20", "warn")]


def test_collector_stopped_is_warn():
    alerts = flow._backup_judge(_doc(gen_age=2 * _H), _NOW)
    assert ("backup-status", "warn") in _names(alerts)


def test_no_record_and_no_success_are_warn():
    doc = _doc()
    del doc["hosts"]["nas"]["units"]["hotline-backup-pull"]
    doc["hosts"]["nas"]["units"]["backup-faiss"] = _u(result=None, ok_h=None)
    doc["hosts"]["nas"]["units"]["backup-faiss"]["result"] = None
    assert _names(flow._backup_judge(doc, _NOW)) == [("faiss", "warn"), ("hotline", "warn")]


def test_backup_alerts_reads_file_and_caches(tmp_path, monkeypatch):
    p = tmp_path / "backup-status.json"
    monkeypatch.setenv("PAPRIKA_FLOW_BACKUP_STATUS", str(p))
    monkeypatch.setitem(flow._backup_cache, "ts", 0.0)
    assert flow._backup_alerts() == []          # 無い = 未配備
    monkeypatch.setitem(flow._backup_cache, "ts", 0.0)
    p.write_text("{broken", encoding="utf-8")
    assert _names(flow._backup_alerts()) == [("backup-status", "warn")]
    # TTL の間は読み直さない
    p.write_text(json.dumps(_doc()), encoding="utf-8")
    assert _names(flow._backup_alerts()) == [("backup-status", "warn")]


# ── 集める役と印を書く役 (.ops/host-files) ──

@pytest.fixture(scope="module")
def collect():
    if not _COLLECT.exists():
        pytest.skip("plugins リポジトリ未チェックアウト")
    from importlib.machinery import SourceFileLoader
    loader = SourceFileLoader("backup_status_collect_test", str(_COLLECT))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def test_collect_parse(collect):
    units = collect.parse([
        "backup-faiss.last success 0 1796417024",
        "backup-faiss.ok 1796417024",
        "backup-mariadb-inc.last exit-code 1 1796400000",
        "backup-mariadb-inc.ok 1796300000",
        "junk",
        "x.ok notanumber",
    ])
    assert units["backup-faiss"] == {"result": "success", "exit": "0",
                                     "run_at": 1796417024, "ok_at": 1796417024}
    assert units["backup-mariadb-inc"]["result"] == "exit-code"
    assert units["backup-mariadb-inc"]["ok_at"] == 1796300000
    # 収集結果がそのまま判定に乗る
    doc = {"generated_at": 1796417100, "hosts": {"nas": {"ok": True, "units": units}}}
    names = _names(flow._backup_judge(doc, 1796417100.0))
    assert ("backup-mariadb-inc", "crit") in names


@pytest.mark.skipif(not _STAMP.exists() or not shutil.which("sh"), reason="sh か plugins が無い")
def test_stamp_writes_last_always_and_ok_only_on_success(tmp_path):
    def run(result, status):
        subprocess.run(["sh", str(_STAMP), "backup-x"], check=True,
                       env={"PATH": __import__("os").environ["PATH"],
                            "BACKUP_STATUS_DIR": str(tmp_path),
                            "SERVICE_RESULT": result, "EXIT_STATUS": status})

    run("success", "0")
    ok1 = (tmp_path / "backup-x.ok").read_text().strip()
    assert (tmp_path / "backup-x.last").read_text().split()[:2] == ["success", "0"]
    run("exit-code", "1")
    assert (tmp_path / "backup-x.last").read_text().split()[:2] == ["exit-code", "1"]
    assert (tmp_path / "backup-x.ok").read_text().strip() == ok1   # 失敗では動かさない
    assert not list(tmp_path.glob(".*.tmp"))
