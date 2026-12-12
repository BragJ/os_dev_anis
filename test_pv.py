#!/usr/bin/env python
"""Step 1: read-only EPICS PV connectivity check for ANIS.

The EPICS environment from ``/data/dev_anis/epics.env`` is applied inside this
process before ``epics`` is imported, so the script also works when started as
a non-interactive subprocess that never sourced ``~/.bashrc``.

Strictly read-only: PV access is limited to ``epics.PV(..., auto_monitor=True)``,
``.get()`` and ``.add_callback()``.  A static audit plus a runtime tripwire
verify that no put/caput call exists or is ever attempted.
"""

import argparse
import ast
import glob
import os
import time

from epics_env import LOADED_ENV, ReadOnlyPVClient, epics

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
EPICS_CA_ADDR_LIST = os.environ["EPICS_CA_ADDR_LIST"]
EPICS_CA_AUTO_ADDR_LIST = os.environ["EPICS_CA_AUTO_ADDR_LIST"]
PYEPICS_LIBCA = LOADED_ENV["PYEPICS_LIBCA"]

PV_LIST = [
    ("屏蔽门", "EXP_IB1_HC:PPS:ANIS_INDOOR:SW:bi"),
    ("中子开关开启脉冲", "EXP_TB_SH:Shtr11:SHTR_ON:SW:bi"),
    ("中子开关关闭脉冲", "EXP_TB_SH:Shtr11:SHTRRSH_OFF:SW:bi"),
    ("磁铁电源状态 (BPS01)", "EXP_IB1_ANIS:PSC:BPS01:PwrSt:StaStp"),
    ("流控 Run 号", "EXP_IB1_ANIS:SOFT:run_no"),
    ("流控状态", "EXP_IB1_ANIS:SOFT:ctrl_stat"),
    ("课题编号", "EXP_IB1_ANIS:SOFT:proposal_id"),
    ("用户 ID", "EXP_IB1_ANIS:SOFT:user_id"),
    ("样品标识", "EXP_IB1_ANIS:SOFT:exp_desc"),
    ("束斑尺寸", "EXP_IB1_ANIS:SOFT:beamsize"),
    ("流控开始时间", "EXP_IB1_ANIS:SOFT:runstarttime"),
    ("流控结束时间", "EXP_IB1_ANIS:SOFT:runendtime"),
    ("流控 runtime", "EXP_IB1_ANIS:SOFT:runtime"),
    ("流控 beamtime", "EXP_IB1_ANIS:SOFT:beamtime"),
    ("综合工况串", "EXP_IB1_ANIS:proton:gongkuang1:ai"),
    ("打靶功率", "EXP_TB_HC:WR:PBMonitor:ProtonPower3"),
    ("A 路实时通量率", "EXP_IB1_ANIS:proton:CalcA:ai"),
    ("B 路实时通量率", "EXP_IB1_ANIS:proton:CalcB:ai"),
    ("C 路实时通量率", "EXP_IB1_ANIS:proton:CalcC:ai"),
    ("A 路积分中子注量", "EXP_IB1_ANIS:proton:CalcTotalA:ai"),
    ("B 路积分中子注量", "EXP_IB1_ANIS:proton:CalcTotalB:ai"),
    ("C 路积分中子注量", "EXP_IB1_ANIS:proton:CalcTotalC:ai"),
]

PUT_NAMES = {"put", "caput", "ca_put", "ca_array_put", "ca_array_put_callback"}
RUNTIME_PUT_ATTEMPTS = []


def audit_project_source():
    """AST-scan the project's Python files for put/caput calls or imports."""
    findings = []
    for path in sorted(glob.glob(os.path.join(PROJECT_DIR, "*.py"))):
        try:
            with open(path, encoding="utf-8") as handle:
                tree = ast.parse(handle.read(), filename=path)
        except (OSError, SyntaxError) as exc:
            findings.append("%s: cannot parse (%s)" % (path, exc))
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                func = node.func
                if isinstance(func, ast.Attribute):
                    name = func.attr
                else:
                    name = getattr(func, "id", None)
                if name in PUT_NAMES:
                    findings.append("%s:%d calls %s()" % (path, node.lineno, name))
            elif isinstance(node, ast.ImportFrom):
                for alias in node.names:
                    if alias.name in PUT_NAMES:
                        findings.append("%s:%d imports %s" % (path, node.lineno, alias.name))
    return findings


def _blocked_put(*args, **kwargs):
    RUNTIME_PUT_ATTEMPTS.append(args[1:] or kwargs)
    raise RuntimeError("read-only guard blocked a put/caput call")


def install_readonly_guard():
    """Replace write entry points with a tripwire before PVs are used."""
    for owner, attr in ((epics, "caput"), (epics.ca, "put"), (epics.ca, "ca_put")):
        if hasattr(owner, attr):
            setattr(owner, attr, _blocked_put)
    epics.PV.put = _blocked_put


def wait_connected(pvs, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if all(pv.connected for pv in pvs):
            return True
        time.sleep(0.1)
    return all(pv.connected for pv in pvs)


def read_pv(pv):
    raw = pv.get(timeout=2.0)
    try:
        text = pv.get(as_string=True, timeout=2.0)
    except Exception:  # noqa: BLE001 - as_string is best effort
        text = None
    if isinstance(text, bytes):
        text = text.decode("utf-8", "replace")
    return raw, text


def main():
    parser = argparse.ArgumentParser(description="Read-only EPICS PV check")
    parser.add_argument("--timeout", type=float, default=10.0,
                        help="seconds to wait for PV connections (default: 10)")
    args = parser.parse_args()

    install_readonly_guard()
    epics.ca.initialize_libca()

    print("EPICS_BASE              = %s" % os.environ["EPICS_BASE"])
    print("EPICS_HOST_ARCH         = %s" % os.environ["EPICS_HOST_ARCH"])
    print("LD_LIBRARY_PATH[0]      = %s"
          % os.environ["LD_LIBRARY_PATH"].split(os.pathsep)[0])
    print("PYEPICS_LIBCA           = %s" % epics.ca.find_libca())
    print("CA version              = %s" % epics.ca.libca.ca_version().decode())
    print("EPICS_CA_ADDR_LIST      = %s" % EPICS_CA_ADDR_LIST)
    print("EPICS_CA_AUTO_ADDR_LIST = %s" % EPICS_CA_AUTO_ADDR_LIST)
    print("pyepics                 = %s" % epics.__version__)
    print("PV count                = %d" % len(PV_LIST))
    print("-" * 96)

    records = [(label, name, ReadOnlyPVClient(name))
               for label, name in PV_LIST]
    all_connected = wait_connected([rec[2] for rec in records], args.timeout)

    ok_count = 0
    failures = []
    for label, name, pv in records:
        raw = text = None
        error = None
        if pv.connected:
            try:
                raw, text = read_pv(pv)
            except Exception as exc:  # noqa: BLE001 - report, never raise per PV
                error = repr(exc)
        else:
            error = "not connected"

        has_value = pv.connected and error is None and raw is not None
        if has_value:
            ok_count += 1
        else:
            failures.append("(%s) %s: %s" % (label, name, error or "no value"))

        print("[%s] %-6s %s" % ("OK  " if has_value else "FAIL", label, name))
        print("         connected=%-5s value=%r text=%r%s"
              % (pv.connected, raw, text,
                 "" if error is None else " error=%s" % error))

    print("-" * 96)
    print("connected/readable %d/%d (waited %.1fs%s)"
          % (ok_count, len(records), args.timeout,
             "" if all_connected else ", timed out"))
    for failure in failures:
        print("  FAILED %s" % failure)

    findings = audit_project_source()
    print("read-only audit: static findings=%d, runtime put/caput attempts=%d"
          % (len(findings), len(RUNTIME_PUT_ATTEMPTS)))
    for finding in findings:
        print("  STATIC %s" % finding)

    epics.ca.flush_io()
    epics.ca.clear_cache()
    read_only_ok = not findings and not RUNTIME_PUT_ATTEMPTS
    return 0 if ok_count == len(records) and read_only_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
