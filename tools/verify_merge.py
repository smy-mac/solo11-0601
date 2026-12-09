#!/usr/bin/env python3
"""Local acceptance for the node-merge operation.

Runs, in order, against the repository sources:

1. the merge regression module under ``unittest discover``-style invocation
   (semantics, pins, barriers, atomic capacity, the full drill once and both
   SIGKILL recovery points);
2. the online drill: one warmup plus three formal rounds, each in an
   independent directory and a fresh service process, executing the exact
   58163-seed mixed load and merge sequence with the controlled pause;
   per-round foreground-reply / barrier-release ordering is recorded;
3. the two independent-directory SIGKILL replays (before merge durability and
   after durable commit before reply) with restart verification, an extra
   ordinary edit and a second restart read-back;
4. the 8192-identity and 32768-interval whole-batch rejection checks.

Writes a JSON report (default /tmp/merge-acceptance-report.json) and exits
nonzero unless every phase holds. All databases and temporary files live
under the work directory (default a fresh /tmp/merge-accept-* directory).
"""
import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests import merge_scenario as ms  # noqa: E402
from tests.processes import choose_transport  # noqa: E402
from tests.workload import make_plan, canonical  # noqa: E402


def read_setting(filename):
    try:
        return Path(filename).read_text().strip()
    except OSError:
        return 'unknown'


def environment():
    import sqlite3
    return dict(
        role='merge acceptance drill',
        machine=platform.node() or 'unknown',
        architecture=platform.machine() or 'unknown',
        service_platform=sys.platform,
        kernel=platform.release(),
        python=platform.python_version(),
        sqlite=sqlite3.sqlite_version,
        cpu_max=read_setting('/sys/fs/cgroup/cpu.max'),
        memory_max=read_setting('/sys/fs/cgroup/memory.max'),
        pids_max=read_setting('/sys/fs/cgroup/pids.max'),
        pids_current=read_setting('/sys/fs/cgroup/pids.current'),
        memory_current=read_setting('/sys/fs/cgroup/memory.current'),
        transport=choose_transport(),
        target_limits=dict(cpu_max='200000 100000', memory_max='2147483648', pids_max='128'),
    )


def run_unittest_gate(report):
    command = [sys.executable, '-B', '-m', 'unittest', 'tests.test_merge', '-v']
    start = time.monotonic_ns()
    result = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, timeout=420)
    duration_ns = time.monotonic_ns() - start
    stdout = result.stdout.decode('utf-8', 'backslashreplace')
    stderr = result.stderr.decode('utf-8', 'backslashreplace')
    report['unit_gate'] = dict(command=command, exit_code=result.returncode,
                               duration_ns=duration_ns,
                               stdout_tail=stdout[-4000:], stderr_tail=stderr[-8000:])
    return result.returncode == 0


def brief_round(record):
    order = record.get('ordering', {})
    return (f"round {record['round']}: pid={record.get('service_pid')} "
            f"rss={record.get('service_rss_kib')}KiB "
            f"mixed_counts={record.get('workload_counts')} "
            f"barrier->release={order.get('barrier_to_release_ms', 0):.0f}ms "
            f"release->reply={order.get('release_to_merge_reply_ms', 0):.1f}ms "
            f"reclaimed={record.get('reclaimed')} "
            f"final=v{record['final_status']['version']}/"
            f"ids={record['final_status']['identities']}/"
            f"intervals={record['final_status']['intervals']} "
            f"duration={record['duration_ns'] / 1e9:.2f}s exit={record.get('service_exit_code')}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', default='/tmp/merge-acceptance-report.json')
    parser.add_argument('--workdir', default=None)
    parser.add_argument('--skip-unit-gate', action='store_true')
    args = parser.parse_args()

    workdir = Path(args.workdir) if args.workdir else Path(
        tempfile.mkdtemp(prefix='merge-accept-', dir='/tmp'))
    workdir.mkdir(parents=True, exist_ok=True)
    report = dict(kind='snapshot-merge-acceptance-v1', started_ns=time.time_ns(),
                  command=['python3', '-B', 'tools/verify_merge.py'],
                  workdir=str(workdir), environment=environment(),
                  plan_sha256=hashlib.sha256(canonical(make_plan())).hexdigest(),
                  drill_rounds=[], crash=[], capacity=None, unit_gate=None,
                  failures=[])
    logs = []
    plan = make_plan()
    transport = report['environment']['transport']
    print(f'[merge-accept] workdir={workdir} transport={transport} '
          f'limits cpu={report["environment"]["cpu_max"]} '
          f'mem={report["environment"]["memory_max"]} pids={report["environment"]["pids_max"]}',
          flush=True)

    if not args.skip_unit_gate:
        print('[merge-accept] running tests.test_merge regression gate ...', flush=True)
        try:
            ok_gate = run_unittest_gate(report)
        except Exception as exc:
            ok_gate = False
            report['unit_gate'] = dict(exception=traceback.format_exc())
        print(f'[merge-accept] unit gate passed={ok_gate}', flush=True)
        if not ok_gate:
            report['failures'].append('unit regression gate failed')

    for index in range(4):
        label = 'warmup' if index == 0 else f'formal-{index}'
        print(f'[merge-accept] drill round {index} ({label}) ...', flush=True)
        try:
            record = ms.run_merge_drill(workdir / f'drill-{index}' / 'db', plan,
                                        transport, logs, index)
            record['label'] = label
            report['drill_rounds'].append(record)
            print('[merge-accept] ' + brief_round(record), flush=True)
            for line in record['trace']:
                if any(key in line for key in ('barrier_merge_plan', 'waves_done',
                                               'barrier_released', 'merge_reply',
                                               'collect_drained', 'final_status')):
                    print('    ' + line, flush=True)
        except Exception:
            failure = dict(phase=f'drill-{index}', label=label,
                           traceback=traceback.format_exc())
            report['failures'].append(failure)
            print(f'[merge-accept] drill round {index} FAILED\n{failure["traceback"]}',
                  flush=True)
            break  # later rounds share the same code path; report the first failure

    for case in ('plan', 'commit'):
        print(f'[merge-accept] SIGKILL replay case={case} ...', flush=True)
        try:
            summary = ms.run_crash_case(case, workdir / 'crash', plan, transport, logs)
            report['crash'].append(summary)
            print(f'[merge-accept] crash-{case} PASS kill={summary["kill_code"]} '
                  f'edit=v{summary["after_edit_version"]} '
                  f'readback=v{summary["final_readback"]["version"]}', flush=True)
        except Exception:
            failure = dict(phase=f'crash-{case}', traceback=traceback.format_exc())
            report['failures'].append(failure)
            print(f'[merge-accept] crash-{case} FAILED\n{failure["traceback"]}', flush=True)

    print('[merge-accept] capacity atomic rejection checks ...', flush=True)
    try:
        report['capacity'] = ms.run_capacity_checks(workdir / 'capacity', transport, logs)
        print('[merge-accept] capacity PASS '
              + ', '.join(f'{k}={v["rejected"]["code"]}' for k, v in report['capacity'].items()),
              flush=True)
    except Exception:
        report['failures'].append(dict(phase='capacity', traceback=traceback.format_exc()))
        print(f'[merge-accept] capacity FAILED\n{traceback.format_exc()}', flush=True)

    report['subprocess_logs'] = logs
    report['finished_ns'] = time.time_ns()
    report['passed'] = not report['failures'] and len(report['drill_rounds']) == 4 and \
        len(report['crash']) == 2 and report['capacity'] is not None and \
        (report['unit_gate'] is None or report['unit_gate'].get('exit_code') == 0)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=True, allow_nan=False, indent=2,
                                 default=str), encoding='utf-8')
    print(f'[merge-accept] report={output} passed={report["passed"]} '
          f'failures={len(report["failures"])}', flush=True)
    if not report['passed']:
        for failure in report['failures']:
            print('FAILURE:', failure.get('phase'), str(failure.get('traceback', ''))[-1200:],
                  flush=True)
        return 1
    print('[merge-accept] ALL ACCEPTANCE CHECKS PASSED', flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
