#!/usr/bin/env python3
"""Offline acceptance regression for explicit edge-slot reuse.

Runs the deterministic five-connection choreography from the task with one
warmup and three formal rounds on independent data directories, enforces the
SQLite file high-water budgets and identity/interval caps per boundary, checks
the all-live batch rejection, and replays the version-130 commit under SIGKILL
at the pre-durability and post-durability/pre-reply boundaries.

Usage:
    python3 -B tools/verify_reuse.py [--workdir DIR] [--rounds 3]
        [--skip-unittests]

Progress goes to stderr; the final JSON report goes to stdout and is also
written to ``<workdir>/report.json``. Exits non-zero on any failed check.
"""
import argparse
import hashlib
import json
import platform
import sqlite3
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests import reuse_scenario as rs  # noqa: E402
from tests.processes import choose_transport  # noqa: E402
from snapshot_adjacency_store.store import IDENTITIES, INTERVALS  # noqa: E402

CGROUP = Path('/sys/fs/cgroup')
REQUIRED_CONSTRAINTS = {
    'cpu.max': '200000 100000',        # 2 CPUs
    'memory.max': '2147483648',        # 2048 MiB
    'pids.max': '128',                 # 128 PID/task limit
}


def read_cgroup(name):
    try:
        return (CGROUP / name).read_text().strip()
    except OSError:
        return None


def environment(transport):
    values = {name: read_cgroup(name) for name in REQUIRED_CONSTRAINTS}
    return {
        'platform': platform.platform(),
        'machine': platform.machine(),
        'python': platform.python_version(),
        'sqlite': sqlite3.sqlite_version,
        'transport': transport,
        'cgroup': values,
        'cgroup_current': {name: read_cgroup(name.replace('.max', '.current'))
                           for name in ('memory.max', 'pids.max')},
        'required_constraints': REQUIRED_CONSTRAINTS,
        'constraints_match': all(values[name] == expected
                                 for name, expected in REQUIRED_CONSTRAINTS.items()),
    }


def run_round(index, label, base, transport, logs):
    round_dir = Path(base) / label
    round_dir.mkdir(parents=True, exist_ok=True)
    scenario_root = round_dir / 'scenario'
    capacity_root = round_dir / 'capacity'

    scenario_meter = rs.FileMeter(scenario_root).start()
    started = time.monotonic_ns()
    try:
        scenario = rs.run_five_connection_scenario(
            scenario_root, meter=scenario_meter, transport=transport, log=logs)
    finally:
        scenario_files = scenario_meter.stop()

    capacity_meter = rs.FileMeter(capacity_root).start()
    try:
        capacity = rs.run_capacity_rejection(
            capacity_root, meter=capacity_meter, transport=transport, log=logs)
    finally:
        capacity_files = capacity_meter.stop()

    if not scenario_files['within_budget']:
        raise AssertionError(f'{label} scenario file HWM over budget: {scenario_files["hwm"]}')
    if not capacity_files['within_budget']:
        raise AssertionError(f'{label} capacity file HWM over budget: {capacity_files["hwm"]}')
    return {
        'index': index, 'label': label, 'root': str(round_dir),
        'wall_ns': time.monotonic_ns() - started,
        'scenario': scenario, 'scenario_files': scenario_files,
        'capacity': capacity, 'capacity_files': capacity_files,
    }


def run_crash_case(base, phase, transport, logs):
    root = Path(base) / f'crash-{phase}'
    meter = rs.FileMeter(root).start()
    try:
        report = rs.run_crash_replay(root, phase, meter=meter, transport=transport, log=logs)
    finally:
        files = meter.stop()
    if not files['within_budget']:
        raise AssertionError(f'crash {phase} file HWM over budget: {files["hwm"]}')
    report['files'] = files
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workdir', default=None, help='independent data/report directory')
    parser.add_argument('--rounds', type=int, default=3, help='formal runs after one warmup')
    parser.add_argument('--skip-unittests', action='store_true',
                        help='do not run the full unittest discover suite first')
    args = parser.parse_args()

    workdir = Path(args.workdir) if args.workdir else Path(tempfile.mkdtemp(prefix='reuse-verify-'))
    workdir.mkdir(parents=True, exist_ok=True)
    logs = []
    transport = choose_transport()
    report = {
        'kind': 'snapshot-adjacency-reuse-regression-v1',
        'command': ['python3', '-B', 'tools/verify_reuse.py'],
        'input_sha256': hashlib.sha256(rs.canonical_input()).hexdigest(),
        'fixed_input': {'chain_edges': 8192, 'batch': 64, 'versions': {
            'baseline': 128, 'low3_delete': 129, 'reuse_130': 130,
            't1_commit': 131, 't3_reuse': 132}, 'connections': 5,
            'randomness': 'none'},
        'budgets_bytes': rs.PAGE_BUDGETS,
        'caps': {'registered_identities': IDENTITIES,
                 'logical_intervals': INTERVALS},
        'environment': environment(transport),
        'warmup': None, 'formal_rounds': [], 'crash_replays': [],
        'subprocess_logs': logs, 'passed': False,
    }
    code = 0
    try:
        if not args.skip_unittests:
            print('[verify-reuse] running full unittest discover ...', file=sys.stderr, flush=True)
            proc = subprocess.run(
                [sys.executable, '-B', '-m', 'unittest', 'discover', '-v'],
                cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=420)
            output = proc.stdout.decode('utf-8', 'backslashreplace')
            report['unittest'] = {'exit_code': proc.returncode,
                                 'tail': output[-12000:]}
            print(output[-2000:], file=sys.stderr, flush=True)
            if proc.returncode != 0:
                raise RuntimeError('full unittest discover failed')

        print(f'[verify-reuse] workdir={workdir} transport={transport} '
              f'constraints_match={report["environment"]["constraints_match"]}',
              file=sys.stderr, flush=True)

        print('[verify-reuse] warmup round ...', file=sys.stderr, flush=True)
        report['warmup'] = run_round(0, 'warmup', workdir, transport, logs)
        print('[verify-reuse] warmup passed', file=sys.stderr, flush=True)

        for index in range(1, args.rounds + 1):
            round_record = run_round(index, f'formal-{index}', workdir, transport, logs)
            report['formal_rounds'].append(round_record)
            hwm = round_record['scenario_files']['hwm']
            print(f'[verify-reuse] formal {index}/{args.rounds} passed '
                  f't3={round_record["scenario"]["t3_outcome"]} hwm={hwm} '
                  f'scenario_ms={round_record["scenario"]["elapsed_ns"] / 1e6:.0f}',
                  file=sys.stderr, flush=True)

        for phase in ('commit_forward', 'after_commit'):
            print(f'[verify-reuse] crash replay: {phase} ...', file=sys.stderr, flush=True)
            crash = run_crash_case(workdir, phase, transport, logs)
            report['crash_replays'].append(crash)
            print(f'[verify-reuse] crash {phase} passed '
                  f'recovered_v={crash["recovered_status"]["version"]}', file=sys.stderr, flush=True)

        # Cross-round acceptance: every formal round must reach the same state.
        formal = report['formal_rounds']
        if len(formal) != args.rounds:
            raise AssertionError('missing formal rounds')
        for round_record in formal:
            scenario = round_record['scenario']
            assert scenario['t3_outcome'] == 'v132_confirmed', scenario['t3_outcome']
            assert scenario['disk']['state'] == (132, 8192, 8191), scenario['disk']
            assert scenario['final_status']['retired'] == 3
            assert round_record['scenario_files']['within_budget']
            assert round_record['capacity_files']['within_budget']
            for boundary in round_record['scenario_files']['boundaries']:
                for name, size in boundary['sizes'].items():
                    assert size <= rs.PAGE_BUDGETS[name], (round_record['label'], boundary, name)
        assert [c['phase'] for c in report['crash_replays']] == ['commit_forward', 'after_commit']
        for crash in report['crash_replays']:
            assert crash['disk']['state'] == (131, 8192, 8192), crash['disk']
            assert crash['files']['within_budget']
        report['passed'] = True
        report['summary'] = {
            'formal_rounds': args.rounds,
            'all_rounds_pass': True,
            'all_file_hwm_within_budget': all(
                r['scenario_files']['within_budget'] and r['capacity_files']['within_budget']
                for r in report['formal_rounds'] + [report['warmup']])
                and all(c['files']['within_budget'] for c in report['crash_replays']),
            'max_scenario_hwm': {
                name: max([r['scenario_files']['hwm'][name] for r in report['formal_rounds']]
                          + [report['warmup']['scenario_files']['hwm'][name]]
                          + [c['files']['hwm'][name] for c in report['crash_replays']])
                for name in rs.FILE_NAMES},
            'versions': {'baseline': 128, 'v129': 129, 'v130': 130, 'v131': 131, 'v132': 132,
                         'crash_final': 131},
        }
        print('[verify-reuse] ALL CHECKS PASSED', file=sys.stderr, flush=True)
    except Exception:
        code = 1
        report['passed'] = False
        report['failure'] = traceback.format_exc()
        print(report['failure'], file=sys.stderr, flush=True)
    (workdir / 'report.json').write_text(
        json.dumps(report, ensure_ascii=True, allow_nan=False, indent=2))
    print(json.dumps(report, ensure_ascii=True, allow_nan=False, separators=(',', ':')))
    return code


if __name__ == '__main__':
    raise SystemExit(main())
