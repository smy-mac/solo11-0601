#!/usr/bin/env python3
"""Measure the seed-58163 reconciliation scenario with the local Python toolchain.

One warm-up and three formal measurements, each with an independent data
directory and fresh service process, driven over loopback connections under
the 2 CPU / 2048 MiB / 128 PID container limits. Every round runs the full
foreground mixed load before the first diff is read and asserts both the
exact added/removed path lists and the reclamation boundary.
"""
import hashlib
import json
import math
from pathlib import Path
import platform
import py_compile
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import snapshot_adjacency_store
from snapshot_adjacency_store import protocol, store
from tests import fixture_process, processes, workload

CHECKS = {
    'reconciliation registration, diff and end semantics': [
        'test_reconciliation_diff_semantics',
        'test_reconciliation_reverse_query_and_parallel_labels',
    ],
    'reconciliation pinning, expiry and disconnect release': [
        'test_reconciliation_pins_history_and_releases_on_disconnect',
        'test_reconciliation_expiry_and_sigkill_invalidation',
    ],
    'full seed-58163 reconciliation acceptance round': ['test_reconciliation_acceptance_round'],
    'SIGKILL invalidates in-memory reconciliations and preserves the graph': [
        'test_reconciliation_sigkill_restart',
        'test_reconciliation_crash_replay_script',
    ],
}
TEST_METHODS = tuple(CHECKS.values())


def read_setting(filename):
    try:
        return Path(filename).read_text().strip()
    except OSError:
        return 'unknown'


def environment():
    return dict(role='reconciliation scenario execution', target_mac_measured=False,
                machine=platform.node() or 'unknown', architecture=platform.machine() or 'unknown',
                image='unknown', image_digest='unknown', host_system='unknown',
                service_platform=sys.platform, kernel=platform.release(),
                python=platform.python_version(), sqlite=sqlite3.sqlite_version,
                cpu_max=read_setting('/sys/fs/cgroup/cpu.max'),
                memory_max=read_setting('/sys/fs/cgroup/memory.max'),
                pids_max=read_setting('/sys/fs/cgroup/pids.max'))


def compile_sources(tmp):
    copy = tmp / 'source'
    copy.mkdir()
    files = sorted(path for directory in ('snapshot_adjacency_store', 'tests', 'tools')
                   for path in (ROOT / directory).glob('*.py'))
    sha = hashlib.sha256()
    for source in files:
        relative = source.relative_to(ROOT)
        target = copy / relative
        target.parent.mkdir(exist_ok=True)
        shutil.copyfile(source, target)
        sha.update(relative.as_posix().encode() + b'\0')
        sha.update(hashlib.sha256(target.read_bytes()).digest())
        py_compile.compile(str(target), doraise=True)
    return {'files': len(files), 'sha256': sha.hexdigest()}


def run_tests(report):
    args = processes.COMMAND + ['-m', 'unittest', '-v']
    args += [f'tests.test_store.Integration.{method}' for group in TEST_METHODS for method in group]
    start = time.monotonic_ns()
    result = subprocess.run(args, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=150)
    report['test_run'] = dict(command=args, exit_code=result.returncode,
                              duration_ns=time.monotonic_ns() - start,
                              stdout=result.stdout.decode('utf-8', 'backslashreplace'),
                              stderr=result.stderr.decode('utf-8', 'backslashreplace'))
    stderr = report['test_run']['stderr']
    for check in report['checks'][:-1]:
        check['passed'] = all(f'{method} (tests.test_store.Integration.{method}) ... ok' in stderr
                              for method in CHECKS[check['name']])
    if result.returncode or not all(check['passed'] for check in report['checks'][:-1]):
        raise RuntimeError('reconciliation unittest suite failed; see embedded test output')


def verify(report, plan):
    if not __debug__:
        raise RuntimeError('assertions must be enabled')
    import os
    os.chdir(ROOT)
    modules = (snapshot_adjacency_store, protocol, store, fixture_process, processes, workload)
    report['module_paths'] = [str(Path(module.__file__).resolve()) for module in modules]
    for path in report['module_paths']:
        if not Path(path).is_relative_to(ROOT):
            raise RuntimeError(f'foreign module imported: {path}')
    with tempfile.TemporaryDirectory(prefix='graph-reconcile-') as directory:
        tmp = Path(directory)
        report['build'] = compile_sources(tmp)
        (tmp / 'input.json').write_bytes(workload.canonical(plan))
        transport = processes.choose_transport()
        report['environment']['measurement_transport'] = transport
        if transport != 'tcp':
            report['environment']['tcp_verification'] = 'unavailable in execution environment'
        run_tests(report)
        rounds = report['rounds']
        for index in range(4):
            root = tmp / f'round-{index}'
            result = workload.run_reconcile_round(root, plan, transport, report['subprocess_logs'])
            result['warmup'] = index == 0
            rounds.append(result)
        # Deterministic functional results must repeat across every round.
        if len({r['result_sha256'] for r in rounds}) != 1:
            raise AssertionError('repeat result digests differ')
        if any(r['interval_peak'] > workload.RECONCILE_LIMIT for r in rounds):
            raise AssertionError('logical interval high-water exceeded 608')
        formal = rounds[1:]
        for result in formal:
            raw = result['raw_service_rss']
            if not isinstance(raw, int) or raw <= 0 or sys.platform not in ('linux', 'darwin'):
                raise RuntimeError(f'unsupported wait4 RSS value/platform: {raw!r}, {sys.platform}')
            result['service_peak_rss_kib'] = raw / 1024 if sys.platform == 'darwin' else raw
            result['batches_per_second'] = result['counts']['batches'] * 1e9 / result['mixed_ns']
        throughput = statistics.median(r['batches_per_second'] for r in formal)
        peak = max(r['service_peak_rss_kib'] for r in formal)
        interval_peak = max(r['interval_peak'] for r in formal)
        if not all(math.isfinite(x) and x > 0 for x in (throughput, peak)):
            raise RuntimeError('invalid measured value')
        report['measurements'] = [dict(name='throughput', value=throughput, unit='batches/s'),
                                  dict(name='peak_rss', value=peak, unit='KiB'),
                                  dict(name='interval_high_water', value=interval_peak, unit='intervals')]
        report['checks'][-1]['passed'] = True


def main():
    plan = workload.make_plan()
    report = dict(kind='reconciliation-scenario-v1',
                  command=['python3', '-B', 'tools/verify_reconcile.py'],
                  workload=dict(records=32, concurrency=5, warmup=1, repetitions=3, seed=workload.SEED,
                                preload_edges=512, waves=16, conflicts=16, queries=128, collections=32,
                                pinned_versions=[8, 40], added_paths=10, removed_paths=0,
                                interval_high_water=workload.RECONCILE_LIMIT,
                                final_intervals=workload.RECONCILE_FINAL_INTERVALS,
                                reclaimed_per_side=workload.RECONCILE_RECLAIMED,
                                input_sha256=workload.digest(plan)),
                  input_plan=plan,
                  checks=[dict(name=name, passed=False) for name in (*CHECKS, 'reproducible reconciliation workload')],
                  measurements=[], rounds=[], subprocess_logs=[], environment=environment(),
                  rss_scope='maximum of direct wait4 full-lifecycle ru_maxrss for the three formal service PIDs; Linux KiB, Darwin bytes / 1024')
    code = 0
    try:
        verify(report, plan)
    except Exception:
        code = 1
        report['failure'] = traceback.format_exc()
        if isinstance(sys.exception(), subprocess.TimeoutExpired):
            exc = sys.exception()
            report['test_run'] = dict(command=exc.cmd, timeout=exc.timeout,
                                      stdout=(exc.stdout or b'').decode('utf-8', 'backslashreplace'),
                                      stderr=(exc.stderr or b'').decode('utf-8', 'backslashreplace'))
    print(json.dumps(report, ensure_ascii=True, allow_nan=False, separators=(',', ':')))
    return code


if __name__ == '__main__':
    raise SystemExit(main())
