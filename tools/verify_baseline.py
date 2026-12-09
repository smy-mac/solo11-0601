#!/usr/bin/env python3
"""Build, check, and measure the repository with the local Python toolchain."""
import hashlib
import json
import math
import os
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
    'normal graph semantics and invalid request atomicity': ['test_normal_and_illegal'],
    'storage and query capacity limits': ['test_capacity_and_query_budgets', 'test_history_capacity_candidate_budget_and_batched_gc',
                                         'test_path_state_budget_with_unmatched_target'],
    'connection lifecycle and bounded lock waits': ['test_frames_disconnect_expiry_and_exclusive_root', 'test_wait_exits_and_service_recovers'],
    'concurrent writers, pinned graph traversal and reclamation': ['test_intents_and_independent_writers', 'test_concurrent_pins_and_reclamation'],
    'WAL checkpoint failure and subsequent restart': ['test_checkpoint_failure_blocks_writes'],
    'SIGKILL before commit, after commit and during reclamation': ['test_sigkill_recovery'],
    'physical and logical corruption refused': ['test_corruption_refused_and_preserved'],
    'merge semantics, paused-basis inclusion and atomic capacity': [
        ('tests.test_merge.MergeIntegration', 'test_merge_semantics_dedup_pins_and_restart'),
        ('tests.test_merge.MergeIntegration', 'test_merge_barrier_basis_includes_paused_writes_and_conflicts_stale_tx'),
        ('tests.test_merge.MergeIntegration', 'test_merge_capacity_rejections_are_atomic')],
    'merge full drill and both SIGKILL recovery points': [
        ('tests.test_merge.MergeIntegration', 'test_full_drill_scenario_once'),
        ('tests.test_merge.MergeIntegration', 'test_sigkill_replay_at_both_merge_points')],
}


def read_setting(filename):
    try:
        return Path(filename).read_text().strip()
    except OSError:
        return 'unknown'


def environment():
    return dict(role='local baseline execution', target_mac_measured=False,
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
    command = processes.COMMAND + ['-m', 'unittest', 'discover', '-v']
    start = time.monotonic_ns()
    result = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=150)
    report['test_run'] = dict(command=command, exit_code=result.returncode,
                              duration_ns=time.monotonic_ns() - start,
                              stdout=result.stdout.decode('utf-8', 'backslashreplace'),
                              stderr=result.stderr.decode('utf-8', 'backslashreplace'))
    stderr = report['test_run']['stderr']
    for check in report['checks'][:-1]:
        tokens = []
        for item in CHECKS[check['name']]:
            if isinstance(item, tuple):
                cls, method = item
            else:
                cls, method = 'tests.test_store.Integration', item
            tokens.append(f'{method} ({cls}.{method}) ... ok')
        check['passed'] = all(token in stderr for token in tokens)
    if result.returncode or not all(check['passed'] for check in report['checks'][:-1]):
        raise RuntimeError('unittest suite failed; see embedded test stdout and stderr')


def verify(report, plan):
    if not __debug__:
        raise RuntimeError('assertions must be enabled')
    os.chdir(ROOT)
    modules = (snapshot_adjacency_store, protocol, store, fixture_process, processes, workload)
    report['module_paths'] = [str(Path(module.__file__).resolve()) for module in modules]
    for path in report['module_paths']:
        if not Path(path).is_relative_to(ROOT):
            raise RuntimeError(f'foreign module imported: {path}')
    with tempfile.TemporaryDirectory(prefix='graph-baseline-') as directory:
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
            result = workload.run_round(root, plan, transport, report['subprocess_logs'])
            result['warmup'] = index == 0
            rounds.append(result)
        if len({r['result_sha256'] for r in rounds}) != 1:
            raise AssertionError('repeat result digests differ')
        formal = rounds[1:]
        for result in formal:
            raw = result['raw_service_rss']
            if not isinstance(raw, int) or raw <= 0 or sys.platform not in ('linux', 'darwin'):
                raise RuntimeError(f'unsupported wait4 RSS value/platform: {raw!r}, {sys.platform}')
            result['service_peak_rss_kib'] = raw / 1024 if sys.platform == 'darwin' else raw
            result['batches_per_second'] = result['counts']['batches'] * 1e9 / result['mixed_ns']
        throughput = statistics.median(r['batches_per_second'] for r in formal)
        peak = max(r['service_peak_rss_kib'] for r in formal)
        if not all(math.isfinite(x) and x > 0 for x in (throughput, peak)):
            raise RuntimeError('invalid measured value')
        report['measurements'] = [dict(name='throughput', value=throughput, unit='batches/s'),
                                  dict(name='peak_rss', value=peak, unit='KiB')]
        report['checks'][-1]['passed'] = True


def main():
    plan = workload.make_plan()
    report = dict(kind='systems-baseline-v1', command=['python3', '-B', 'tools/verify_baseline.py'],
                  workload=dict(records=32, concurrency=4, warmup=1, repetitions=3, seed=workload.SEED,
                                preload_edges=512, waves=16, conflicts=16, queries=128, collections=32,
                                input_sha256=workload.digest(plan)), input_plan=plan,
                  checks=[dict(name=name, passed=False) for name in (*CHECKS, 'reproducible mixed workload')],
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
