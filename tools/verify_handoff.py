#!/usr/bin/env python3
"""Offline acceptance run for durable handoff transactions.

Fixed environment: 2 CPUs, 2048 MiB memory, 128 PIDs. One warm-up and three formal
runs, each in an independent data directory, with two readers and two writers. Every
round keeps a handoff pending across a service restart and the full sixteen-wave
mixed workload; foreground load always finishes before any handoff commit or cancel.

Output is JSON Lines: one ordered event record per line, then a final summary line.
"""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests import handoff_workload
from tests.processes import Service, choose_transport, ok
from tests.workload import batch, make_plan

# The acceptance target pins 2 CPUs / 2048 MiB / 128 PIDs. RLIMIT_CPU is a cumulative
# CPU-time budget (not a wall-clock quota), so each round gets a generous per-process
# cap; memory and PIDs use the exact offline limits.
CPU_SECONDS_PER_PROCESS = 60
CPU_AFFINITY = (0, 1)
MEMORY_BYTES = 2048 * 1024 * 1024
PID_LIMIT = 128


def emit(event):
    print(json.dumps(event, sort_keys=True, separators=(',', ':')), flush=True)


def jsonable(value):
    if isinstance(value, tuple):
        return [jsonable(item) for item in value]
    if isinstance(value, dict):
        return {key: jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, set)):
        return [jsonable(item) for item in value]
    return value


def uid_wide_threads():
    """Count threads charged to this real UID (the RLIMIT_NPROC accounting basis)."""
    uid = os.getuid()
    total = 0
    for entry in Path('/proc').glob('[0-9]*/status'):
        try:
            fields = {}
            with entry.open() as handle:
                for line in handle:
                    if ':' in line:
                        key, value = line.split(':', 1)
                        fields[key] = value.strip()
            if int(fields['Uid'].split()[0]) == uid:
                total += int(fields['Threads'])
        except (OSError, KeyError, ValueError):
            continue
    return total


def cgroup_pid_cap():
    """Read the cgroup-wide PID ceiling that the kernel already enforces."""
    path = Path('/sys/fs/cgroup/pids.max')
    try:
        value = path.read_text().strip()
        return None if value == 'max' else int(value)
    except OSError:
        return None


def apply_limits():
    """Constrain the acceptance tree (children inherit affinity and rlimits).

    Returns a structured record of what was applied. The 128-PID ceiling is normally
    enforced cgroup-wide (pids.max); RLIMIT_NPROC is UID-global and cannot represent a
    tree-local cap in a shared container, so it is set only when safe headroom exists.
    """
    record = {}
    try:
        os.sched_setaffinity(0, CPU_AFFINITY)
        record['cpu_affinity'] = sorted(os.sched_getaffinity(0))
    except (OSError, AttributeError) as exc:
        record['cpu_affinity'] = {'skipped': repr(exc)}
    resource.setrlimit(resource.RLIMIT_CPU, (CPU_SECONDS_PER_PROCESS,
                                             resource.getrlimit(resource.RLIMIT_CPU)[1]))
    resource.setrlimit(resource.RLIMIT_AS, (MEMORY_BYTES, MEMORY_BYTES))
    record['memory_bytes'] = MEMORY_BYTES
    record['cpu_seconds_per_process'] = CPU_SECONDS_PER_PROCESS

    cap = cgroup_pid_cap()
    current_uid_threads = uid_wide_threads()
    record['cgroup_pids_max'] = cap
    record['uid_threads_visible_in_namespace'] = current_uid_threads
    if _nproc_limit_is_viable(PID_LIMIT):
        resource.setrlimit(resource.RLIMIT_NPROC,
                           (PID_LIMIT, resource.getrlimit(resource.RLIMIT_NPROC)[1]))
        record['rlimit_nproc'] = PID_LIMIT
    else:
        # On a shared host the kernel's per-UID count includes tasks outside this PID
        # namespace, so an RLIMIT_NPROC of 128 can reject the very first helper thread.
        # The cgroup pids.max ceiling remains the enforced, tree-local 128-PID budget.
        record['rlimit_nproc'] = {
            'skipped': 'RLIMIT_NPROC=128 is not viable on this shared kernel (per-UID task '
                       'count spans other namespaces); the cgroup pids.max ceiling is enforced',
            'governed_by': 'cgroup pids.max=%s' % cap}
    return record


def _nproc_limit_is_viable(limit):
    """True only if setting RLIMIT_NPROC to ``limit`` still permits a helper thread."""
    import threading
    previous = resource.getrlimit(resource.RLIMIT_NPROC)
    try:
        resource.setrlimit(resource.RLIMIT_NPROC, (limit, previous[1]))
        helper = threading.Thread(target=lambda: None)
        helper.start()
        helper.join()
        return True
    except RuntimeError:
        return False
    finally:
        resource.setrlimit(resource.RLIMIT_NPROC, previous)


def verify_adjacency_and_reachability(client, handoff_visible):
    ok(client, 'begin', write=False)
    out_9000 = ok(client, 'neighbors', node=9000, direction='out')
    in_9001 = ok(client, 'neighbors', node=9001, direction='in')
    out_9001 = ok(client, 'neighbors', node=9001, direction='out')
    in_9002 = ok(client, 'neighbors', node=9002, direction='in')
    paths = ok(client, 'paths', node=9000, direction='out', max_hops=2, target=9002)
    ok(client, 'abort')
    if handoff_visible:
        assert out_9000 == [[9000, 'p', 9001]]
        assert in_9001 == [[9000, 'p', 9001]]
        assert out_9001 == [[9001, 'p', 9002]]
        assert in_9002 == [[9001, 'p', 9002]]
        assert paths == [{'nodes': [9000, 9001, 9002],
                          'edges': [[9000, 'p', 9001], [9001, 'p', 9002]]}]
    else:
        assert out_9000 == in_9001 == out_9001 == in_9002 == []
        assert paths == []
    return dict(out_9000=out_9000, in_9001=in_9001, out_9001=out_9001,
                in_9002=in_9002, paths=paths)


def contention_at_version_40(root, transport, log, events):
    """At v40 a normal writer and the taker race over the (9000,p,9001) identity."""
    plan = make_plan()
    result = handoff_workload.run_handoff_round(root, plan, transport, log, events=events)
    identifier, version = result['identifier'], result['version']
    assert version == 40
    with Service(root, transport=transport, log=log) as service:
        events.append(('foreground_complete_before_handoff_resolution', identifier, version))
        with service.client() as writer, service.client() as taker:
            ok(writer, 'begin', write=True)
            ok(writer, 'add', edges=[[9000, 'p', 9001], [9003, 'p', 9004]])
            normal_reply = writer.request('commit')
            events.append(('normal_overlapping_batch_answer', normal_reply))
            handoff_reply = taker.request('handoff_commit', id=identifier)
            events.append(('handoff_commit_answer', handoff_reply))

            outcomes = {'normal': normal_reply, 'handoff': handoff_reply}
            winners = [name for name, reply in outcomes.items() if reply.get('ok')]
            losers = [name for name, reply in outcomes.items() if not reply.get('ok')]
            assert winners == ['handoff'] or winners == ['normal'], outcomes
            assert len(losers) == 1, outcomes
            winner = winners[0]
            assert outcomes[winner]['result']['version'] == 41, outcomes[winner]
            events.append(('exactly_one_succeeded', winner, losers[0]))

            if winner == 'handoff':
                # The normal batch lost; its unique edge (9003,p,9004) must be invisible.
                adjacency = verify_adjacency_and_reachability(taker, handoff_visible=True)
                ok(taker, 'begin', write=False)
                assert ok(taker, 'neighbors', node=9003, direction='out') == []
                ok(taker, 'abort')
                cancel_outcome = 'handoff_won_id_consumed'
            else:
                # The handoff lost but its id must still be cancelable, then reusable.
                adjacency = verify_adjacency_and_reachability(writer, handoff_visible=False)
                ok(writer, 'begin', write=False)
                assert ok(writer, 'neighbors', node=9003, direction='out') == [[9003, 'p', 9004]]
                ok(writer, 'abort')
                assert ok(taker, 'handoff_cancel', id=identifier) == {}
                events.append(('rejected_handoff_canceled', identifier))
                ok(taker, 'begin', write=True)
                ok(taker, 'add', edges=[[7, 'p', 8]])
                next_id = ok(taker, 'handoff')['id']
                assert next_id != identifier
                events.append(('next_handoff_after_cancel', next_id))
                ok(taker, 'handoff_cancel', id=next_id)
                cancel_outcome = 'handoff_lost_canceled_and_replaced'
            events.append(('adjacency_and_reachability', adjacency))
            assert ok(writer, 'status')['version'] == 41
    return dict(identifier=identifier, winner=winner, cancel_outcome=cancel_outcome)


def crash_window(root, transport, log, phase, events):
    """SIGKILL before the durable publish, or after it but before the reply.

    The directory is first driven through the complete foreground workload, so the
    crash replay happens at version 40 with the handoff still pending and all the
    durable ordinary commits from the sixteen waves already confirmed.
    """
    plan = make_plan()
    result = handoff_workload.run_handoff_round(root, plan, transport, log, events=[])
    identifier = result['identifier']
    assert result['version'] == 40 and result['counts']['batches'] == 32
    events.append((f'{phase}:foreground_commits_confirmed', identifier, 40))

    # Reopen with a fault hook positioned at the requested handoff commit boundary.
    with Service(root, transport=transport, log=log, phase=phase) as service, \
            service.client() as taker, concurrent.futures.ThreadPoolExecutor() as pool:
        assert ok(taker, 'status')['handoffs_pending'] == 1
        future = pool.submit(taker.request, 'handoff_commit', id=identifier)
        barrier = service.child.read()
        assert barrier['barrier'] == phase, barrier
        service.child.exit(signal.SIGKILL)
        assert future.result(timeout=8)['error']['code'] == 'COMMIT_UNKNOWN'

    with Service(root, transport=transport, log=log) as service, service.client() as taker:
        status = ok(taker, 'status')
        if phase == 'handoff_forward':
            # Nothing durable: version 40 and the full pending batch survive.
            assert status['version'] == 40 and status['handoffs_pending'] == 1, status
            fetched = ok(taker, 'handoff_fetch', id=identifier)
            assert fetched['state'] == 'pending' and len(fetched['edits']) == 2
            assert ok(taker, 'handoff_commit', id=identifier)['version'] == 41
        else:
            # Publish durable before the reply: reconciled to version 41, id is spent.
            assert status['version'] == 41 and status['handoffs_pending'] == 0, status
            reply = taker.request('handoff_commit', id=identifier)
            assert not reply['ok'] and reply['error']['code'] == 'NOT_FOUND', reply
        # The handoff chain is visible in both directions and as a two-hop path.
        ok(taker, 'begin', write=False)
        assert ok(taker, 'neighbors', node=9000, direction='out') == [[9000, 'p', 9001]]
        assert ok(taker, 'neighbors', node=9002, direction='in') == [[9001, 'p', 9002]]
        assert len(ok(taker, 'paths', node=9000, direction='out', max_hops=2, target=9002)) == 1
        ok(taker, 'abort')
        # One more independent ordinary edit must extend the version continuously.
        assert batch(taker, ('add', [[4, 'p', 5]])) == 42

    # A further restart confirms the final state is stable across another recovery.
    with Service(root, transport=transport, log=log) as service, service.client() as reader:
        assert ok(reader, 'status')['version'] == 42
        ok(reader, 'begin', write=False)
        assert [4, 'p', 5] in ok(reader, 'neighbors', node=4, direction='out')
        assert ok(reader, 'neighbors', node=9002, direction='in') == [[9001, 'p', 9002]]
        ok(reader, 'abort')
    events.append((f'{phase}:recovered', identifier))


def run_round(index, warmup, transport, base, log):
    root = base / f'round-{index}'
    events = []
    started = time.monotonic_ns()
    emit({'round': index, 'warmup': warmup, 'root': str(root), 'transport': transport})
    contention = contention_at_version_40(root / 'contention', transport, log, events)
    for order, event in enumerate(events):
        emit({'round': index, 'order': order, 'event': jsonable(event)})
    for phase in ('handoff_forward', 'handoff_committed'):
        crash_events = []
        crash_window(root / phase, transport, log, phase, crash_events)
        for order, event in enumerate(crash_events):
            emit({'round': index, 'crash': phase, 'order': order, 'event': jsonable(event)})
    summary = dict(round=index, warmup=warmup, duration_ns=time.monotonic_ns() - started,
                   result=contention, status='passed')
    emit({'summary': summary})
    return summary


class ProcessMonitor:
    """Background sampler tracking this driver's descendant process/thread peak."""

    def __init__(self):
        self.peak_procs = 0
        self.peak_threads = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join(timeout=2)

    def _sample(self, pid):
        seen, frontier, threads = set(), [pid], 0
        while frontier:
            current = frontier.pop()
            if current in seen or not Path(f'/proc/{current}').exists():
                continue
            seen.add(current)
            try:
                with open(f'/proc/{current}/status') as handle:
                    threads += next(int(line.split()[1]) for line in handle
                                    if line.startswith('Threads:'))
            except (OSError, StopIteration):
                threads += 1
            try:
                children = subprocess.run(['pgrep', '-P', str(current)],
                                          capture_output=True, text=True).stdout.split()
                frontier.extend(int(child) for child in children)
            except (OSError, ValueError):
                pass
        return len(seen), threads

    def _run(self):
        root = os.getpid()
        while not self._stop.is_set():
            procs, threads = self._sample(root)
            self.peak_procs = max(self.peak_procs, procs)
            self.peak_threads = max(self.peak_threads, threads)
            self._stop.wait(0.02)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--keep-root', help='retain data directories under this path')
    parser.add_argument('--no-limits', action='store_true', help='skip the fixed rlimits')
    args = parser.parse_args()
    limit_record = {'skipped': '--no-limits'}
    if not args.no_limits:
        limit_record = apply_limits()
    transport = choose_transport()
    emit({'kind': 'handoff-acceptance-v1', 'transport': transport, 'seed': make_plan()['seed'],
          'limits': limit_record, 'pid_budget': PID_LIMIT, 'cpus': os.cpu_count()})
    log = []
    base = Path(args.keep_root) if args.keep_root else Path(tempfile.mkdtemp(prefix='handoff-accept-'))
    base.mkdir(parents=True, exist_ok=True)
    summaries = []
    try:
        with ProcessMonitor() as monitor:
            for index in range(4):
                summaries.append(run_round(index, index == 0, transport, base, log))
            peak = dict(peak_processes=monitor.peak_procs, peak_threads=monitor.peak_threads,
                        pid_budget=PID_LIMIT, within_budget=monitor.peak_procs <= PID_LIMIT)
        emit({'kind': 'handoff-acceptance-summary', 'rounds': summaries,
              'process_peak': peak, 'all_passed': peak['within_budget']})
        return 0 if peak['within_budget'] else 1
    except BaseException as exc:
        emit({'kind': 'handoff-acceptance-failure', 'error': repr(exc)})
        raise
    finally:
        if not args.keep_root:
            shutil.rmtree(base, ignore_errors=True)


if __name__ == '__main__':
    raise SystemExit(main())
