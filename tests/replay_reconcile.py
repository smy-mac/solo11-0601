"""Replay the online reconciliation scenario and SIGKILL the service mid-check.

The sequence mirrors the acceptance workload on an independent data directory:
preload to version 8, pin the first time point, run the complete mixed load to
version 40, confirm the second time point and then SIGKILL the service before
the reconciliation is ended. After restarting with the same directory the
committed version-40 graph must be intact, the old reconciliation must be
gone, remaining history must still be reclaimable, and a later independent
edit must survive yet another restart with continuous version numbering.
"""
import json
import signal
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests.processes import Service, choose_transport, ok
from tests.workload import (RECONCILE_FINAL_INTERVALS, RECONCILE_LIMIT, RECONCILE_QUERY,
                            RECONCILE_RECLAIMED, apply, batch, expected, make_plan, path_diff)


def main():
    with tempfile.TemporaryDirectory(prefix='graph-replay-') as directory:
        root = Path(directory) / 'db'
        plan = make_plan()
        transport = choose_transport()
        graph = set()
        version = 0
        peak = 0
        log = []
        with Service(root, transport=transport, log=log) as service, service.client() as control, \
                service.client() as reconcile:
            for offset in range(0, len(plan['preload']), plan['preload_chunk']):
                edits = ('add', plan['preload'][offset:offset + plan['preload_chunk']])
                assert batch(control, edits) == version + 1
                version += 1
                graph = apply(graph, edits)
            graph_at_eight = set(graph)
            ok(reconcile, 'reconcile_begin')
            assert ok(reconcile, 'reconcile_register', **RECONCILE_QUERY) == {'point': 1, 'version': 8}
            for wave in plan['waves']:
                version += 1
                assert batch(control, wave['first']) == version
                graph = apply(graph, wave['first'])
                assert ok(control, 'collect') == dict(count=0, floor=8, forward=0, reverse=0)
                version += 1
                assert batch(control, wave['second']) == version
                graph = apply(graph, wave['second'])
                assert ok(control, 'collect') == dict(count=0, floor=8, forward=0, reverse=0)
                peak = max(peak, ok(control, 'status')['intervals'])
            assert ok(reconcile, 'reconcile_register', **RECONCILE_QUERY) == {'point': 2, 'version': 40}
            diff = ok(reconcile, 'reconcile_diff')
            added, removed = path_diff(expected(graph_at_eight, 'paths', **RECONCILE_QUERY),
                                       expected(graph, 'paths', **RECONCILE_QUERY))
            assert (diff['added'], diff['removed']) == (added, removed)
            assert len(diff['added']) == 10 and not diff['removed']
            assert peak <= RECONCILE_LIMIT
            print(json.dumps({'stage': 'sigkill', 'version': version, 'interval_peak': peak}))
            assert service.child.exit(signal.SIGKILL) == -signal.SIGKILL
        # Restart on the same directory: committed graph survives, reconciliation does not.
        with Service(root, transport=transport, log=log) as service, service.client() as client:
            status = ok(client, 'status')
            assert status['version'] == 40, status
            for request in ('reconcile_diff', 'reconcile_end'):
                reply = client.request(request)
                assert not reply['ok'] and reply['error']['code'] == 'TX_STATE', reply
            ok(client, 'begin', write=False)
            forward = ok(client, 'paths', **RECONCILE_QUERY)
            reverse = ok(client, 'paths', node=24, direction='in', max_hops=4)
            assert forward == expected(graph, 'paths', **RECONCILE_QUERY)
            assert reverse == expected(graph, 'paths', node=24, direction='in', max_hops=4)
            ok(client, 'abort')
            reclaimed = 0
            while True:
                result = ok(client, 'collect')
                reclaimed += result['count']
                assert result['count'] == result['forward'] == result['reverse']
                if result['count'] == 0:
                    break
            assert reclaimed == RECONCILE_RECLAIMED, reclaimed
            status = ok(client, 'status')
            assert status['intervals'] == RECONCILE_FINAL_INTERVALS, status
            independent = [[7, 'post_restart', 6]]
            assert batch(client, ('add', independent)) == 41
            graph = apply(graph, ('add', independent))
            print(json.dumps({'stage': 'restarted', 'reclaimed': reclaimed,
                              'intervals': status['intervals'], 'next_version': 41}))
        # A second restart must read the independent edit back with continuous versioning.
        with Service(root, transport=transport, log=log) as service, service.client() as client:
            assert ok(client, 'status')['version'] == 41
            ok(client, 'begin', write=False)
            assert ok(client, 'neighbors', node=7, direction='out') == independent
            assert ok(client, 'neighbors', node=6, direction='in') == independent
            ok(client, 'abort')
            assert batch(client, ('add', [[6, 'later', 5]])) == 42
        with Service(root, transport=transport, log=log) as service, service.client() as client:
            assert ok(client, 'status')['version'] == 42
            ok(client, 'begin', write=False)
            assert ok(client, 'neighbors', node=6, direction='in') == independent
            assert ok(client, 'neighbors', node=5, direction='in') == [[6, 'later', 5]]
            ok(client, 'abort')
        print(json.dumps({'stage': 'verified', 'versions': [40, 41, 42], 'result': 'ok'}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
