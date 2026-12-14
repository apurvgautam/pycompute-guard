"""Check and print non-identifying observations from private C10 reports."""
import argparse
import json
from pathlib import Path


def restart(row, label):
    counts = [(item['active'], item['queued'], item['uncertain'])
              for item in row['committed'] if 'stage' in item]
    events = [event for app in row['clients'].values() for event in app]
    if (counts != [(1, 0, 0), (1, 0, 1), (1, 0, 1), (0, 0, 0), (0, 0, 0)]
            or len(row['committed']) != 11 or len(events) != 9
            or row['both_generations_closed'] is not True
            or sum(event.get('exact_ack') is True for event in events) != 1
            or sum(event.get('no_worker') is True for event in events) != 1):
        raise ValueError()
    return (f'{label} restart — 11 committed observations, 9 app events, occupied charge retained, '
            'contender rejected, exact settlement, 2 registrations CLOSED')


def recovery(row, label, topology, victim):
    counted = [(item['active'], item['queued'], item['uncertain'])
               for item in row['observations'] if 'active' in item]
    old, contender, replacement = row['applications']
    if (row['mode'] != topology or row['victim'] != victim or row['fixture_cleanup'] is not True
            or len(row['observations']) != 19 or (len(old), len(contender), len(replacement)) != (4, 5, 4)
            or counted != [(1, 0, 0), (1, 0, 0), (1, 1, 0), (1, 1, 0), (1, 1, 1),
                           (1, 1, 1), (1, 0, 0), (1, 0, 0), (0, 0, 0)]
            or set(old[-1]['exited_and_reaped']) != {'parent', 'worker', 'tracker'}
            or row['exact_recovery_receipt']['settled_count'] != 1 or len(row['durable_audit']) != 1):
        raise ValueError()
    return (f'{label} recovery — 19 committed observations, 13 app events, parent/worker/tracker reaped, '
            'one durable admin settlement, final drain, fixture cleaned')


def failure(path, topology):
    stage = 'unknown'
    try:
        kind, candidate = path.read_text().splitlines()[-1].split(':')
        expected = {'hybrid', 'hybrid-native', 'hybrid-container'} if topology == 'hybrid' else {topology}
        if kind in expected and candidate in {
            'preflight', 'build', 'setup', 'old-grant', 'parent-loss', 'contender', 'retirement',
            'operator', 'promotion', 'replacement', 'ledger', 'cleanup',
        }:
            stage = f'{kind}:{candidate}'
    except (OSError, ValueError, IndexError):
        pass
    print(f'{topology} recovery failed at {stage}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('scenario', choices=('restart', 'recovery', 'failure'))
    parser.add_argument('topology', choices=('native', 'compose', 'hybrid'))
    parser.add_argument('report', type=Path)
    args = parser.parse_args()
    if args.scenario == 'failure':
        failure(args.report, args.topology)
        return
    try:
        text = args.report.read_text()
        if args.scenario == 'restart':
            row = json.loads(text)
            if args.topology == 'hybrid':
                native, container = row['directions']
                if any(row['leader'] != role or row['owned_resources_absent'] is not True
                       for row, role in ((native, 'native'), (container, 'container'))):
                    raise ValueError()
                summaries = [restart(native, 'hybrid native holder'), restart(container, 'hybrid container holder')]
            else:
                summaries = [restart(row, args.topology)]
        else:
            reports = [json.loads(line) for line in text.splitlines()]
            if args.topology == 'hybrid':
                native, container = reports
                summaries = [recovery(native, 'hybrid native victim', 'hybrid', 'slot-native'),
                             recovery(container, 'hybrid container victim', 'hybrid', 'slot-container')]
            else:
                (row,) = reports
                summaries = [recovery(row, args.topology, args.topology, 'slot-a')]
    except (OSError, KeyError, IndexError, TypeError, ValueError):
        raise SystemExit('Missing or inconsistent private C10 evidence') from None
    print('\n'.join(summaries))


if __name__ == '__main__':
    main()
