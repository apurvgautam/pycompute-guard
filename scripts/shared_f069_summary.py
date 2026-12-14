"""Print allowlisted observations from the verified private hybrid DNS report."""
import argparse
from hashlib import sha256
import json
from pathlib import Path


LOOKUP = ['start', 'lookup-enter', 'lookup-return', 'join']


def connections(record):
    return sum(event[0] == 'connect' for event in record['events'])


def summarize(report, httpx_version):
    dns, native = report['dns'], report['native']
    if (dns['httpx'] != httpx_version or native['httpx'] != httpx_version
            or report['fixture_cleanup'] is not True or report['closed_slots'] != {'a': 3, 'b': 7}):
        raise ValueError()
    accepted, refused = (dns['records'][dns['cardinality'][key]] for key in ('accepted32', 'refused33'))
    cardinality = [[row['rows'], connections(row)] for row in (accepted, refused)]
    waves = dns['waves']
    if (cardinality != [[32, 1], [33, 0]]
            or accepted['first_is_coordinator'] is not True or refused['outcome'] != 'UNAVAILABLE'
            or not all(row['cleanup_joined'] is True for row in (accepted, refused))
            or [event[0] for event in accepted['events']] != LOOKUP + ['send', 'connect', 'tls']
            or [event[0] for event in refused['events']] != LOOKUP
            or [wave['wave'] for wave in waves] != ['hold1', 'hold2', 'hold3']
            or [wave['caller_outcome'] for wave in waves] != ['deadline', 'cancel', 'cancel']
            or any(connections(dns['records'][wave['attempt']]) for wave in waves)):
        raise ValueError()
    namespace = dns['namespace_resolver']['samples']
    listeners = namespace['idle']['listeners']
    if len(listeners) != 2:
        raise ValueError()
    counts = []
    for wave in waves:
        name = wave['wave']
        attempt = dns['records'][wave['attempt']]
        expected = [] if wave['caller_outcome'] == 'deadline' else [True, False]
        held, drained = namespace['pending-' + name], namespace['drained-' + name]
        received, = [q for q in report['backend']['queries'] if q['plan'] == name and q['stage'] == 'received']
        forwarder, = held['forwarded']
        if ([event['accepted'] for event in wave['cancellations']] != expected
                or wave['terminal_predecessor'] != 'CANCELLED'
                or wave['terminal_sequence'] != attempt['seq']
                or wave['terminal_reason'] != 'SEALED_UNSEEN' or wave['terminal_origin'] is not None
                or attempt['cleanup_joined'] is not True
                or forwarder['local'] != [received['peer'], received['peer_port']]
                or len(held['client']) != 1 or drained['forwarded'] or drained['client']
                or held['listeners'] != listeners or drained['listeners'] != listeners
                or not wave['backend_received_at'] < wave['native_settled_at'] < wave['release_at']
                <= wave['backend_sent_at'] < wave['physical_join_at']):
            raise ValueError()
        counts.append([len(held['forwarded']), len(held['client']), len(drained['forwarded']), len(drained['client'])])
    daemon_report = native['docker_daemon']
    daemon = daemon_report.get('samples')
    metrics = {'process_visibility': 'unavailable'}
    if daemon is None:
        if not daemon_report.get('unavailable'):
            raise ValueError()
    else:
        if len(daemon) < 7:
            raise ValueError()
        access = sorted({row['fd_access'] for row in daemon.values()})
        if not set(access) <= {'read', 'EACCES', 'EPERM'}:
            raise ValueError()
        metrics = {'process_visibility': 'process-wide', 'sample_count': len(daemon), 'fd_access': access}
        for field in ('Threads', 'VmRSS', 'VmHWM', 'FDSize', 'fds'):
            values = [row[field] for row in daemon.values() if field in row]
            if values:
                if not all(type(value) is int and value >= 0 for value in values):
                    raise ValueError()
                metrics[field + '_range'] = [min(values), max(values)]
    return {'httpx': httpx_version, 'cardinality_rows_and_connects': cardinality, 'held_waves': len(waves),
            'cancelled_callers': 2, 'native_settlements_while_held': len(waves), 'late_tcp_connects': 0,
            'persistent_embedded_listeners': len(listeners), 'socket_counts_held_then_drained': counts,
            'closed_slots': len(report['closed_slots']), 'fixture_cleanup': True, 'shared_dockerd': metrics}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('httpx', choices=('0.28.0', '0.28.1'))
    parser.add_argument('report', type=Path)
    args = parser.parse_args()
    try:
        data = args.report.read_bytes()
        summary = summarize(json.loads(data), args.httpx)
    except (OSError, ValueError, KeyError, IndexError, TypeError):
        raise SystemExit('Missing or inconsistent private F-069 evidence') from None
    print('F-069 hybrid evidence ' + json.dumps(summary, sort_keys=True))
    print('F-069 private report SHA-256 ' + sha256(data).hexdigest())


if __name__ == '__main__':
    main()
