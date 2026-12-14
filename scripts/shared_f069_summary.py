"""Print allowlisted observations from the verified private hybrid DNS report."""
import argparse
from hashlib import sha256
import json
from pathlib import Path


LOOKUP = ['start', 'lookup-enter', 'lookup-return', 'join']
HTTPS = LOOKUP + ['send', 'connect', 'tls']


def connections(record):
    return sum(event[0] == 'connect' for event in record['events'])


def summarize(report, httpx_version, *, require_daemon_fds=False):
    dns, native = report['dns'], report['native']
    if (dns['httpx'] != httpx_version or native['httpx'] != httpx_version
            or report['fixture_cleanup'] is not True or report['closed_slots'] != {'a': 3, 'b': 8}
            or report['engine_version'] != '28.0.4'
            or report['base_manifest'] != 'sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016'
            or dns['profile_refusals_before_resolver'] != ['missing-profile', 'excess-workers', 'duplicate-profile']):
        raise ValueError()
    accepted, refused = (dns['records'][dns['cardinality'][key]] for key in ('accepted32', 'refused33'))
    cardinality = [[row['rows'], connections(row)] for row in (accepted, refused)]
    waves = dns['waves']
    if (cardinality != [[32, 1], [33, 0]]
            or accepted['first_is_coordinator'] is not True or refused['outcome'] != 'UNAVAILABLE'
            or not all(row['cleanup_joined'] is True for row in (accepted, refused))
            or [event[0] for event in accepted['events']] != HTTPS
            or [event[0] for event in refused['events']] != LOOKUP
            or [wave['wave'] for wave in waves] != ['hold1', 'hold2', 'hold3']
            or [wave['caller_outcome'] for wave in waves] != ['deadline', 'cancel', 'cancel']
            or any(connections(dns['records'][wave['attempt']]) for wave in waves)):
        raise ValueError()
    namespace = dns['namespace_resolver']['samples']
    listeners = namespace['idle']['listeners']
    joint = namespace['overlap-hold1']
    joint_status = dns['records'][dns['lifecycle_overlap']['attempt']]
    joint_sources = {(query['peer'], query['peer_port']) for query in report['backend']['queries']
                     if query['stage'] == 'received' and query['plan'] in {'hold1', 'lifecycle'}}
    if (len(listeners) != 2 or joint['listeners'] != listeners
            or len(joint['client']) != 2 or len(joint['forwarded']) != 2
            or len(joint_sources) != 2
            or {tuple(row['local']) for row in joint['forwarded']} != joint_sources
            or joint_status['lane'] is not None or joint_status['operation'] != '/v1/registration/status'
            or joint_status['cleanup_joined'] is not True
            or joint_status['receipt'] != {'status': 'ACTIVE', 'lanes': 1}
            or dns['peak_active_rpc_attempts'] != 2
            or not joint_status['events'][1][1] < waves[0]['native_settled_at'] < joint_status['events'][2][1]):
        raise ValueError()
    relocation = report['coordinator_relocation']
    fresh = dns['records'][dns['fresh_attempt']]
    relocated, settled = (dns['records'][dns[key]] for key in ('relocated_attempt', 'relocated_complete'))
    replacement = relocation['replacement']
    relocation_queries = [row for row in report['backend']['queries'] if row['plan'] == 'relocated']
    if (relocation['original'] != relocation['holder'] or relocation['original'] == replacement
            or relocation['generation'] != 1
            or [row['stage'] for row in relocation_queries] != ['received', 'sent']
            or any(row['rows'] != 1 or row['first_address'] != replacement for row in relocation_queries)
            or fresh['tcp_target'] != [relocation['original'], fresh['port']]
            or not fresh['events'][-1][1] < relocation['stopped_after'] < relocation['ready_at']
            < relocated['events'][0][1] < relocation_queries[0]['when'] < relocation_queries[1]['when']
            < relocated['events'][2][1] < settled['events'][0][1]
            or (relocated['operation'], settled['operation']) != ('/v1/acquire', '/v1/complete')
            or relocated['seq'] != settled['seq'] or relocated['seq'] != fresh['seq'] + 1
            or relocated['receipt']['state'] != 'GRANTED'
            or settled['receipt'] != {'state': 'SETTLED', 'reason': 'RETIRED', 'origin': 'CLIENT'}
            or any(row['lane'] != 1 or row['tcp_target'] != [replacement, row['port']]
                   or row['tls_hostname'] != 'guard-backend.invalid'
                   or row['http_authority'] != f'guard-backend.invalid:{row["port"]}'
                   or not row['cleanup_joined'] or [event[0] for event in row['events']] != HTTPS
                   for row in (relocated, settled))):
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
        listener_inodes = {row['inode'] for row in listeners}
        for wave in waves:
            name = wave['wave']
            held = joint if name == 'hold1' else namespace['pending-' + name]
            forwarders = {row['inode'] for row in held['forwarded']}
            for phase, expected in (('idle', set()), ('pending-' + name, forwarders), ('drained-' + name, set())):
                if daemon[phase]['fd_access'] == 'read':
                    sockets = set(daemon[phase]['socket_inodes'])
                    if not listener_inodes <= sockets or sockets & forwarders != expected:
                        raise ValueError()
        metrics = {'process_visibility': 'process-wide', 'sample_count': len(daemon), 'fd_access': access}
        for field in ('Threads', 'VmRSS', 'VmHWM', 'FDSize', 'fds'):
            values = [row[field] for row in daemon.values() if field in row]
            if values:
                if not all(type(value) is int and value >= 0 for value in values):
                    raise ValueError()
                metrics[field + '_range'] = [min(values), max(values)]
    if require_daemon_fds and metrics.get('fd_access') != ['read']:
        raise ValueError()
    return {'httpx': httpx_version, 'cardinality_rows_and_connects': cardinality, 'held_waves': len(waves),
            'cancelled_callers': 2, 'native_settlements_while_held': len(waves), 'late_tcp_connects': 0,
            'simultaneous_work_and_lifecycle_resolvers': 2, 'lifecycle_status_active_and_joined': True,
            'same_generation_dns_service_relocation': True,
            'profile_refusals_before_resolver': dns['profile_refusals_before_resolver'],
            'persistent_embedded_listeners': len(listeners), 'socket_counts_held_then_drained': counts,
            'closed_slots': len(report['closed_slots']), 'fixture_cleanup': True, 'shared_dockerd': metrics}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('httpx', choices=('0.28.0', '0.28.1'))
    parser.add_argument('report', type=Path)
    parser.add_argument('--require-daemon-fds', action='store_true')
    args = parser.parse_args()
    try:
        data = args.report.read_bytes()
        summary = summarize(json.loads(data), args.httpx, require_daemon_fds=args.require_daemon_fds)
    except (OSError, ValueError, KeyError, IndexError, TypeError):
        raise SystemExit('Missing or inconsistent private F-069 evidence') from None
    print('F-069 hybrid evidence ' + json.dumps(summary, sort_keys=True))
    print('F-069 private report SHA-256 ' + sha256(data).hexdigest())


if __name__ == '__main__':
    main()
