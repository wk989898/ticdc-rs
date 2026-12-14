"""Check SQL statement and connection lifetimes against the live wire trace."""

def audit_wire(proof, records, require_config=True):
    findings = []
    for case in proof['proofs']:
        name = case['name']
        # COM_STMT_CLOSE has no reply. It may reach the observer after the
        # caller arms its next case; attribute it by the original SQL binding.
        requests = [r for r in records if r['kind'] == 'request' and (r['phase'] == name or r['command'] == 25) and
                    f'/*pool-{name}' in r['sql']]
        prepares = [r for r in requests if r['command'] == 22]
        executes = [r for r in requests if r['command'] in [3, 23]]
        closes = [r for r in requests if r['command'] == 25]
        expected_prepares = 4 if name == 'lru_eviction' else 0 if name in ['cache_disabled', 'independent_control_pool'] else 2
        expected_executes = 0 if case['expired'] else 3 if name == 'cached_reuse' else 2 if name == 'lru_eviction' else 1
        assert len(prepares) == expected_prepares, (name, 'prepares', prepares)
        assert len(executes) == expected_executes, (name, 'executes', executes)
        if prepares:
            ids = {r['server_id'] for r in prepares}
            assert len(ids) == 2 and case['transaction_connection_id'] in ids, (name, ids)
            assert prepares[0]['server_id'] != case['transaction_connection_id'], (name, prepares)
            assert prepares[1]['server_id'] == case['transaction_connection_id'], (name, prepares)
            assert len(closes) == len(prepares), (name, 'statement leaks', closes, prepares)
            prepared = [r for r in records if r['kind'] == 'prepared' and f'/*pool-{name}' in r['sql']]
            assert sorted((r['server_id'], r['statement_id']) for r in prepared) == sorted((r['server_id'], r['statement_id']) for r in closes), (name, 'wrong physical statement closed')
        if name not in ['cache_disabled', 'independent_control_pool']:
            assert all(r['command'] == 23 for r in executes), (name, executes)
            expected_ids = [case['transaction_connection_id']] * expected_executes
            if name == 'cached_reuse':
                assert case['second_transaction_connection_id'] != case['transaction_connection_id']
                expected_ids[-1] = case['second_transaction_connection_id']
            assert [r['server_id'] for r in executes] == expected_ids, (name, executes)
        if name == 'cache_disabled':
            assert executes[0]['command'] == 3, executes
        delays = [r for r in records if r['kind'] == 'prepare_delay' and r['phase'] == name]
        assert len(delays) == int(name in ['first_prepare_expired', 'tx_prepare_expired']), (name, delays)
        if delays:
            assert (delays[0]['server_id'] == case['transaction_connection_id']) == (name == 'tx_prepare_expired'), (name, delays)
        findings.append(dict(name=name, prepares=len(prepares), executions=len(executes), closes=len(closes),
                             prepare_connection_ids=sorted({r['server_id'] for r in prepares}),
                             execute_connection_ids=[r['server_id'] for r in executes],
                             actual_prepare_delays=len(delays), saturated=case['saturation_blocked']))
    if require_config:
        assert len(proof['config']) == 66 and proof['native_cache_capacity'] == 16384
    return findings

