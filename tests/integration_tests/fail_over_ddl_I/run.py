# This series of tests are used to test the fail-over with ddl events of ticdc-rs.
# we start two ticdc-rs servers, and use failpoint to block the block event ddl execution of different situations
# and do restart to test the fail-over.

# This is the case-I of fail-over with ddl events.
# Node1 with the table trigger event dispatcher, and the Node2 with the other related dispatcher.
# when dispatchers are all meet the block event ddl, and report the status to maintainer,
# and maintainer ask table trigger to write ddl,  and table trigger is finished the ddl event.
# Then maintainer ask the other dispatcher to pass the ddl event, while the other dispatcher not finished pass the ddl event.
# Then the node with table trigger event dispatcher(Node1) is restarted.
# When the node1 is finished restarted, the other dispatcher(Node2) is still not pass the ddl event yet.
# --> we expect the cluster will get the correct table count and continue to sync the following events successfully.
#     1 ddl is drop databases
#     2 ddl is drop table
#     3 ddl is rename table
#     4 ddl is truncate table

import time

from ddl_failover import prepare, wait_sql
from harness import Case


def drop_database(case):
    prepare(case, 'B')

    # restart cdc server to enable failpoint
    cdc_pid_1 = case.call('get_cdc_pid', case.env['CDC_HOST'], case.env['CDC_PORT'], capture=True)
    case.call('kill_cdc_pid', cdc_pid_1)
    case.call('cleanup_process', case.binary)

    case.env['TICDC_RS_FAILPOINTS'] = 'ticdc-rs/scheduler/StopBalanceScheduler=return(true);ticdc-rs/dispatcher/BlockOrWaitBeforePass=sleep(60000)'
    case.server('--logsuffix', '0-1', '--addr', '127.0.0.1:8300')
    cdc_pid_1 = case.call('get_cdc_pid', case.env['CDC_HOST'], case.env['CDC_PORT'], capture=True)

    # make node1 to be the coordinator and maintainer
    case.call('check_coordinator_and_maintainer', '127.0.0.1:8300', 'test', 60)

    case.server('--logsuffix', '1-1', '--addr', '127.0.0.1:8301')

    # move table 1 to node 2
    table_id = case.call('get_table_id', 'fail_over_ddl_test', 'test1', capture=True)
    case.call('move_table_with_retry', '127.0.0.1:8301', table_id, 'test', 10)

    case.sql('drop database fail_over_ddl_test;')

    ## make ddl must reach the place and report to maintainer, and get the write status, and block in the place that report to maintainer
    # For kafka/pulsar consumer, ddl event will be flushed when the event's commitTs is bigger than the global watermark
    if case.sink == "mysql":
        wait_sql(case, 'show databases;', excludes=('fail_over_ddl_test',), attempts=30)

    time.sleep(10, '#', 'ensure', 'dispatcher', 'gets', 'pass', 'action')

    case.call('kill_cdc_pid', cdc_pid_1)

    # make node2 to be the coordinator and maintainer
    case.call('check_coordinator_and_maintainer', '127.0.0.1:8301', 'test', 60)

    # restart cdc server
    case.server('--logsuffix', '0-2', '--addr', '127.0.0.1:8300')

    wait_sql(case, 'show databases;', excludes=('fail_over_ddl_test',), attempts=30)

    ## continue to write ddl and dml to test the cdc server is working well
    case.sql_file('data/prepare.sql')

    case.compare('conf/diff_config.toml', 60)

    case.call('query_dispatcher_count', '127.0.0.1:8301', 'test', 3, 10)

    case.call('cleanup_process', case.binary)
    case.call('stop_tidb_cluster')

    print('failOverCaseI-1 passed successfully', flush=True)
    case.env['TICDC_RS_FAILPOINTS'] = ''

def drop_table(case):
    prepare(case, 'B')

    # restart cdc server to enable failpoint
    cdc_pid_1 = case.call('get_cdc_pid', case.env['CDC_HOST'], case.env['CDC_PORT'], capture=True)
    case.call('kill_cdc_pid', cdc_pid_1)
    case.call('cleanup_process', case.binary)

    time.sleep(10)

    case.env['TICDC_RS_FAILPOINTS'] = 'ticdc-rs/scheduler/StopBalanceScheduler=return(true);ticdc-rs/dispatcher/BlockOrWaitBeforePass=sleep(60000)'

    case.server('--logsuffix', '0-1', '--addr', '127.0.0.1:8300')
    cdc_pid_1 = case.call('get_cdc_pid', case.env['CDC_HOST'], case.env['CDC_PORT'], capture=True)

    # make node1 to be the coordinator and maintainer
    case.call('check_coordinator_and_maintainer', '127.0.0.1:8300', 'test', 60)

    case.server('--logsuffix', '1-1', '--addr', '127.0.0.1:8301')

    # move table 1 to node 2
    table_id = case.call('get_table_id', 'fail_over_ddl_test', 'test1', capture=True)
    case.call('move_table_with_retry', '127.0.0.1:8301', table_id, 'test', 10)

    case.sql('drop table fail_over_ddl_test.test1;')

    ## make ddl must reach the place and report to maintainer, and get the write status, and block in the place that report to maintainer
    # For kafka/pulsar consumer, ddl event will be flushed when the event's commitTs is bigger than the global watermark
    if case.sink == "mysql":
        wait_sql(case, 'use fail_over_ddl_test;show tables;', excludes=('test1',), attempts=30)

    time.sleep(10, '#', 'ensure', 'dispatcher', 'gets', 'pass', 'action')

    case.call('kill_cdc_pid', cdc_pid_1)

    # make node2 to be the coordinator and maintainer
    case.call('check_coordinator_and_maintainer', '127.0.0.1:8301', 'test', 60)

    # restart cdc server
    case.server('--logsuffix', '0-2', '--addr', '127.0.0.1:8300')

    wait_sql(case, 'use fail_over_ddl_test;show tables;', contains=('test2',), excludes=('test1',), attempts=30)

    ## continue to write ddl and dml to test the cdc server is working well
    case.sql_file('data/prepare.sql')
    case.sql('insert into fail_over_ddl_test.test2 values (1, 1);')

    case.compare('conf/diff_config.toml', 60)

    case.call('query_dispatcher_count', '127.0.0.1:8301', 'test', 4, 10)

    case.call('cleanup_process', case.binary)
    case.call('stop_tidb_cluster')

    case.env['TICDC_RS_FAILPOINTS'] = ''

    print('failOverCase-2 passed successfully', flush=True)

def rename_table(case):
    prepare(case, 'B')

    # restart cdc server to enable failpoint
    cdc_pid_1 = case.call('get_cdc_pid', case.env['CDC_HOST'], case.env['CDC_PORT'], capture=True)
    case.call('kill_cdc_pid', cdc_pid_1)
    case.call('cleanup_process', case.binary)

    case.env['TICDC_RS_FAILPOINTS'] = 'ticdc-rs/scheduler/StopBalanceScheduler=return(true);ticdc-rs/dispatcher/BlockOrWaitBeforePass=sleep(60000)'
    case.server('--logsuffix', '0-1', '--addr', '127.0.0.1:8300')
    cdc_pid_1 = case.call('get_cdc_pid', case.env['CDC_HOST'], case.env['CDC_PORT'], capture=True)

    # make node1 to be the coordinator and maintainer
    case.call('check_coordinator_and_maintainer', '127.0.0.1:8300', 'test', 60)

    case.server('--logsuffix', '1-1', '--addr', '127.0.0.1:8301')

    # move table 1 to node 2
    table_id = case.call('get_table_id', 'fail_over_ddl_test', 'test1', capture=True)
    case.call('move_table_with_retry', '127.0.0.1:8301', table_id, 'test', 10)

    case.sql('rename table fail_over_ddl_test.test1 to fail_over_ddl_test.test4;')

    ## make ddl must reach the place and report to maintainer, and get the write status, and block in the place that report to maintainer
    # For kafka/pulsar consumer, ddl event will be flushed when the event's commitTs is bigger than the global watermark
    if case.sink == "mysql":
        wait_sql(case, 'use fail_over_ddl_test;show tables;', contains=('test4',), excludes=('test1',), attempts=30)

    time.sleep(10, '#', 'ensure', 'dispatcher', 'gets', 'pass', 'action')

    case.call('kill_cdc_pid', cdc_pid_1)

    # make node2 to be the coordinator and maintainer
    case.call('check_coordinator_and_maintainer', '127.0.0.1:8301', 'test', 60)

    # restart cdc server
    case.server('--logsuffix', '0-2', '--addr', '127.0.0.1:8300')

    wait_sql(case, 'use fail_over_ddl_test;show tables;', contains=('test2', 'test4'), excludes=('test1',), attempts=30)

    ## continue to write ddl and dml to test the cdc server is working well
    case.sql_file('data/prepare.sql')
    case.sql('insert into fail_over_ddl_test.test2 values (1, 1);')
    case.sql('insert into fail_over_ddl_test.test4 values (1, 1);')

    case.compare('conf/diff_config.toml', 60)

    case.call('query_dispatcher_count', '127.0.0.1:8301', 'test', 5, 10)

    case.call('cleanup_process', case.binary)
    case.call('stop_tidb_cluster')
    case.env['TICDC_RS_FAILPOINTS'] = ''

    print('failOverCaseI-3 passed successfully', flush=True)

def truncate_table(case):
    prepare(case, 'B')

    # restart cdc server to enable failpoint
    cdc_pid_1 = case.call('get_cdc_pid', case.env['CDC_HOST'], case.env['CDC_PORT'], capture=True)
    case.call('kill_cdc_pid', cdc_pid_1)
    case.call('cleanup_process', case.binary)

    case.env['TICDC_RS_FAILPOINTS'] = 'ticdc-rs/scheduler/StopBalanceScheduler=return(true);ticdc-rs/dispatcher/BlockOrWaitBeforePass=sleep(60000)'

    case.server('--logsuffix', '0-1', '--addr', '127.0.0.1:8300')
    cdc_pid_1 = case.call('get_cdc_pid', case.env['CDC_HOST'], case.env['CDC_PORT'], capture=True)

    # make node1 to be the coordinator and maintainer
    case.call('check_coordinator_and_maintainer', '127.0.0.1:8300', 'test', 60)

    case.server('--logsuffix', '1-1', '--addr', '127.0.0.1:8301')

    # move table 1 to node 2
    table_id = case.call('get_table_id', 'fail_over_ddl_test', 'test1', capture=True)
    case.call('move_table_with_retry', '127.0.0.1:8301', table_id, 'test', 10)

    case.sql('insert into fail_over_ddl_test.test1 values (2, 2);')
    wait_sql(case, 'select id from fail_over_ddl_test.test1;', contains=('2',), attempts=10)

    case.sql('truncate table fail_over_ddl_test.test1;')

    ## make ddl must reach the place and report to maintainer, and get the write status, and block in the place that report to maintainer
    # For kafka/pulsar consumer, ddl event will be flushed when the event's commitTs is bigger than the global watermark
    if case.sink == "mysql":
        wait_sql(case, 'select id from fail_over_ddl_test.test1;', excludes=('2',), attempts=30)

    time.sleep(10, '#', 'ensure', 'dispatcher', 'gets', 'pass', 'action')

    case.call('kill_cdc_pid', cdc_pid_1)

    # make node2 to be the coordinator and maintainer
    case.call('check_coordinator_and_maintainer', '127.0.0.1:8301', 'test', 60)

    # restart cdc server
    case.server('--logsuffix', '0-2', '--addr', '127.0.0.1:8300')

    wait_sql(case, 'use fail_over_ddl_test;show tables;', contains=('test1', 'test2'), attempts=30)

    ## continue to write ddl and dml to test the cdc server is working well
    case.sql_file('data/prepare.sql')
    case.sql('insert into fail_over_ddl_test.test1 values (1, 1);')
    case.sql('insert into fail_over_ddl_test.test2 values (1, 1);')

    case.compare('conf/diff_config.toml', 60)

    case.call('query_dispatcher_count', '127.0.0.1:8301', 'test', 5, 10)

    case.call('cleanup_process', case.binary)
    case.call('stop_tidb_cluster')
    case.env['TICDC_RS_FAILPOINTS'] = ''

    print('failOverCaseI-4 passed successfully', flush=True)


def main():
    with Case(__file__) as case:
        drop_database(case)
        drop_table(case)
        rename_table(case)
        truncate_table(case)
        case.finish()


if __name__ == "__main__":
    main()
