"""通过本机服务验证配置发布、订阅、增量更新、删除及重启流程。"""

import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import time
from urllib.error import HTTPError

from prepare import JAVA, prepare
import run_scale


def rows(db, key):
    """读取 db 路径下 SQLite 中属于指定 key 的消息记录，返回查询结果。"""
    with closing(sqlite3.connect(db.as_uri() + '?mode=ro', uri=True, timeout=2)) as connection:
        return connection.execute('SELECT uuid,message_type,new_value FROM message WHERE item_application_name=? '
                                  'AND item_key=? ORDER BY last_update, rowid', ('business-test', key)).fetchall()


def until(case, predicate, seconds=25):
    """在 seconds 秒内用 predicate 检查目标条件，等待期间通过 case 检查子进程。"""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        case.check()
        try:
            if predicate():
                return
        except sqlite3.OperationalError as error:
            if 'locked' not in str(error):
                raise
        time.sleep(.10)
    raise AssertionError('expected business state not reached')


def verify(case, results):
    """针对已启动的 case 执行业务验证，将各步骤结果写入 results。"""
    client1, client2 = [case.client_props(i)['uiPort'] for i in (1, 2)]
    server1 = case.server_props(1)['uiPort']
    db1, db2 = [case.out / case.client_props(i)['storageLocation'] for i in (1, 2)]
    server_db = case.out / case.server_props(1)['storageLocation']
    endpoint = '/Config/Get'
    key = 'greeting'
    fields = dict(applicationName='business-test', key=key)
    for i in range(1, 4):
        case.start(f's{i:03d}', 'ripple.server.Main', case.server_props(i))
    case.wait_ready([case.server_props(i)['uiPort'] for i in range(1, 4)], 25)
    for i in (1, 2):
        case.start(f'c{i:03d}', 'ripple.client.Main', case.client_props(i))
    case.wait_ready([client1, client2], 25)
    for port in (client1, client2):
        run_scale.http(port, '/Subscription/Add', fields)
    case.sleep(2)
    run_scale.http(server1, '/Config/Add', dict(fields, value='hello'))
    until(case, lambda: all(any(row[2] == 'hello' for row in rows(db, key)) for db in (server_db, db1, db2)))
    base_uuid = rows(server_db, key)[-1][0]
    assert all(sum(row[0] == base_uuid for row in rows(db, key)) == 1 for db in (db1, db2))
    results['publish_and_subscribe'] = {'uuid': base_uuid, 'value': 'hello', 'clients': 2}

    run_scale.http(server1, '/Config/IncrementalUpdate', dict(fields, baseMessageUuid=base_uuid,
                                                            atomicOperation='add_entry', value='-v2'))
    until(case, lambda: all('hello-v2' in run_scale.http(port, endpoint) for port in (client1, client2)))
    results['incremental_update'] = 'hello-v2'
    run_scale.http(client2, '/Subscription/Remove', fields)
    case.sleep(2)
    run_scale.http(server1, '/Config/Modify', dict(fields, value='fresh'))
    until(case, lambda: any(row[2] == 'fresh' for row in rows(db1, key)))
    new_uuid = rows(server_db, key)[-1][0]
    run_scale.http(server1, '/Config/Remove', fields)
    until(case, lambda: bool(rows(db1, key)) and rows(db1, key)[-1][1].lower() == 'delete')
    case.sleep(2)
    assert not any(row[0] == new_uuid for row in rows(db2, key)), 'unsubscribed client received update'
    results['modify_and_unsubscribe'] = {'uuid': new_uuid, 'received_by': 1}
    results['delete'] = {'uuid': rows(db1, key)[-1][0], 'stored_value': None}

    # Restart the subscriber against its original DB with fresh callback ports.
    previous = next(i for i, entry in enumerate(case.manifest) if entry['label'] == 'c001')
    retired = case.procs.pop(previous)
    case.manifest.pop(previous)
    retired.terminate()
    retired.wait(timeout=10)
    restart = case.client_props(1)
    restart['apiPort'] += 100
    restart['uiPort'] += 100
    case.start('c001-restarted', 'ripple.client.Main', restart)
    until(case, lambda: ready_home(restart['uiPort']))
    reconnect_key = 'after-restart'
    reconnect_fields = dict(fields, key=reconnect_key)
    run_scale.http(restart['uiPort'], '/Subscription/Add', reconnect_fields)
    case.sleep(2)
    run_scale.http(server1, '/Config/Add', dict(reconnect_fields, value='after-reconnect'))
    until(case, lambda: any(row[2] == 'after-reconnect' for row in rows(db1, reconnect_key)))
    reconnect_uuid = rows(server_db, reconnect_key)[-1][0]
    assert sum(row[0] == reconnect_uuid for row in rows(db1, reconnect_key)) == 1
    results['restart_and_resubscribe'] = {'uuid': reconnect_uuid, 'value': 'after-reconnect'}


def ready_home(port):
    """访问 port 对应进程的首页，用于判断 HTTP 服务是否就绪。"""
    try:
        return bool(run_scale.http(port, '/', timeout=1))
    except (OSError, HTTPError):
        return False


def main():
    """建立对照实例并运行完整业务回归，记录验证结果。"""
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    run_scale.JAVA = JAVA
    root = args.output.resolve()
    root.mkdir(parents=True)
    failed = False
    for group, variant in [('B', 'fixed'), ('D', 'extension')]:
        cp, manifest = prepare(variant)
        run_scale.ROOT = root / group
        manifest_dir = run_scale.ROOT / 'runtime'
        manifest_dir.mkdir(parents=True)
        (manifest_dir / 'compiled.json').write_bytes(manifest.read_bytes())
        config = argparse.Namespace(axis='server', group=group, profile='cpu2', budget_gib=4,
                                    key_count=1, port_offset=8000, stripes=None)
        case = run_scale.Case(config, 3, 2, 1, cp)
        result = {'state_timeout_seconds': 25, 'scope': 'eventual functional state in separate regression'}
        try:
            verify(case, result)
            result['result'] = 'PASS'
        except Exception as error:
            result.update(result='FAIL', reason=repr(error))
            failed = True
        finally:
            case.job.close()
            for proc in case.procs:
                proc.wait(timeout=10)
            for stream in case.handles:
                stream.close()
            result['owned_jvms_exited'] = all(proc.poll() is not None for proc in case.procs)
            (case.out / 'business-result.json').write_text(json.dumps(result, indent=2))
        print(group, result, flush=True)
    if failed:
        raise SystemExit(1)


if __name__ == '__main__':
    main()

