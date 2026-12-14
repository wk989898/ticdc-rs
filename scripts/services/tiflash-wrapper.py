#!/usr/bin/python3
"""Apply explicit test-environment overrides without editing upstream fixtures."""
import hashlib
import json
import math
import os
import re
from pathlib import Path
import sys
import tempfile
import tomllib


def merge(target, overrides):
    for key, value in overrides.items():
        if isinstance(value, dict):
            previous=target.setdefault(key,{})
            if not isinstance(previous,dict):raise ValueError('configuration table conflicts with scalar')
            merge(previous,value)
        else:target[key]=value


def scalar(value):
    if value is None or isinstance(value,dict):raise ValueError('unsupported TOML scalar')
    if isinstance(value,float) and not math.isfinite(value):raise ValueError('non-finite TOML override')
    if isinstance(value,list):return '['+','.join(scalar(v) for v in value)+']'
    return json.dumps(value,ensure_ascii=False)


def toml(table,path=()):
    result=[]
    if path:result.append('['+'.'.join(json.dumps(k) for k in path)+']')
    result.extend(json.dumps(k)+' = '+scalar(v) for k,v in table.items() if not isinstance(v,dict))
    for k,v in table.items():
        if isinstance(v,dict):result.extend(toml(v,path+(k,)))
    return result


def main():
    args = sys.argv[1:]
    target = '/opt/bin/tiflash'
    if not args or args[0] != 'server' or any(a in ['--help', '-h'] for a in args):
        os.execv(target, ['tiflash', *args])
    if os.environ.get('TICDC_TEST_TIFLASH_PROXY_RESERVE_MIB') != '0':
        raise ValueError('this wrapper only supports the explicit zero-reserve resource setting')
    sources = []
    for i, arg in enumerate(args):
        if arg == '--config-file':
            if i + 1 >= len(args): raise ValueError('missing TiFlash config path')
            sources.append((i, Path(args[i + 1]), False))
        elif arg.startswith('--config-file='):
            sources.append((i, Path(arg.split('=', 1)[1]), True))
    if len(sources) != 1: raise ValueError('expected exactly one TiFlash server config')
    index, source, joined = sources[0]
    root = Path(os.environ['OUT_DIR']).resolve(strict=True)
    def owned_file(path):
        if path.is_symlink() or not path.is_file() or not path.resolve().is_relative_to(root):
            raise ValueError('config must be a regular generated file inside the owned output')
        return path.resolve()
    source = owned_file(source)
    main_bytes = source.read_bytes()
    original = tomllib.loads(main_bytes.decode())
    proxy = original['flash']['proxy']
    proxy_source = Path(proxy['config'])
    if not proxy_source.is_absolute(): proxy_source = source.parent / proxy_source
    proxy_source = owned_file(proxy_source)
    proxy_bytes = proxy_source.read_bytes()
    effective_proxy = tomllib.loads(proxy_bytes.decode())
    overrides = {'storage': {'reserve-space': '0MB'}}
    wal_mib = os.environ.get('TICDC_TEST_TIFLASH_PROXY_MAX_WAL_MIB')
    if wal_mib is not None:
        if not wal_mib.isdecimal() or not 1 <= int(wal_mib) <= 64:
            raise ValueError('proxy max WAL must be an explicit integer from 1 to 64 MiB')
        overrides['rocksdb'] = {'max-total-wal-size': str(int(wal_mib)) + 'MB'}
    merge(effective_proxy, overrides)
    proxy_output = Path(str(proxy_source) + f'.reserve-{os.getpid()}.toml')
    main_output = Path(str(source) + f'.reserve-{os.getpid()}.toml')
    if proxy_output.exists() or main_output.exists(): raise ValueError('effective config already exists')
    proxy_text = '\n'.join(toml(effective_proxy)) + '\n'
    assert tomllib.loads(proxy_text) == effective_proxy
    with proxy_output.open('x') as f: f.write(proxy_text)
    effective_main = tomllib.loads(main_bytes.decode())
    effective_main['flash']['proxy']['config'] = str(proxy_output)
    main_text = '\n'.join(toml(effective_main)) + '\n'
    assert tomllib.loads(main_text) == effective_main
    with main_output.open('x') as f: f.write(main_text)
    assert source.read_bytes() == main_bytes and proxy_source.read_bytes() == proxy_bytes
    receipt = dict(original_config=str(source), original_config_sha256=hashlib.sha256(main_bytes).hexdigest(),
        original_proxy_config=str(proxy_source), original_proxy_sha256=hashlib.sha256(proxy_bytes).hexdigest(),
        effective_config=str(main_output), effective_config_sha256=hashlib.sha256(main_text.encode()).hexdigest(),
        effective_proxy_config=str(proxy_output), effective_proxy_sha256=hashlib.sha256(proxy_text.encode()).hexdigest(),
        proxy_overrides=overrides, original_configs_unchanged=True,
        data_directory=proxy['data-dir'], data_directory_unchanged=effective_main['flash']['proxy']['data-dir'] == proxy['data-dir'])
    with (root / 'tiflash-proxy-reserve-overrides.jsonl').open('a') as f: f.write(json.dumps(receipt) + '\n')
    if joined: args[index] = '--config-file=' + str(main_output)
    else: args[index + 1] = str(main_output)
    os.execv(target, ['tiflash', *args])


if __name__ == '__main__': main()
