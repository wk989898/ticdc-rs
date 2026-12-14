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
    args=sys.argv[1:]
    kind=Path(sys.argv[0]).name
    if kind not in ['tidb-server','tikv-server']:raise ValueError('unsupported component wrapper name')
    target='/opt/bin/'+kind
    if any(a in ['--version','-V','--help','-h'] for a in args):
        os.execv(target,[kind,*args])
    source=None
    for i,arg in enumerate(args):
        if arg in ['-config','--config','-C']:
            source=Path(args[i+1]);del args[i:i+2];break
        if arg.startswith(('-config=','--config=','-C=')):
            source=Path(arg.split('=',1)[1]);del args[i];break
    config=tomllib.loads(source.read_text()) if source else {}
    component='TIDB' if kind=='tidb-server' else 'TIKV'
    overrides=json.loads(os.environ['TICDC_TEST_'+component+'_CONFIG_OVERRIDES'])
    merge(config,overrides)
    if source:output=Path(str(source)+f'.runtime-{os.getpid()}.toml')
    else:
        fd,name=tempfile.mkstemp(prefix=kind+'-runtime-',suffix='.toml');os.close(fd);output=Path(name)
    system_variables=json.loads(os.environ.get('TICDC_TEST_TIDB_SYSTEM_VARIABLES','{}')) if component=='TIDB' else {}
    bootstrap=None
    if system_variables:
        if config.get('initialize-sql-file'):raise ValueError('explicit system variables conflict with existing bootstrap SQL')
        statements=[]
        for name,value in system_variables.items():
            if not re.fullmatch('[a-z][a-z0-9_]*',name):raise ValueError('invalid global variable name')
            if not isinstance(value,(int,bool)):raise ValueError('test global variable overrides require integer or boolean values')
            statements.append('SET GLOBAL '+name+' = '+str(int(value))+';')
        bootstrap=Path(str(output)+'.bootstrap.sql')
        bootstrap.write_text('\n'.join(statements)+'\n')
        config['initialize-sql-file']=str(bootstrap)
    encoded='\n'.join(toml(config))+'\n'
    assert tomllib.loads(encoded)==config
    output.write_text(encoded)
    receipt=dict(original_config=str(source),effective_config=str(output),sha256=hashlib.sha256(encoded.encode()).hexdigest(),overrides=overrides)
    if bootstrap:receipt.update(system_variables=system_variables,bootstrap_sql=str(bootstrap),bootstrap_sha256=hashlib.sha256(bootstrap.read_bytes()).hexdigest())
    log=Path(os.environ['OUT_DIR'])/(component.lower()+'-runtime-overrides.jsonl')
    with log.open('a') as f:f.write(json.dumps(receipt)+'\n')
    os.execv(target,[kind,*args,'--config',str(output)])


if __name__=='__main__':main()
