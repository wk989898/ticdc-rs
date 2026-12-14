"""Disposable S3 test helpers: direct inspection and signed-request fault proxy."""
import hashlib
import http.client
import http.server
import json
import threading
import urllib.parse
import boto3

class Storage:
    def __init__(self,endpoint,bucket,access,secret,region='us-east-1'):
        self.endpoint,self.bucket,self.region=endpoint,bucket,region
        self.s3=boto3.client('s3',endpoint_url=endpoint,aws_access_key_id=access,aws_secret_access_key=secret,region_name=region)
    def uri(self,prefix,endpoint=None):
        params=dict(endpoint=endpoint or self.endpoint,region=self.region,**{'force-path-style':'true'})
        if params['endpoint'].startswith('http:'):params['allow-http']='true'
        return f's3://{self.bucket}/{prefix}?'+urllib.parse.urlencode(params)
    def prefix(self,uri):return urllib.parse.unquote(urllib.parse.urlsplit(uri).path).strip('/')
    def key(self,uri,name):return self.prefix(uri)+'/'+name
    def get(self,uri,name):return self.s3.get_object(Bucket=self.bucket,Key=self.key(uri,name))['Body'].read()
    def put(self,uri,name,data):self.s3.put_object(Bucket=self.bucket,Key=self.key(uri,name),Body=data)
    def exists(self,uri,name):
        try:self.s3.head_object(Bucket=self.bucket,Key=self.key(uri,name));return True
        except self.s3.exceptions.ClientError as error:
            if error.response['Error']['Code'] in ['404','NoSuchKey']:return False
            raise
    def root(self,uri):return json.loads(self.get(uri,'_ticdc_rs/control.json'))
    def meta(self,uri):return self.root(uri).get('meta')
    def objects(self,uri):
        prefix=self.prefix(uri)+'/'
        return [v['Key'][len(prefix):] for page in self.s3.get_paginator('list_objects_v2').paginate(Bucket=self.bucket,Prefix=prefix) for v in page.get('Contents',[])]
    def catalog(self,uri):
        chain=[];pointer=self.root(uri)['head'];seen=set()
        while pointer:
            assert pointer['key'] not in seen and len(chain)<=128,pointer
            seen.add(pointer['key']);data=self.get(uri,pointer['key']);assert hashlib.sha256(data).hexdigest()==pointer['sha']
            delta=json.loads(data);chain.append(delta);pointer=delta['previous']
        files={}
        for delta in reversed(chain):
            for name in delta['removed']:files.pop(name,None)
            for segment in delta['added']:files[segment['name']]=segment
        return files
    def native_meta(self,uri):
        meta=self.meta(uri);raw=self.get(uri,f"ticdc-rs_default_{meta['id']}_meta_{meta['id']}.meta")
        offset=0
        def value():
            nonlocal offset
            mark=raw[offset];offset+=1
            if mark<=127:return mark
            if 0xa0<=mark<=0xbf:
                size=mark&31;result=raw[offset:offset+size].decode();offset+=size;return result
            if 0x80<=mark<=0x8f:return {value():value() for _ in range(mark&15)}
            if mark in [0xcc,0xcd,0xce,0xcf]:
                size=1<<(mark-0xcc);result=int.from_bytes(raw[offset:offset+size],'big');offset+=size;return result
            raise AssertionError(('unexpected native meta field',mark))
        result=value();assert offset==len(raw);return result

class FaultProxy:
    def __init__(self,endpoint,port):
        target=urllib.parse.urlsplit(endpoint);assert target.scheme=='http' and target.hostname in ['127.0.0.1','localhost']
        self.url=f'http://127.0.0.1:{port}';self.mode=None;self.old_head=None;self.hit=threading.Event();self.release=threading.Event();self.candidate=None;self.guard=threading.Lock()
        self.parts_active=0;self.parts_peak=0;self.multipart_events=[]
        owner=self
        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version='HTTP/1.1'
            def log_message(self,*args):pass
            def request(self):
                data=self.rfile.read(int(self.headers.get('Content-Length','0')))
                query=urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query,keep_blank_values=True)
                part=self.command=='PUT' and 'partNumber' in query
                with owner.guard:
                    if part:
                        owner.parts_active+=1;owner.parts_peak=max(owner.parts_peak,owner.parts_active)
                    if part or 'uploadId' in query or 'uploads' in query:
                        owner.multipart_events.append(dict(method=self.command,part=query.get('partNumber'),upload=query.get('uploadId')))
                if part and owner.mode=='multipart-hold':
                    owner.hit.set();owner.release.wait(timeout=10)
                first=False
                if owner.mode=='storage-late-index' and self.command=='PUT' and urllib.parse.urlsplit(self.path).path.endswith('.index'):
                    with owner.guard:
                        first=not owner.hit.is_set()
                        if first:owner.hit.set()
                    if first:
                        # A gateway can fail a request while its upstream work
                        # remains in flight. Let the SDK retry successfully,
                        # then deliver the old conditional write afterwards.
                        payload=b'upstream request delayed by storage fault test'
                        self.send_response(503);self.send_header('Content-Length',str(len(payload)));self.send_header('Connection','close');self.end_headers();self.wfile.write(payload);self.wfile.flush();self.close_connection=True
                        owner.release.wait(timeout=30)
                blocked=owner.mode=='all' or (self.command=='PUT' and (
                    (owner.mode=='storage-index' and urllib.parse.urlsplit(self.path).path.endswith('.index')) or
                    (owner.mode=='storage-metadata' and urllib.parse.urlsplit(self.path).path.endswith('/metadata'))))
                blocked=blocked or (owner.mode=='multipart-fail' and part) or (owner.mode=='multipart-complete' and self.command=='POST' and 'uploadId' in query)
                if owner.mode=='publish' and self.command=='PUT' and urllib.parse.urlsplit(self.path).path.endswith('/_ticdc_rs/control.json'):
                    candidate=json.loads(data)
                    if candidate['head']!=owner.old_head:owner.candidate=candidate;blocked=True
                if owner.mode=='promote' and self.command=='PUT' and urllib.parse.urlsplit(self.path).path.endswith('.log') and self.headers.get('x-amz-copy-source'):blocked=True
                if blocked:
                    owner.hit.set()
                    if owner.mode not in ['all','multipart-fail','multipart-complete']:owner.release.wait(timeout=30)
                    payload=b'fault injected by redo S3 integration test'
                    try:self.send_response(403 if owner.mode in ['multipart-fail','multipart-complete'] else 503);self.send_header('Content-Length',str(len(payload)));self.send_header('Connection','close');self.end_headers();self.wfile.write(payload)
                    except (BrokenPipeError,ConnectionResetError):pass
                    if part:
                        with owner.guard:owner.parts_active-=1
                    self.close_connection=True;return
                conn=http.client.HTTPConnection(target.hostname,target.port or 80,timeout=30)
                try:
                    headers={k:v for k,v in self.headers.items() if k.lower() not in ['connection','transfer-encoding']}
                    conn.request(self.command,self.path,body=data,headers=headers);response=conn.getresponse();payload=response.read()
                    if first:
                        owner.candidate=dict(status=response.status,if_match=self.headers.get('If-Match'),if_none_match=self.headers.get('If-None-Match'))
                        return
                    self.send_response(response.status)
                    for key,val in response.getheaders():
                        if key.lower() not in ['connection','transfer-encoding','content-length']:self.send_header(key,val)
                    self.send_header('Content-Length',response.getheader('Content-Length','0') if self.command=='HEAD' else str(len(payload)))
                    self.send_header('Connection','close');self.end_headers()
                    if self.command!='HEAD':self.wfile.write(payload)
                except (BrokenPipeError,ConnectionResetError):pass
                finally:
                    conn.close();self.close_connection=True
                    if part:
                        with owner.guard:owner.parts_active-=1
            do_GET=do_PUT=do_POST=do_DELETE=do_HEAD=request
        self.server=http.server.ThreadingHTTPServer(('127.0.0.1',port),Handler);self.server.daemon_threads=True
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
    def arm(self,mode,old_head=None):self.old_head=old_head;self.candidate=None;self.hit.clear();self.release.clear();self.mode=mode
    def clear(self):self.mode=None;self.release.set()
    def close(self):self.clear();self.server.shutdown();self.server.server_close();self.thread.join(timeout=10)

def main(tests=None):
    """Own and clean a disposable MinIO, or use an explicit local test bucket."""
    import os
    import pathlib
    import signal
    import subprocess
    import tempfile
    import time
    import urllib.request
    root=pathlib.Path(__file__).resolve().parents[3]
    run=pathlib.Path(tempfile.mkdtemp(prefix='s3-lab.',dir=root/'.demo'))
    env=os.environ.copy();proc=None;log=None
    def interrupted(*args):raise SystemExit(143)
    signal.signal(signal.SIGTERM,interrupted)
    try:
        if 'S3_TEST_ENDPOINT' not in env:
            offset=int(env.get('PORT_OFFSET','0'))
            endpoint=f'http://127.0.0.1:{19000+offset}'
            env.update(S3_TEST_ENDPOINT=endpoint,S3_TEST_BUCKET='redo-tests',
                AWS_ACCESS_KEY_ID='ticdc-rs-test',AWS_SECRET_ACCESS_KEY='ticdc-rs-test-password',AWS_REGION='us-east-1')
            child=dict(env,MINIO_ROOT_USER=env['AWS_ACCESS_KEY_ID'],MINIO_ROOT_PASSWORD=env['AWS_SECRET_ACCESS_KEY'])
            log=open(run/'minio.log','w')
            proc=subprocess.Popen([env.get('MINIO_BINARY','minio'),'server',str(run/'data'),'--address',f'127.0.0.1:{19000+offset}','--console-address',f'127.0.0.1:{19001+offset}'],env=child,stdout=log,stderr=log)
            for _ in range(300):
                assert proc.poll() is None,run
                try:
                    with urllib.request.urlopen(endpoint+'/minio/health/ready',timeout=1) as response:
                        if response.status==200:break
                except (OSError,TimeoutError):pass
                time.sleep(.1)
            else:raise AssertionError(('MinIO startup timed out',run))
            Storage(endpoint,env['S3_TEST_BUCKET'],env['AWS_ACCESS_KEY_ID'],env['AWS_SECRET_ACCESS_KEY']).s3.create_bucket(Bucket=env['S3_TEST_BUCKET'])
        if tests is None:
            tests=['redo-multipart','redo-compression','native-s3-options','native-redo','redo-s3','managed-redo-s3','redo-fencing','ddl-derived-s3','integrity-s3','exchange-s3']
            if env.get('SERVER_MYSQL')=='1':tests.append('redo-s3-ddl')
        for name in tests:
            child=dict(env,CONTROL_TEST_KIND=name)
            test=subprocess.Popen(['python3', '-B', str(root/'tests/scenarios/run.py'), f'{name}-test.py'],env=child)
            try:
                code=test.wait()
                if code:raise subprocess.CalledProcessError(code,test.args)
            finally:
                if test.poll() is None:
                    test.send_signal(signal.SIGINT)
                    try:test.wait(timeout=45)
                    except subprocess.TimeoutExpired:test.kill();test.wait(timeout=10)
    finally:
        if proc is not None:
            proc.terminate()
            try:proc.wait(timeout=15)
            except subprocess.TimeoutExpired:proc.kill();proc.wait(timeout=5)
        if log:log.close()

if __name__=='__main__':main()
