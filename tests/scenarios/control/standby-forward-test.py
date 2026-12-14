#!/usr/bin/env python3
"""Real standby/etcd discovery forwarding against an instrumented HTTP owner."""
import hashlib
import http.server
import socket
import threading
from control_test import *

port += 30
checks, observed = [], []
receipt = dict(completed=False, checks=checks, scope='standby HTTP transport; synthetic owner, real etcd registration')
binary_hash = hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest()


class Owner(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def do_PATCH(self):
        body = b''
        if self.headers.get('Transfer-Encoding') == 'chunked':
            while True:
                length = int(self.rfile.readline().strip().split(b';')[0], 16)
                if length == 0:
                    assert self.rfile.readline() == b'\r\n'
                    break
                body += self.rfile.read(length)
                assert self.rfile.read(2) == b'\r\n'
        else:
            body = self.rfile.read(int(self.headers.get('Content-Length','0')))
        value = dict(method=self.command, path=self.path, headers=list(self.headers.items()),
            body_sha256=hashlib.sha256(body).hexdigest(), bytes=len(body))
        observed.append(value)
        if self.path == '/uncertain':
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
            self.connection.close()
            return
        payload = json.dumps(value).encode()
        self.send_response(302 if self.path == '/redirect' else 207)
        self.send_header('Content-Length',str(len(payload)))
        self.send_header('Connection','close, x-owner-hop')
        self.send_header('x-owner-hop','must-be-stripped')
        self.send_header('x-owner-end','kept')
        self.send_header('Location','http://127.0.0.1:1/unreachable')
        self.end_headers()
        self.wfile.write(payload)
        self.close_connection = True


def check(text):
    checks.append(text)
    print('PASS: standby HTTP forwarding',text,flush=True)


http_owner = http.server.ThreadingHTTPServer(('127.0.0.1',0),Owner)
http_owner.daemon_threads = True
thread = threading.Thread(target=http_owner.serve_forever,daemon=True)
thread.start()
prefix = f'/tidb/cdc/{cdc_cluster}/__cdc_meta__'
owner_key, capture_key = prefix+'/owner/fixture', prefix+'/capture/fixture'


def send(path, body=b'', headers=None):
    connection = http.client.HTTPConnection('127.0.0.1',port,timeout=10)
    try:
        connection.request('PATCH',path,body,headers or {})
        response = connection.getresponse()
        return response.status, dict(response.getheaders()), json.loads(response.read())
    finally:
        connection.close()


try:
    etcd_request('put',dict(key=encoded(owner_key),value=encoded('fixture')))
    etcd_request('put',dict(key=encoded(capture_key),value=encoded(json.dumps(
        dict(id='fixture',address=f'127.0.0.1:{http_owner.server_port}')))))
    log = open(run/'server-0.log','w')
    proc = subprocess.Popen([str(root/'target/debug/ticdc-rs'),'server','--listen',f'127.0.0.1:{port}',
        '--data-dir',str(run/'state'),'--cluster-id',cdc_cluster],env=base,stdout=log,stderr=log)
    servers.append((proc,log))
    def ready():
        assert proc.poll() is None,run
        try:
            with urllib.request.urlopen(f'http://127.0.0.1:{port}/api/v2/status',timeout=1) as response:
                value=json.load(response)
                return value['pid']==proc.pid and not value['is_owner']
        except OSError:
            return False
    wait(ready,'standby transport startup')
    for path in ['/api/v2/status','/status']:
        connection=http.client.HTTPConnection('127.0.0.1',port,timeout=5)
        connection.request('POST',path,b'{}')
        response=connection.getresponse()
        assert response.status==405 and set(response.getheader('Allow').split(','))=={'GET','HEAD'}
        response.read();connection.close()
    assert not observed
    check('local status rejects mutating methods with 405 and never forwards them to the owner')
    payload=b'\0\xffraw-body-'*30000
    path='/echo%2Fraw?x=a%2Bb&x=%FF&empty='
    code,headers,value=send(path,payload,{'Authorization':'Bearer forwarding-fixture',
        'Connection':'close, x-client-hop','x-client-hop':'must-be-stripped',
        'x-client-end':'kept','TiCDC-ForwardTimes':'1'})
    assert code==207 and value['path']==path and value['method']=='PATCH',value
    assert value['bytes']==len(payload) and value['body_sha256']==hashlib.sha256(payload).hexdigest(),value
    forwarded={k.lower():v for k,v in value['headers']}
    assert forwarded['authorization']=='Bearer forwarding-fixture' and forwarded['x-client-end']=='kept'
    assert 'x-client-hop' not in forwarded and forwarded['ticdc-forwardtimes']=='2'
    assert forwarded['ticdc-forwardfrom'] != 'fixture' and forwarded['host']==f'127.0.0.1:{http_owner.server_port}'
    returned={k.lower():v for k,v in headers.items()}
    assert returned['x-owner-end']=='kept' and 'x-owner-hop' not in returned
    check('streams arbitrary binary bodies with method, raw query, authorization and incremented hop headers; strips hop headers in both directions')
    code,_,value=send('http://untrusted.invalid/echo%2Fabsolute?q=%2B')
    assert code==207 and value['path']=='/echo%2Fabsolute?q=%2B',value
    check('absolute-form request targets retain only path and query when forwarding to the registered coordinator')
    code,headers,_=send('/redirect')
    assert code==302 and headers['location']=='http://127.0.0.1:1/unreachable'
    check('preserves a coordinator redirect without following it')
    before=len(observed)
    code,_,_=send('/uncertain',b'mutating operation accepted by owner')
    assert code==500,code
    time.sleep(.2)
    assert len(observed)==before+1 and observed[-1]['path']=='/uncertain',observed
    check('does not replay a mutating request when the owner closes after receiving its entire body')
    stop(proc)
    receipt['completed']=True
except BaseException as error:
    receipt['error']=repr(error)
    raise
finally:
    cleanup()
    for key_path in [owner_key,capture_key]:
        etcd_request('deleterange',dict(key=encoded(key_path)))
    http_owner.shutdown();http_owner.server_close();thread.join(timeout=10)
    receipt.update(binary_sha256=binary_hash,binary_unchanged=binary_hash==hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest(),
        observed_requests=observed,controller_exit_codes=[p.poll() for p,_ in servers],
        owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
