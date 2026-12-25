"""A local read-only S3 transport used by the legacy redo compatibility test."""
import http.client
import http.server
import threading
import urllib.parse
from s3_test import Storage

class ReadOnlyProxy:
    def __init__(self,endpoint,port):
        target=urllib.parse.urlsplit(endpoint)
        assert target.scheme=='http' and target.hostname in ['127.0.0.1','localhost']
        self.url=f'http://127.0.0.1:{port}';self.requests=[];self.before_get=None;self.before_metadata_end=None;self.truncate_logs=False
        owner=self
        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version='HTTP/1.1'
            def log_message(self,*args):pass
            def request(self):
                entry=dict(method=self.command,path=urllib.parse.urlsplit(self.path).path,range=self.headers.get('Range'),if_match=self.headers.get('If-Match'))
                owner.requests.append(entry)
                if self.command not in ['GET','HEAD']:
                    self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
                if owner.before_get and self.command=='GET':owner.before_get(urllib.parse.unquote(urllib.parse.urlsplit(self.path).path))
                connection=http.client.HTTPConnection(target.hostname,target.port,timeout=60)
                try:
                    connection.request(self.command,self.path,headers=dict(self.headers))
                    response=connection.getresponse();entry['status']=response.status;self.send_response(response.status)
                    for key,value in response.getheaders():
                        if key.lower() not in ['transfer-encoding','connection','server','date']:self.send_header(key,value)
                    self.send_header('Connection','close');self.end_headers()
                    if self.command!='HEAD':
                        decoded=urllib.parse.unquote(urllib.parse.urlsplit(self.path).path)
                        if owner.before_metadata_end and decoded.endswith('.meta') and response.status==200:
                            data=response.read();assert len(data)<=65536
                            self.wfile.write(data[:-1]);owner.before_metadata_end(decoded);self.wfile.write(data[-1:])
                            self.close_connection=True;return
                        remaining=int(response.getheader('Content-Length','0'))
                        truncate=owner.truncate_logs and urllib.parse.urlsplit(self.path).path.endswith('.log') and response.status in [200,206]
                        if truncate and owner.truncate_logs=='once':owner.truncate_logs=False
                        if truncate:entry['truncated']=True
                        if truncate:remaining=max(0,remaining-4)
                        while True:
                            chunk=response.read(65536)
                            if not chunk:break
                            if truncate:
                                chunk=chunk[:remaining];remaining-=len(chunk)
                            if chunk:self.wfile.write(chunk)
                    self.close_connection=True
                finally:connection.close()
            do_GET=do_HEAD=do_PUT=do_POST=do_DELETE=request
        self.server=http.server.ThreadingHTTPServer(('127.0.0.1',port),Handler)
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
    def close(self):self.server.shutdown();self.server.server_close();self.thread.join(timeout=10)
