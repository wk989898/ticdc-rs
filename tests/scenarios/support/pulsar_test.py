"""Helpers for an explicitly owned Pulsar integration broker."""
import json
import urllib.request
import urllib.error
import urllib.parse

class Broker:
    def __init__(self,url):self.url=url.rstrip('/')
    def request(self,method,path,body=None,expected=(200,204)):
        data=None if body is None else json.dumps(body).encode()
        request=urllib.request.Request(self.url+path,method=method,data=data,headers={'Content-Type':'application/json'})
        try:response=urllib.request.urlopen(request,timeout=20)
        except urllib.error.HTTPError as e:response=e
        data=response.read();assert response.status in expected,(method,path,response.status,data)
        return json.loads(data) if data else None
    def path(self,topic):
        assert topic.startswith('persistent://'),topic
        tenant,namespace,local=topic[len('persistent://'):].split('/',2)
        return '/admin/v2/persistent/'+urllib.parse.quote(tenant,safe='')+'/'+urllib.parse.quote(namespace,safe='')+'/'+urllib.parse.quote(local,safe='')
    def create(self,topic,partitions=3):self.request('PUT',self.path(topic)+'/partitions',partitions,expected=(204,409))
    def stats(self,topic):
        meta=self.request('GET',self.path(topic)+'/partitions')
        suffix='/partitioned-stats?perPartition=true' if meta['partitions'] else '/stats'
        return self.request('GET',self.path(topic)+suffix)
    def unload(self,topic):self.request('PUT',self.path(topic)+'/unload')
