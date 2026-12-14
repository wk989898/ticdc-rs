"""Decode test relay commands without inferring values from downstream data."""
import struct

MAX_PACKET = 0xffffff

def separators(sql, token):
    quote=None;i=0
    while i<len(sql):
        c=sql[i]
        if quote:
            if c=='\\' and quote!='`':i+=2;continue
            if c==quote:
                if i+1<len(sql) and sql[i+1]==quote:i+=2;continue
                quote=None
        elif c in "'\"`":quote=c
        elif c=='#' or sql[i:i+2]=='--' and (i+2==len(sql) or sql[i+2].isspace()):
            end=sql.find('\n',i);i=len(sql) if end<0 else end;continue
        elif sql[i:i+2]=='/*':
            end=sql.find('*/',i+2);i=len(sql) if end<0 else end+2;continue
        elif c==token:yield i
        i+=1

def split_sql(sql):
    result=[];start=0
    for end in separators(sql,';'):
        if sql[start:end].strip():result.append(sql[start:end].strip())
        start=end+1
    if sql[start:].strip():result.append(sql[start:].strip())
    return result

def substitute(sql,values):
    positions=list(separators(sql,'?'));assert len(positions)==len(values),(sql,len(positions),len(values))
    result=[];start=0
    for end,value in zip(positions,values):result.extend([sql[start:end],value]);start=end+1
    result.append(sql[start:]);return ''.join(result)

class Cursor:
    def __init__(self,data):self.data=data;self.offset=0
    def take(self,n):
        value=self.data[self.offset:self.offset+n];assert len(value)==n,('truncated MySQL message',n,self.offset,len(self.data));self.offset+=n;return value
    def integer(self,n,signed=False):return int.from_bytes(self.take(n),'little',signed=signed)
    def length(self):
        first=self.integer(1)
        if first<251:return first
        assert first in [252,253,254],first
        return self.integer({252:2,253:3,254:8}[first])
    def string(self):return self.take(self.length())

def sql_string(value):
    try:text=value.decode('utf8')
    except UnicodeDecodeError:return "CONVERT(X'"+value.hex()+"' USING utf8mb4)"
    escapes={'\0':r'\0','\n':r'\n','\r':r'\r','\b':r'\b','\t':r'\t','\x1a':r'\Z','\\':r'\\',"'":"''"}
    return "'"+''.join(escapes.get(c,c)for c in text)+"'"

def execute(body,statement,long_data):
    assert body[0]==23
    data=Cursor(body[10:]);count=statement['count'];nulls=data.take((count+7)//8);values=[]
    if count:
        new=data.integer(1)
        if new:statement['types']=[tuple(data.take(2))for _ in range(count)]
        assert len(statement.get('types',[]))==count,statement
    for i,(kind,flags)in enumerate(statement.get('types',[])):
        if nulls[i//8]&(1<<(i%8)) or kind==6:values.append('NULL');continue
        if kind in [1,2,3,8,9,13]:values.append(str(data.integer({1:1,2:2,3:4,8:8,9:4,13:2}[kind],signed=not flags&128)))
        elif kind in [4,5]:values.append(repr(struct.unpack('<f'if kind==4 else'<d',data.take(4 if kind==4 else 8))[0]))
        elif kind in [7,10,11,12]:
            value=Cursor(data.take(data.integer(1)));n=len(value.data)
            if kind==11:
                if n:
                    negative=value.integer(1);hours=value.integer(4)*24+value.integer(1);minutes=value.integer(1);seconds=value.integer(1);fraction=f'.{value.integer(4):06}'if n==12 else'';literal=f"{'-'if negative else''}{hours:02}:{minutes:02}:{seconds:02}{fraction}"
                else:literal='00:00:00'
            else:
                literal=f'{value.integer(2):04}-{value.integer(1):02}-{value.integer(1):02}'if n else'0000-00-00'
                if kind!=10:
                    literal+=' '+(f'{value.integer(1):02}:{value.integer(1):02}:{value.integer(1):02}'if n>=7 else'00:00:00')
                    if n==11:literal+=f'.{value.integer(4):06}'
            values.append("'"+literal+"'")
        else:
            raw=long_data[i]if i in long_data else data.string()
            if kind in [0,246]:values.append(raw.decode('ascii'))
            elif kind in [249,250,251,252,16,255]:values.append("X'"+raw.hex()+"'")
            else:values.append(sql_string(raw))
    assert data.offset==len(data.data),('unused execute bytes',data.offset,len(data.data),statement)
    return substitute(statement['sql'],values),values

def encode(body,sequence=0):
    result=[]
    for offset in range(0,len(body)+1,MAX_PACKET):
        part=body[offset:offset+MAX_PACKET];result.append(len(part).to_bytes(3,'little')+bytes([sequence%256])+part);sequence+=1
        if len(part)<MAX_PACKET:break
    return b''.join(result)

def ok_status(body):
    if not body or body[0]!=0:return None
    data=Cursor(body[1:]);data.length();data.length();return data.integer(2)
