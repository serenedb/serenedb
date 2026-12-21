import http.client
import json
import os
import psycopg
import base64

host=os.environ['SDB_DRV_HOST']
conn=http.client.HTTPConnection(host,int(os.environ['SDB_DRV_ES_PORT']),timeout=15)
def request(method,url,body=b'',mime='application/json'):
    headers={'Authorization':'Basic '+base64.b64encode(b'postgres:').decode(),'Content-Type':mime}
    conn.request(method,url,body,headers)
    response=conn.getresponse()
    return response.status,json.loads(response.read())

def one(url,payload):
    return request('POST',url,bytes(payload),'application/x-ndjson')

styles=[(',',':'),(', ',': '),('\t,\t','\t:\t'),(' , ',' : ')]
tails=['abc',' \t','a","other":"b','a\\b','é','\x7f','α','\u00a0','Q " test','🌊','x'*502]
for bare in (True,False):
    name='probe'+str(int(bare))
    mapping={'mappings':{'properties':{'title':{'type':'keyword'},'year':{'type':'integer'}}}}
    assert request('PUT','/'+name,json.dumps(mapping).encode())[0]==200
    url='/_bulk' if bare else '/'+name+'/_bulk'
    target={'_index':name} if bare else {}
    first=json.dumps({'index':{'_id':'ok',**target}},separators=styles[0]).encode()
    for bad in (b'a\\q',b'a\tb',b'a\x00x',b'\xff',b'a","bogus":"b',b'ab"z'):
        payload=first+b'\n{}\n'+first.replace(b'"ok"',b'"'+bad+b'"')+b'\n{}\n'
        status,data=one(url,payload)
        assert status==400 and 'line [3]' in data['error']['reason'],(status,data)
        assert request('GET','/'+name+'/_count')[1]['count']==0
    payload=bytearray()
    expected=[]
    for i in range(34000):
        op='create' if (i//41)%2 else 'index'
        key=f'{i}-'+tails[i%len(tails)]
        params={**target,'_id':key} if (i//31)%2 else {'_id':key,**target}
        if i%29 in (10,11,12):
            del params['_id']
            key=None
        elif i%23==0:
            params['_id']=i
            key=str(i)
        sep=styles[(i//13)%len(styles)]
        raw=json.dumps({op:params},ensure_ascii=bool(i%2),separators=sep)
        if i%53 in (7,8,9):
            raw=raw.replace('"_id"',r'"_\u0069d"')
        if i%67 in (4,5):
            raw=raw.replace('"index"',r'"i\u006edex"')
        if i%79==0 and i>0:
            payload+=b'\r\n'
        if i%31<15:
            raw='\t '+raw+' \t'
        doc={'payload':'z'*150}
        if i%2: doc['year']=i
        if i%3: doc['title']='abcdefghijklm' if i%7 else 'q'
        nl=b'\r\n' if i%5<2 else b'\n'
        payload+=raw.encode()+nl+json.dumps(doc).encode()+nl
        expected.append((op,key,doc))
    status,data=one(url,payload)
    assert status==200 and not data['errors'],(status,str(data)[:320])
    ids=[]
    for row,(op,key,doc) in zip(data['items'],expected,strict=True):
        ident=row[op]['_id']
        assert row[op]['_index']==name and row[op]['status']==201
        assert ident==key if key is not None else len(ident)==20
        ids.append(ident)
    assert len(set(ids))==len(ids)
    for offset in range(0,len(ids),500):
        status,docs=request('POST',f'/{name}/_mget',json.dumps({'ids':ids[offset:offset+500]}).encode())
        assert status==200
        assert [x['_source'] for x in docs['docs']]==[x[2] for x in expected[offset:offset+500]]
    with psycopg.connect(host=host,port=os.environ['SDB_DRV_PORT'],user='postgres',dbname='postgres') as pg:
        totals=pg.execute(f'select count(*), count(title), count(year), sum(year) from es.{name}').fetchone()
        assert tuple(map(int,totals))==(len(ids),sum('title' in d for _,_,d in expected),len(ids)//2,sum(range(1,len(ids),2)))
    print('bare',bare,'bad actions',6,'valid bytes',len(payload),'row counts and sum',totals,'read back',len(ids))
conn.close()
