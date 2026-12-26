"""Integration smoke test: no real user data, no network external to localhost."""
import csv, json, tempfile, subprocess, sys, time, urllib.request, urllib.error, re, socket
from pathlib import Path
ROOT=Path(__file__).resolve().parent
def run():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
    base=f'http://127.0.0.1:{port}'
    with tempfile.TemporaryDirectory() as tmp:
        log=Path(tmp)/'server.log'
        with log.open('wb') as out:
            proc=subprocess.Popen([sys.executable,str(ROOT/'server.py'),'--port',str(port),'--no-browser'],stdout=out,stderr=out)
            try:
                for _ in range(100):
                    try:
                        html=urllib.request.urlopen(base,timeout=2).read().decode();break
                    except OSError:time.sleep(.1)
                else:raise AssertionError('Server did not start')
                token=re.search(r'name="txscope-token" content="([^"]+)"',html)[1]
                def call(path,body=None,raw=None):
                    hdr={'X-TxScope-Token':token}
                    if body is not None:hdr['Content-Type']='application/json'
                    data=raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
                    req=urllib.request.Request(base+path,data=data,headers=hdr,method='PUT' if raw is not None else 'POST' if body is not None else 'GET')
                    try:
                        with urllib.request.urlopen(req,timeout=30) as f:
                            b=f.read()
                            return json.loads(b) if 'json' in f.headers['Content-Type'] else b
                    except urllib.error.HTTPError as ex:raise AssertionError(f'{path}: {ex.read().decode()}') from ex
                def upload(kind,slots,opts={}):
                    sid=call('/api/session',{'kind':kind})['id']
                    for slot,raw in slots.items():call(f'/api/upload?sid={sid}&slot={slot}',raw=raw.encode())
                    call(f'/api/import?sid={sid}',opts)
                    for _ in range(300):
                        state=call('/api/status?sid='+sid)
                        if state['state']!='running':break
                        time.sleep(.1)
                    assert state['state']=='ready',state
                    return sid
                cfg=call('/api/config');assert len(cfg['catalog'])==165
                for path in ['/app.js','/network.js','/style.css','/favicon.svg']:assert call(path)
                f=[];c=['txId,class'];ed=['txId1,txId2']
                for s in range(1,50):
                    for j in range(12):
                        ident=s*100+j; cls='1' if j<3 else '2' if j<9 else 'unknown'
                        c.append(f'{ident},{cls}');v=[((j*7+i*3+s)%17)/10+(1 if j<3 else 0) for i in range(165)]
                        f.append(','.join(map(str,[ident,s,*v])))
                        if j:ed.append(f'{ident-1},{ident}')
                sid=upload('elliptic',{'features':'\n'.join(f),'classes':'\n'.join(c),'edges':'\n'.join(ed)})
                def get(path,q=''):return call(f'/api/{path}?sid={sid}'+('&'+q if q else ''))
                assert sum(r['n'] for r in get('overview')['steps'])==588
                assert get('list','from=43&to=43&label=illicit')['total']==3
                assert len(get('card','id=4301')['features'])==165
                assert len(get('graph','id=4301&depth=2')['edges'])>=2
                g=get('graph','id=4303&depth=1&limit=1&priority=illicit')
                assert any(x['id']==4302 and x['label']=='illicit' for x in g['nodes'])
                assert g['coverage']['in']['illicit']==1
                assert get('list','from=43&to=43&label=licit&near=1')['total']==1
                assert get('list','from=43&to=43&limit=5&offset=5')['rows'][0]['id']==4305
                assert get('list','from=43&to=43&id=999999')['total']==0
                links=get('connections','id=4303&rows=1');assert links['total']==2 and len(links['rows'])==1
                assert links['rows'][0]['src_label']=='illicit'
                assert len(get('export','type=connections&id=4303').decode('utf-8-sig').splitlines())==3
                d=get('feature','feature=4&from=40&to=49');assert d['n']==120 and sum(sum(x['counts']) for x in d['hist'])==120
                q=get('queue','step=43&k=5&strategy=rule');assert len(q['rows'])==5 and sum(q['counts'].values())==5 and q['tie_min']<=q['counts']['illicit']<=q['tie_max']
                assert len(get('export','from=43&to=43').decode('utf-8-sig').splitlines())==13
                if cfg['packages']['sklearn']:
                    call(f'/api/train?sid={sid}',{'algorithm':'LR','features':'T18','train_end':30,'val_end':39,'fpr':5})
                    for _ in range(600):
                        st=get('status')
                        if st['model_state']!='running':break
                        time.sleep(.1)
                    assert st['model_state']=='ready',st['model_message']
                    assert st['model']['candidate']=='LR__T18'
                    assert len(get('queue','step=43&k=5&strategy=model')['rows'])==5
                    assert get('card','id=4301')['scores']
                    print('PASS: model training, validation/test, scoring and queue')
                else:print('SKIP: optional machine-learning libraries unavailable')
                call('/api/close?sid='+sid,{})
                print('PASS: Elliptic import, pagination, illicit filter, graph coverage, connections, features, rule, export')
                sid=upload('orbitaal',{'first':'SRC_ID,DST_ID,VALUE_SATOSHI,VALUE_USD\n1,2,100000000,600\n2,1,200000000,1200\n1,1,50000000,300\n1,0,5000,0.03\n0,2,400000000,2400','second':'SRC_ID,DST_ID,VALUE_SATOSHI,VALUE_USD\n1,2,300000000,1800\n3,2,100000000,600'},{'first':'2016-07-08','second':'2016-07-09'})
                d=get('overview');assert d['summary']['pairs']==5 and d['summary']['entities']==2
                assert get('list','day=2016-07-08')['total']==2
                z=get('card','day=2016-07-08&id=1');assert z['insat']==200000000 and z['outsat']==100000000 and z['feesat']==5000
                assert get('card','id=0')['service']
                assert len(get('graph','id=1&kind=all')['edges'])==4
                assert get('pairs','kind=peer')['total']==2
                for threshold in ('95','99','995'):
                    assert get('pairs','kind=peer&large='+threshold)['total']==1
                d=get('connections','id=1&kind=all&rows=2')
                assert d['total']==4 and len(d['rows'])==2
                assert len(get('export','type=connections&id=1&kind=all').decode('utf-8-sig').splitlines())==5
                assert get('connections','id=1&kind=peer&direction=in')['total']==1
                d=get('compare');assert next(x for x in d['overlap'] if x['kind']=='flow')['both']==1
                assert get('pair','src=1&dst=2')['delta']==200000000
                assert get('pair','src=2&dst=1')['values'][1] is None
                assert len(get('export','type=pairs&kind=peer').decode('utf-8-sig').splitlines())==3
                call('/api/close?sid='+sid,{})
                print('PASS: ORBITAAL import, graph, exact sums, categories, percentile filters, connections, comparison, CSV')
                sid=call('/api/session',{'kind':'orbitaal'})['id'];call('/api/upload?sid='+sid+'&slot=first',raw=b'invalid,columns\n1,2\n')
                call('/api/import?sid='+sid,{'first':'2016-07-08'})
                for _ in range(100):
                    st=get('status')
                    if st['state']!='running':break
                    time.sleep(.1)
                assert st['state']=='error'
                call('/api/close?sid='+sid,{})
                print('PASS: invalid CSV rejected')
            except BaseException:
                out.flush();print(log.read_text(errors='replace')[-10000:]);raise
            finally:
                proc.terminate();proc.wait(timeout=10)
def large_feature_test():
    from data import dbopen,build,feature_stats,graph,connections_query
    from contextlib import closing
    with tempfile.TemporaryDirectory() as tmp:
        tmp=Path(tmp);files={k:tmp/(k+'.csv') for k in ('features','classes','edges')}
        n=7000
        with files['features'].open('w',encoding='utf-8') as f,files['classes'].open('w',encoding='utf-8') as c:
            c.write('txId,class\n')
            for i in range(1,n+1):
                f.write(f'{i},1,{i}'+',0'*164+'\n');c.write(f'{i},{1 if i>n-100 else 2}\n')
        with files['edges'].open('w',encoding='utf-8') as e:
            e.write('txId1,txId2\n')
            for i in range(2,n+1):e.write(f'1,{i}\n')
        path=tmp/'data.sqlite';info=build(path,'elliptic',files,{},lambda x:None)
        with closing(dbopen(path)) as c:
            d=feature_stats(c,{'feature':'0'})
            assert d['n']==n and d['flag_count']==140 and len(d['flagged'])==140
            assert d['flagged'][0]['id']==1 and d['flagged'][-1]['id']==n
            assert abs(d['p01']-70.99)<1e-8 and abs(d['p99']-6930.01)<1e-8
            g=graph(c,'elliptic',1,{'depth':'1','limit':'25','priority':'illicit'},info)
            assert g['coverage']['out']['total']==n-1 and g['coverage']['out']['illicit']==100
            assert g['coverage']['out']['shown']==25 and len(g['nodes'])==26
            assert all(x['label']=='illicit' for x in g['nodes'] if x['id']!=1)
            sql,args=connections_query('elliptic',1,{'direction':'out','rows':'50','offset':'6950'},info)
            assert len(c.execute(sql,args).fetchall())==49
    print('PASS: 7,000 synthetic rows; 140 extremes, graph priority, 6,999 direct links and last page')
if __name__=='__main__':
    run();large_feature_test()
