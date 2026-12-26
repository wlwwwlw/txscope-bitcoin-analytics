"""Optional scale test. Generates synthetic CSVs matching dataset row counts, never real data."""
import os,sys,time,tempfile
from pathlib import Path
from contextlib import closing
sys.path.insert(0,str(Path(__file__).resolve().parent))
import data as D
N=203769;EDGES=234355
with tempfile.TemporaryDirectory(prefix='txscope_scale_') as temp:
 p=Path(temp);st=time.monotonic();files={x:p/(x+'.csv') for x in ('features','classes','edges')}
 with files['features'].open('w') as f,files['classes'].open('w') as c:
  c.write('txId,class\n')
  for i in range(1,N+1):
   f.write(f'{i},{(i-1)%49+1},{i/100000}'+',0.00123'*164+'\n')
   c.write(f'{i},{1 if i%50==0 else 2 if i%5==0 else "unknown"}\n')
 with files['edges'].open('w') as e:
  e.write('txId1,txId2\n')
  for i in range(1,N):e.write(f'{i},{i+1}\n')
  for i in range(1,EDGES-N+2):e.write(f'{i},{i+2}\n')
 t=time.monotonic();db=p/'e.sqlite';meta=D.build(db,'elliptic',files,{},lambda msg:None)
 print('PASS scale Elliptic import:',meta['count'],meta['edges'],'elapsed',round(time.monotonic()-t,1),flush=True)
 assert meta['count']==N and meta['edges']==EDGES
 with closing(D.dbopen(db)) as c:
  t=time.monotonic();d=D.feature_stats(c,{'feature':'0'});assert d['flag_count']==len(d['flagged'])>4000;print('PASS scale feature:',d['flag_count'],'extremes;',round(time.monotonic()-t,1),'s',flush=True)
  sql,a=D.elist_query({'near':'1','label':'unknown','limit':'25'});assert len(D.records(c,sql,a))==25
  q=D.current_queue(c,{'step':'43','k':'500'});assert q['n']==500
  assert sum(x['n'] for x in D.epop(c,{}))==N
 for f in files.values():f.unlink()
 db.unlink()
 fs={x:p/(x+'.csv') for x in ('first','second')}
 ns=[481665,420065];ds={'first':'2016-07-08','second':'2016-07-09'}
 for z,(slot,n) in enumerate(zip(fs,ns)):
  with fs[slot].open('w') as f:
   f.write('SRC_ID,DST_ID,VALUE_SATOSHI,VALUE_USD\n')
   for i in range(n):
    src=i//3+1+z*5000;dst=src+1+i%3;f.write(f'{src},{dst},{10000000+(i%100000)},123.45\n')
 t=time.monotonic();db=p/'o.sqlite';meta=D.build(db,'orbitaal',fs,ds,lambda msg:None);assert meta['count']==sum(ns)
 print('PASS scale ORBITAAL import:',meta['count'],'elapsed',round(time.monotonic()-t,1),'s',flush=True)
 with closing(D.dbopen(db)) as c:
  summaries=[D.osummary(c,d) for d in meta['days']]
  assert [x['pairs'] for x in summaries]==ns;assert D.compare(c,meta['days'])[1]['both']>0
  sql,a=D.pairs_query({'large':'99'},meta['days'][0],summaries[0]);assert len(D.records(c,sql,a))==25
  print('PASS scale ORBITAAL summary, percentile rank and overlap',flush=True)
 print('All synthetic scale checks passed in',round(time.monotonic()-st,1),'s',flush=True)
