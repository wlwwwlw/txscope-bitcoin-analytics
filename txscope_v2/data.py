"""CSV validation and analytical storage. All work is local and temporary."""
import csv, json, sqlite3, struct, math, bisect, itertools, statistics, hashlib, re
from contextlib import closing
from pathlib import Path
from collections import Counter, defaultdict, deque

CATALOG=json.loads((Path(__file__).parent/'catalog.json').read_text(encoding='utf-8'))
FSET={'T18':[r['index'] for r in CATALOG if r['known'] and r['group']=='T'],
      'T18_I30':[r['index'] for r in CATALOG if r['known'] and r['group'] in ('T','I')],
      'ALL165':list(range(165))}
PACK=struct.Struct('<165d')
LABELS=('illicit','licit','unknown')
KINDS=('peer','self','fee','mining')
MAX_INT=2**53-1 # all IDs and satoshi totals exactly representable in JSON/JS
SATS=100_000_000

class Problem(Exception): pass
def dbopen(path,write=False):
    c=sqlite3.connect(path if write else Path(path).resolve().as_uri()+'?mode=ro',uri=not write,timeout=30)
    c.row_factory=sqlite3.Row
    if not write:c.execute('PRAGMA query_only=ON')
    return c

def records(c,sql,args=()):return [dict(x) for x in c.execute(sql,args)]
def one(c,sql,args=()):return dict(x) if (x:=c.execute(sql,args).fetchone()) is not None else None
def check(ok,msg):
    if not ok:raise Problem(msg)
def num(x,caption='Число',lo=0,hi=MAX_INT):
    try:
        # IDs must be integer spellings; never round floats.
        if not re.fullmatch(r'[+-]?\d+',str(x).strip()):raise ValueError()
        v=int(x)
    except (ValueError,TypeError):raise Problem(f'{caption}: ожидается целое число.')
    check(lo<=v<=hi,f'{caption}: значение вне диапазона {lo}-{hi}.')
    return v
def choice(x,allowed,default=None):
    if x is None:x=default
    check(x in allowed,'Недопустимый параметр.')
    return x
def val(x):
    try:v=float(x)
    except (ValueError,TypeError):raise Problem('Некорректное числовое значение признака или суммы.')
    check(math.isfinite(v),'Обнаружено NaN или бесконечность.')
    return v
def norm(x):return re.sub(r'[^a-z0-9]','',x.lower().strip())
def csv_rows(path,headers=None):
    with open(path,encoding='utf-8-sig',newline='') as f:
        reader=csv.reader(f)
        first=next(reader,None)
        check(first,'Файл пуст или начинается с пустой строки.')
        if headers:
            h=[norm(x) for x in first]
            check(len(h)==len(headers) and len(set(h))==len(h) and set(h)==set(headers),
                  'Неверные столбцы. Ожидаются: '+', '.join(headers))
            idx=[h.index(k) for k in headers]
            for i,r in enumerate(reader,2):
                check(len(r)==len(h),f'Строка {i}: неправильное число столбцов.')
                yield i,[r[j] for j in idx]
        else:
            has_header=norm(first[0]) in ('txid','transactionid')
            if has_header:
                check(len(first)==167 and norm(first[1]) in ('timestep','time','step'),'Заголовок признаков не соответствует Elliptic.')
                # Accept named columns only in canonical order, or the official headerless data.
                expect=[norm(r['code']) for r in CATALOG]
                names=[norm(v) for v in first[2:]]
                check(names==expect,'CSV с заголовком: ожидаются local_001 … local_093, network_001 … network_072 в исходном порядке.')
            else:yield 1,first
            for i,r in enumerate(reader,2):yield i,r

def insert_batches(c,sql,iterable,progress=None,label=''):
    batch=[];n=0
    for row in iterable:
        batch.append(row)
        if len(batch)>=4000:
            try:c.executemany(sql,batch)
            except sqlite3.IntegrityError as e:raise Problem(f'{label}: повтор идентификатора/пары или неверная связь. {e}') from e
            n+=len(batch);batch=[]
            if progress and n%20000==0:progress(f'{label}: {n:,} строк'.replace(',',' '))
    if batch:
        try:c.executemany(sql,batch)
        except sqlite3.IntegrityError as e:raise Problem(f'{label}: повтор идентификатора/пары или неверная связь. {e}') from e
        n+=len(batch)
    check(n>0,f'{label}: нет данных.')
    return n

def build_elliptic(c,files,progress):
    c.executescript('''
    CREATE TABLE labels(id INTEGER PRIMARY KEY, label TEXT NOT NULL);
    CREATE TABLE tx(id INTEGER PRIMARY KEY, step INTEGER NOT NULL, label TEXT NOT NULL, vec BLOB NOT NULL,
      outputs REAL NOT NULL, indeg INTEGER NOT NULL DEFAULT 0, outdeg INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE edge(src INTEGER NOT NULL, dst INTEGER NOT NULL, PRIMARY KEY(src,dst)) WITHOUT ROWID;
    ''')
    progress('Проверка меток')
    labels={}
    def label_rows():
        for i,r in csv_rows(files['classes'],['txid','class']):
            ident=num(r[0],f'Метки, строка {i}: ID',1)
            label={'1':'illicit','2':'licit','unknown':'unknown','illicit':'illicit','licit':'licit'}.get(r[1].strip().lower())
            check(label is not None,f'Метки, строка {i}: неизвестное обозначение класса.')
            check(ident not in labels,f'Метки: повтор ID {ident}.')
            labels[ident]=label;yield ident,label
    insert_batches(c,'INSERT INTO labels VALUES(?,?)',label_rows(),progress,'Метки')
    progress('Чтение 165 признаков')
    def feature_rows():
        for i,r in csv_rows(files['features']):
            check(len(r)==167,f'Признаки, строка {i}: ожидается ID, шаг и 165 значений (167 полей).')
            ident=num(r[0],f'Признаки, строка {i}: ID',1)
            step=num(r[1],f'Признаки, строка {i}: шаг',1,49)
            check(ident in labels,f'Признаки: ID {ident} не найден в таблице меток.')
            v=[val(x) for x in r[2:]]
            yield ident,step,labels[ident],PACK.pack(*v),v[4]
    n=insert_batches(c,'INSERT INTO tx(id,step,label,vec,outputs) VALUES(?,?,?,?,?)',feature_rows(),progress,'Признаки')
    check(n==len(labels),'Множества ID признаков и меток различаются.')
    progress('Проверка связей')
    def edges():
        for i,r in csv_rows(files['edges'],['txid1','txid2']):
            a=num(r[0],f'Связи, строка {i}: источник',1);b=num(r[1],f'Связи, строка {i}: цель',1)
            check(a in labels and b in labels,f'Связи, строка {i}: ID отсутствует в признаках.')
            check(a!=b,f'Связи, строка {i}: петля транзакции.')
            yield a,b
    # Empty graphs (header-only CSV) are valid.
    n=0;batch=[]
    for r in edges():
        batch.append(r)
        if len(batch)>=4000:
            try:c.executemany('INSERT INTO edge VALUES(?,?)',batch)
            except sqlite3.IntegrityError:raise Problem('Повтор направленной связи.')
            n+=len(batch);batch=[]
            if n%20000==0:progress(f'Связи: {n:,}'.replace(',',' '))
    try:c.executemany('INSERT INTO edge VALUES(?,?)',batch)
    except sqlite3.IntegrityError:raise Problem('Повтор направленной связи.')
    progress('Расчёт графовых характеристик')
    c.executescript('''
    CREATE INDEX edge_dst ON edge(dst,src);
    CREATE INDEX tx_step ON tx(step,label,id);
    UPDATE tx SET indeg=(SELECT COUNT(*) FROM edge WHERE dst=tx.id),outdeg=(SELECT COUNT(*) FROM edge WHERE src=tx.id);
    DROP TABLE labels;
    CREATE TABLE score(model TEXT NOT NULL,id INTEGER NOT NULL, score REAL NOT NULL, PRIMARY KEY(model,id)) WITHOUT ROWID;
    ''')
    return {'steps':[r[0] for r in c.execute('SELECT DISTINCT step FROM tx ORDER BY step')],
            'count':c.execute('SELECT COUNT(*) FROM tx').fetchone()[0],
            'edges':c.execute('SELECT COUNT(*) FROM edge').fetchone()[0]}

def build_orbitaal(c,files,dates,progress):
    c.executescript('''
    CREATE TABLE flow(day TEXT,src INTEGER,dst INTEGER,sat INTEGER,usd REAL,kind TEXT,
      PRIMARY KEY(day,src,dst)) WITHOUT ROWID;
    CREATE TABLE entity(day TEXT,id INTEGER,indeg INTEGER,outdeg INTEGER,insat INTEGER,outsat INTEGER,selfsat INTEGER,feesat INTEGER,minesat INTEGER,PRIMARY KEY(day,id)) WITHOUT ROWID;
    ''')
    for slot in ('first','second'):
        if slot not in files:continue
        day=dates[slot];total=0
        def flow_rows():
            nonlocal total
            for i,r in csv_rows(files[slot],['srcid','dstid','valuesatoshi','valueusd']):
                a=num(r[0],f'Строка {i}: SRC_ID');b=num(r[1],f'Строка {i}: DST_ID')
                sat=num(r[2],f'Строка {i}: VALUE_SATOSHI',1);usd=val(r[3])
                check(usd>0,f'Строка {i}: USD должен быть положительным.')
                check(a or b,f'Строка {i}: служебная петля 0 → 0.')
                total+=sat;check(total<=MAX_INT,'Сумма среза превышает поддерживаемый точный диапазон.')
                kind='mining' if a==0 else 'fee' if b==0 else 'self' if a==b else 'peer'
                yield day,a,b,sat,usd,kind
        insert_batches(c,'INSERT INTO flow VALUES(?,?,?,?,?,?)',flow_rows(),progress,day)
    progress('Агрегация по сущностям')
    c.executescript('''
    CREATE INDEX flow_dst ON flow(day,dst,src);
    CREATE INDEX flow_rank ON flow(day,kind,sat DESC,src,dst);
    INSERT INTO entity
      WITH partial AS (
        SELECT day,src AS id,0 AS indeg,SUM(kind='peer') AS outdeg,0 AS insat,SUM(CASE WHEN kind='peer' THEN sat ELSE 0 END) AS outsat,
           SUM(CASE WHEN kind='self' THEN sat ELSE 0 END) AS selfsat,SUM(CASE WHEN kind='fee' THEN sat ELSE 0 END) AS feesat,0 AS minesat
           FROM flow WHERE src<>0 GROUP BY day,src
        UNION ALL
        SELECT day,dst, SUM(kind='peer'),0,SUM(CASE WHEN kind='peer' THEN sat ELSE 0 END),0,0,0,SUM(CASE WHEN kind='mining' THEN sat ELSE 0 END)
           FROM flow WHERE dst<>0 GROUP BY day,dst
      ) SELECT day,id,SUM(indeg),SUM(outdeg),SUM(insat),SUM(outsat),SUM(selfsat),SUM(feesat),SUM(minesat) FROM partial GROUP BY day,id;
    CREATE INDEX entity_out ON entity(day,outsat DESC,id);
    CREATE INDEX entity_in ON entity(day,insat DESC,id);
    ''')
    return {'days':sorted(dates.values()),'count':c.execute('SELECT COUNT(*) FROM flow').fetchone()[0]}

def build(path,kind,files,dates,progress):
    with closing(dbopen(path,True)) as c:
        c.execute('PRAGMA journal_mode=OFF');c.execute('PRAGMA synchronous=OFF');c.execute('PRAGMA temp_store=FILE')
        result=(build_elliptic(c,files,progress) if kind=='elliptic' else build_orbitaal(c,files,dates,progress))
        c.commit()
    return result

def efilt(q,alias=''):
    a=alias+'.' if alias else ''
    lo=num(q.get('from',1),'Начальный шаг',1,49);hi=num(q.get('to',49),'Конечный шаг',1,49)
    check(lo<=hi,'Начальный шаг больше конечного.')
    where=f'{a}step BETWEEN ? AND ?';p=[lo,hi]
    label=choice(q.get('label','all'),('all',*LABELS))
    if label!='all':where+=f' AND {a}label=?';p.append(label)
    ident=q.get('id')
    if ident not in (None,''):where+=f' AND {a}id=?';p.append(num(ident,'ID',1))
    if q.get('near')=='1':
        where+=f''' AND (EXISTS (SELECT 1 FROM edge e JOIN tx n ON n.id=e.dst WHERE e.src={a or 'tx.'}id AND n.label='illicit')
            OR EXISTS (SELECT 1 FROM edge e JOIN tx n ON n.id=e.src WHERE e.dst={a or 'tx.'}id AND n.label='illicit'))'''
    return where,p

def epop(c,q):
    w,p=efilt(q)
    return records(c,f'SELECT step,COUNT(*) n,SUM(label="illicit") illicit,SUM(label="licit") licit,SUM(label="unknown") unknown FROM tx WHERE {w} GROUP BY step ORDER BY step',p)
def elist_query(q,export=False):
    w,p=efilt(q)
    sort=choice(q.get('sort','id'),('id','degree','outputs','step'))
    order={'id':'id','degree':'indeg+outdeg DESC,id','outputs':'outputs,id','step':'step,id'}[sort]
    query=f'SELECT id,step,label,indeg,outdeg,outputs FROM tx WHERE {w} ORDER BY {order}'
    if not export:query+=' LIMIT ? OFFSET ?';p.extend([num(q.get('limit',25),'Лимит',1,100),num(q.get('offset',0),'Смещение',0)])
    return query,p

def quantile(s,q):
    if not s:return None
    h=(len(s)-1)*q;l=int(h)
    return s[l]+(s[min(l+1,len(s)-1)]-s[l])*(h-l)

def feature_stats(c,q):
    idx=num(q.get('feature',4),'Признак',0,164);w,p=efilt(q)
    groups=defaultdict(list)
    for r in c.execute(f'SELECT label,vec FROM tx WHERE {w}',p):
        groups[r[0]].append(PACK.unpack(r[1])[idx])
    all_values=sorted(v for vs in groups.values() for v in vs)
    check(all_values,'В выбранной выборке нет значений.')
    lo=quantile(all_values,.01);hi=quantile(all_values,.99)
    # Histogram bins include tails: first/last bins saturated, counts sum to n.
    if lo==hi:lo=min(all_values);hi=max(all_values)
    if lo==hi:lo-=.5;hi+=.5
    bins=20; span=hi-lo
    hist=[];stats=[]
    for label in LABELS:
        vs=sorted(groups.get(label,[]));cnt=[0]*bins
        for v in vs:cnt[max(0,min(bins-1,int((v-lo)/span*bins)))]+=1
        hist.append({'label':label,'counts':cnt,'n':len(vs)})
        stats.append({'label':label,'n':len(vs),'p01':quantile(vs,.01),'median':quantile(vs,.5),'p99':quantile(vs,.99),'low':sum(v<quantile(all_values,.01) for v in vs),'high':sum(v>quantile(all_values,.99) for v in vs)})
    a=groups.get('illicit',[]);b=sorted(groups.get('licit',[]))
    delta=sum(bisect.bisect_left(b,x)+bisect.bisect_right(b,x)-len(b) for x in a)/(len(a)*len(b)) if a and b else None
    flags=c.execute(f'SELECT id,step,label,vec FROM tx WHERE {w} ORDER BY id',p)
    q1,q99=quantile(all_values,.01),quantile(all_values,.99)
    flagged=[];count=0
    for r in flags:
        v=PACK.unpack(r['vec'])[idx]
        if v<q1 or v>q99:
            count+=1
            flagged.append({'id':r['id'],'step':r['step'],'label':r['label'],'value':v,'tail':'ниже P1' if v<q1 else 'выше P99'})
    return {'feature':CATALOG[idx],'n':len(all_values),'p01':q1,'p50':quantile(all_values,.5),'p99':q99,'delta':delta,'range':[lo,hi],'hist':hist,'stats':stats,'flagged':flagged,'flag_count':count}
def ecard(c,ident):
    r=one(c,'SELECT * FROM tx WHERE id=?',(ident,));check(r,'ID транзакции не найден.')
    v=PACK.unpack(r.pop('vec'));r['features']=[dict(x,value=v[x['index']]) for x in CATALOG]
    r['scores']=records(c,'SELECT model,score FROM score WHERE id=? ORDER BY model',(ident,))
    return r
def dayarg(q,meta):
    return choice(q.get('day'),tuple(meta['days']),meta['days'][0])
def osummary(c,day):
    k=records(c,'SELECT kind,COUNT(*) pairs,SUM(sat) sat FROM flow WHERE day=? GROUP BY kind',(day,))
    entity=one(c,'SELECT COUNT(*) n,SUM(indeg>0 OR outdeg>0) peer_n FROM entity WHERE day=?',(day,))
    v=[r[0] for r in c.execute("SELECT sat FROM flow WHERE day=? AND kind='peer' ORDER BY sat",(day,))]
    return {'day':day,'categories':k,'entities':entity['n'],'peer_entities':entity['peer_n'] or 0,'p95':quantile(v,.95),'p99':quantile(v,.99),'p995':quantile(v,.995),'pairs':sum(x['pairs'] for x in k),'sat':sum(x['sat'] for x in k)}
def olist_query(q,day,export=False):
    sort=choice(q.get('sort','out'),('out','in','id','degree'))
    w='day=?';p=[day]
    if q.get('id') not in ('',None):w+=' AND id=?';p.append(num(q['id'],'ID'))
    scope=choice(q.get('scope','all'),('all','peer'))
    if scope=='peer':w+=' AND (indeg>0 OR outdeg>0)'
    query=f'SELECT * FROM entity WHERE {w} ORDER BY '+{'out':'outsat DESC,id','in':'insat DESC,id','id':'id','degree':'(indeg+outdeg) DESC,id'}[sort]
    if not export:query+=' LIMIT ? OFFSET ?';p.extend([num(q.get('limit',25),'Лимит',1,100),num(q.get('offset',0),'Смещение',0)])
    return query,p
def pairs_query(q,day,summary,export=False):
    kind=choice(q.get('kind','peer'),('all',*KINDS));w='day=?';p=[day]
    if kind!='all':w+=' AND kind=?';p.append(kind)
    size=choice(q.get('large','0'),('0','1','95','99','995'))
    if size!='0':
        threshold=summary[{'1':'p99','95':'p95','99':'p99','995':'p995'}[size]]
        check(kind=='peer' and threshold is not None,'Процентили доступны только для переводов между сущностями.');w+=' AND sat>=?';p.append(threshold)
    for key in ('src','dst'):
        if q.get(key) not in ('',None):w+=f' AND {key}=?';p.append(num(q[key],'ID'))
    query=f'SELECT day,src,dst,sat,usd,kind FROM flow WHERE {w} ORDER BY sat DESC,src,dst'
    if not export:query+=' LIMIT ? OFFSET ?';p.extend([num(q.get('limit',25),'Лимит',1,100),num(q.get('offset',0),'Смещение',0)])
    return query,p
def ocard(c,day,ident):
    r=one(c,'SELECT * FROM entity WHERE day=? AND id=?',(day,ident))
    if ident==0 and c.execute('SELECT 1 FROM flow WHERE day=? AND (src=0 OR dst=0) LIMIT 1',(day,)).fetchone():
        r={'day':day,'id':0,'service':True}
    check(r,'Сущность отсутствует в выбранном срезе.')
    r['flows']=records(c,'''SELECT kind,'out' direction,COUNT(*) pairs,SUM(sat) sat FROM flow WHERE day=? AND src=? GROUP BY kind
        UNION ALL SELECT kind,'in',COUNT(*),SUM(sat) FROM flow WHERE day=? AND dst=? AND src<>dst GROUP BY kind''',(day,ident,day,ident))
    r['days']=records(c,'SELECT day,id,insat,outsat,indeg,outdeg FROM entity WHERE id=? ORDER BY day',(ident,))
    if ident!=0:
        r['net']=r['insat']-r['outsat']+r['minesat']-r['feesat']
        r['peer_net']=r['insat']-r['outsat']
        r['thresholds']={}
        for side,vol,deg in [('in','insat','indeg'),('out','outsat','outdeg')]:
            vals=[x[0] for x in c.execute(f'SELECT {vol} FROM entity WHERE day=? AND {deg}>0 ORDER BY {vol}',(day,))]
            degs=[x[0] for x in c.execute(f'SELECT {deg} FROM entity WHERE day=? AND {deg}>0 ORDER BY {deg}',(day,))]
            p=quantile(vals,.99);d=quantile(degs,.99)
            r['thresholds'][side]={'volume':p,'degree':d,'high_volume':r[deg]>0 and p is not None and r[vol]>=p,'high_degree':r[deg]>0 and d is not None and r[deg]>=d}
    return r
def compare(c,days):
    check(len(days)==2,'Для сравнения загрузите два среза.')
    a,b=days
    result=[]
    for tbl,keys,cond in [('entity',['id'],'(indeg>0 OR outdeg>0)'),('flow',['src','dst'],"kind='peer'")]:
        n=[c.execute(f'SELECT COUNT(*) FROM {tbl} WHERE day=? AND {cond}',(x,)).fetchone()[0] for x in days]
        cc=' AND '.join('a.'+k+'=b.'+k for k in keys)
        wa='(a.indeg>0 OR a.outdeg>0)' if tbl=='entity' else "a.kind='peer'"
        wb=wa.replace('a.','b.')
        both=c.execute(f'SELECT COUNT(*) FROM {tbl} a JOIN {tbl} b ON {cc} WHERE a.day=? AND b.day=? AND {wa} AND {wb}',(a,b)).fetchone()[0]
        u=sum(n)-both
        result.append({'kind':tbl,'first':n[0]-both,'both':both,'second':n[1]-both,'jaccard':both/u if u else None})
    return result
def pair_compare(c,days,src,dst):
    check(len(days)==2,'Для сравнения загрузите два среза.')
    d={r['day']:r for r in records(c,'SELECT day,sat,kind FROM flow WHERE src=? AND dst=? ORDER BY day',(src,dst))}
    check(d,'Направленная пара не обнаружена.')
    vals=[d.get(day,{}).get('sat') for day in days];a,b=vals
    return {'src':src,'dst':dst,'days':days,'values':vals,'delta':b-a if a is not None and b is not None else None,'ratio':b/a if a and b is not None else None,'kind':next(iter(d.values()))['kind']}
def graph(c,kind,root,q,meta):
    dep=num(q.get('depth',1),'Глубина',1,2);limit=num(q.get('limit',4),'Связей',1,25);direction=choice(q.get('direction','both'),('both','in','out'))
    orb=kind=='orbitaal';day=dayarg(q,meta) if orb else None
    scope=choice(q.get('kind','peer'),('all',*KINDS)) if orb else None
    if orb:
        check(c.execute('SELECT 1 FROM entity WHERE day=? AND id=?',(day,root)).fetchone() or (root==0 and c.execute('SELECT 1 FROM flow WHERE day=? AND (src=0 OR dst=0) LIMIT 1',(day,)).fetchone()),'Сущность не найдена.')
    else:check(c.execute('SELECT 1 FROM tx WHERE id=?',(root,)).fetchone(),'Транзакция не найдена.')
    priority=not orb and q.get('priority')=='illicit'
    nd={root:{'id':root,'depth':0,'side':'center'}};ed={};pending=deque([root]);coverage={};capped=False
    dirs=('in','out') if direction=='both' else (direction,)
    def query(n,d,full=False):
        col='dst' if d=='in' else 'src'
        if orb:
            w=f'day=? AND {col}=?';args=[day,n]
            if scope!='all':w+=' AND kind=?';args.append(scope)
            if full:return one(c,f'SELECT COUNT(*) total,COALESCE(SUM(sat),0) sat FROM flow WHERE {w}',args)
            return records(c,f'SELECT src,dst,sat,kind FROM flow WHERE {w} ORDER BY sat DESC,src,dst LIMIT ?',(*args,limit))
        other='src' if d=='in' else 'dst'
        if full:
            return one(c,f'''SELECT COUNT(*) total,COALESCE(SUM(t.label='illicit'),0) illicit,
            COALESCE(SUM(t.label='licit'),0) licit,COALESCE(SUM(t.label='unknown'),0) unknown
            FROM edge e JOIN tx t ON t.id=e.{other} WHERE e.{col}=?''',(n,))
        order="(t.label='illicit') DESC,e.src,e.dst" if priority else "e.src,e.dst"
        return records(c,f'SELECT e.src,e.dst FROM edge e JOIN tx t ON t.id=e.{other} WHERE e.{col}=? ORDER BY {order} LIMIT ?',(n,limit))
    for d in dirs:coverage[d]=query(root,d,True)
    while pending:
        n=pending.popleft();level=nd[n]['depth']
        if level>=dep:continue
        for d in dirs:
            for e in query(n,d):
                other=e['src' if d=='in' else 'dst'];key=e['src'],e['dst']
                if key in ed:continue
                if len(ed)>=150 or (other not in nd and len(nd)>=72):capped=True;continue
                ed[key]=e
                if other not in nd:nd[other]={'id':other,'depth':level+1,'side':d if level==0 else nd[n]['side']};pending.append(other)
    if not orb:
        ids=list(nd)
        for r in records(c,'SELECT id,label,step FROM tx WHERE id IN ('+','.join('?'*len(ids))+')',ids):nd[r['id']].update(r)
    for d,cov in coverage.items():
        shown=[x for x in ed.values() if x['dst' if d=='in' else 'src']==root]
        cov['shown']=len(shown)
        if orb:cov['shown_sat']=sum(e['sat'] for e in shown)
    return {'root':root,'nodes':list(nd.values()),'edges':list(ed.values()),'coverage':coverage,'capped':capped,'kind':kind}

def connections_query(kind,root,q,meta,export=False):
    direction=choice(q.get('direction','both'),('both','in','out'))
    cond={'both':'(e.src=? OR e.dst=?)','in':'e.dst=?','out':'e.src=?'}[direction]
    args=[root,root] if direction=='both' else [root]
    if kind=='elliptic':
        sql=f"""SELECT e.src,e.dst,a.label src_label,b.label dst_label FROM edge e
          JOIN tx a ON a.id=e.src JOIN tx b ON b.id=e.dst WHERE {cond}"""
        sql+=" ORDER BY (a.label='illicit' OR b.label='illicit') DESC,e.src,e.dst"
    else:
        scope=choice(q.get('kind','peer'),('all',*KINDS))
        sql=f"SELECT e.src,e.dst,e.sat,e.usd,e.kind FROM flow e WHERE e.day=? AND {cond}"
        args.insert(0,dayarg(q,meta))
        if scope!='all':sql+=' AND e.kind=?';args.append(scope)
        sql+=' ORDER BY e.sat DESC,e.src,e.dst'
    if not export:
        sql+=' LIMIT ? OFFSET ?';args.extend([num(q.get('rows',50),'Строк',1,100),num(q.get('offset',0),'Смещение',0)])
    return sql,args

def current_queue(c,q,model_report=None):
    step=num(q.get('step',43),'Шаг',1,49);k=num(q.get('k',50),'Бюджет',1,500)
    strategy=choice(q.get('strategy','rule'),('rule','model','hybrid'))
    model=(model_report or {}).get('candidate')
    if strategy!='rule':check(model,'Сначала обучите модель (состав T18 или T18+I30).')
    base=records(c,'SELECT id,label,step,outputs FROM tx WHERE step=? ORDER BY id',(step,))
    check(base,'На этом шаге нет операций.')
    if strategy!='rule':
        sc={r['id']:r['score'] for r in records(c,'SELECT s.id,s.score FROM score s JOIN tx t ON t.id=s.id WHERE t.step=? AND s.model=?',(step,model))}
        check(len(sc)==len(base),'Оценки доступны только после обучающего периода.')
    def percentile(vals):
        so=sorted(vals);n=len(so)
        return [(bisect.bisect_left(so,x)+bisect.bisect_right(so,x))/(2*n) for x in vals]
    rule=percentile([-r['outputs'] for r in base])
    if strategy=='rule':scores=[-r['outputs'] for r in base]
    elif strategy=='model':scores=[sc[r['id']] for r in base]
    else:scores=[(x+y)/2 for x,y in zip(rule,percentile([sc[r['id']] for r in base]))]
    for r,x in zip(base,scores):r['score']=x
    base.sort(key=lambda r:(-r['score'],r['id']))
    sel=base[:k];n=len(sel);boundary=sel[-1]['score'];greater=[r for r in base if r['score']>boundary];ties=[r for r in base if r['score']==boundary]
    slots=n-len(greater);a=sum(r['label']=='illicit' for r in greater);b=sum(r['label']=='illicit' for r in ties);pop=Counter(r['label'] for r in base);counts=Counter(r['label'] for r in sel)
    for rank,r in enumerate(sel,1):r['rank']=rank
    return {'rows':sel,'counts':{x:counts[x] for x in LABELS},'n':n,'pool':len(base),'expected':n*pop['illicit']/len(base),'known_recall':counts['illicit']/pop['illicit'] if pop['illicit'] else None,'tie_min':a+max(0,slots-(len(ties)-b)),'tie_max':a+min(slots,b),'tie_expected':a+slots*b/len(ties),'boundary_ties':len(ties),'strategy':strategy,'step':step}
