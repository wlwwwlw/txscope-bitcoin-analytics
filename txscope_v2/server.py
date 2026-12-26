#!/usr/bin/env python3
"""TxScope local server, Python 3.10+; core workflow has no external dependencies."""
import argparse, csv, hashlib, io, json, math, os, re, secrets, shutil, sqlite3, sys, tempfile, threading, traceback, webbrowser
from pathlib import Path
from datetime import date
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from urllib.parse import urlparse,parse_qs
from contextlib import closing
import data as D
import modeling
import history

ROOT=Path(__file__).resolve().parent
PROJECT=ROOT.parent
STATIC=ROOT/'static'
TOKEN=secrets.token_urlsafe(27)
SESSIONS={};LOCK=threading.RLock()
TMP=tempfile.TemporaryDirectory(prefix='txscope_')
MAX_UPLOAD=2_000_000_000

def sha(path):
    h=hashlib.sha256()
    with open(path,'rb') as f:
        for b in iter(lambda:f.read(1024*1024),b''):h.update(b)
    return h.hexdigest()
class Session:
    def __init__(self,kind):
        self.id=secrets.token_hex(16);self.kind=kind;self.path=Path(TMP.name)/self.id;self.path.mkdir()
        self.db=self.path/'data.sqlite';self.files={};self.hashes={};self.state='upload';self.message='Файлы не загружены';self.meta={};self.archive=None;self.model=None
        self.model_state='idle';self.model_message='';self.lock=threading.RLock();self.summary_cache={}
    def snapshot(self):
        return {'id':self.id,'kind':self.kind,'state':self.state,'message':self.message,'meta':self.meta,
                'archive':self.archive.info() if self.archive else None,'model_state':self.model_state,'model_message':self.model_message,'model':self.model}
    def progress(self,msg):self.message=msg
    def model_progress(self,msg):self.model_message=msg

def archived(s):
    if s.kind!='elliptic':return None
    # Use stage-08 records only after exact SHA-256 match of all uploaded Elliptic sources.
    for p in sorted((PROJECT/'outputs'/'08_application_data').glob('*/txscope.sqlite'),reverse=True):
        try:
            manifest=history.load_manifest(p)
            inv=p.parent/'01_sources.csv';expected=manifest['files'][inv.name]['sha256']
            if sha(inv)!=expected:continue
            with inv.open(encoding='utf-8-sig',newline='') as f:
                rows={Path(r['file'].replace('\\','/')).name:r['sha256'] for r in csv.DictReader(f) if r['stage']=='raw'}
            names={'features':'elliptic_txs_features.csv','classes':'elliptic_txs_classes.csv','edges':'elliptic_txs_edgelist.csv'}
            if all(s.hashes.get(k)==rows.get(v) and s.hashes.get(k) for k,v in names.items()):
                return history.Store(p)
        except Exception as e:print('Historical archive not used:',e,file=sys.stderr)
    return None

def do_import(s,dates):
    try:
        s.meta=D.build(s.db,s.kind,s.files,dates,s.progress)
        s.progress('Проверка исторических результатов')
        s.archive=archived(s)
        s.state='ready';s.message='Данные готовы'
    except (D.Problem,UnicodeError,csv.Error,sqlite3.Error,OSError) as exc:
        s.state='error';s.message=str(exc)
    except Exception:
        traceback.print_exc();s.state='error';s.message='Не удалось обработать данные. Подробности в терминале.'
    finally:
        # Keep imported DB only (source files stay on user's computer).
        for p in s.files.values():
            try:p.unlink()
            except OSError:pass

def do_model(s,opts):
    try:
        s.model=modeling.train(s.db,opts,s.model_progress);s.model_state='ready';s.model_message='Расчёт завершён'
    except Exception as exc:
        traceback.print_exc();s.model_state='error';s.model_message=str(exc) if isinstance(exc,D.Problem) else 'Не удалось обучить модель. Проверьте терминал и библиотеки.'

def clean(v):
    if isinstance(v,float) and not math.isfinite(v):return None
    if isinstance(v,dict):return {k:clean(x) for k,x in v.items()}
    if isinstance(v,(tuple,list)):return [clean(x) for x in v]
    return v
def get_session(q):
    with LOCK:s=SESSIONS.get(q.get('sid',''))
    D.check(s,'Сессия не найдена. Загрузите файлы заново.')
    return s
def o_sum(s,c,day):
    if day not in s.summary_cache:s.summary_cache[day]=D.osummary(c,day)
    return s.summary_cache[day]
def results(s,path,q):
    D.check(s.state=='ready','Данные ещё не готовы.')
    if path=='/api/archive':
        D.check(s.archive,'Исторические результаты недоступны для этих файлов.')
        return s.archive.api('/api/analytics',{'period':q.get('period','test')})
    if path=='/api/archive_queue':
        D.check(s.archive,'Историческая очередь недоступна.')
        return s.archive.api('/api/queue',{k:v for k,v in q.items() if k!='sid'})
    with closing(D.dbopen(s.db)) as c:
        if s.kind=='elliptic':
            if path=='/api/overview':
                return {'steps':D.epop(c,q),'meta':s.meta}
            if path=='/api/list':
                sql,p=D.elist_query(q);w,a=D.efilt(q)
                return {'rows':D.records(c,sql,p),'total':c.execute(f'SELECT COUNT(*) FROM tx WHERE {w}',a).fetchone()[0]}
            if path=='/api/card':return D.ecard(c,D.num(q.get('id'),'ID',1))
            if path=='/api/feature':return D.feature_stats(c,q)
            if path=='/api/queue':
                D.check(s.model_state!='running' or q.get('strategy','rule')=='rule','Дождитесь окончания обучения.')
                return D.current_queue(c,q,s.model)
        else:
            day=D.dayarg(q,s.meta);si=o_sum(s,c,day)
            if path=='/api/overview':
                return {'summary':si,'days':[o_sum(s,c,d) for d in s.meta['days']]}
            if path=='/api/list':
                sql,p=D.olist_query(q,day);base,args=D.olist_query(q,day,True)
                return {'rows':D.records(c,sql,p),'total':c.execute('SELECT COUNT(*) FROM ('+base+')',args).fetchone()[0]}
            if path=='/api/card':return D.ocard(c,day,D.num(q.get('id'),'ID'))
            if path=='/api/pairs':
                sql,p=D.pairs_query(q,day,si);base,args=D.pairs_query(q,day,si,True)
                return {'rows':D.records(c,sql,p),'total':c.execute('SELECT COUNT(*) FROM ('+base+')',args).fetchone()[0],'summary':si}
            if path=='/api/compare':return {'days':s.meta['days'],'overlap':D.compare(c,s.meta['days']),'summaries':[o_sum(s,c,d) for d in s.meta['days']]}
            if path=='/api/pair':return D.pair_compare(c,s.meta['days'],D.num(q.get('src'),'Отправитель'),D.num(q.get('dst'),'Получатель'))
        if path=='/api/connections':
            root=D.num(q.get('id'),'ID')
            sql,p=D.connections_query(s.kind,root,q,s.meta);base,args=D.connections_query(s.kind,root,q,s.meta,True)
            return {'rows':D.records(c,sql,p),'total':c.execute('SELECT COUNT(*) FROM ('+base+')',args).fetchone()[0]}
        if path=='/api/graph':return D.graph(c,s.kind,D.num(q.get('id'),'ID'),q,s.meta)
    raise D.Problem('Действие недоступно для выбранного набора.')

class Handler(BaseHTTPRequestHandler):
    def log_message(self,fmt,*args):print(fmt%args)
    def headers_common(self):
        self.send_header('Cache-Control','no-store')
        self.send_header('X-Content-Type-Options','nosniff')
        self.send_header('Referrer-Policy','no-referrer')
        self.send_header('Content-Security-Policy',"default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
    def send(self,status,body,mime='application/json; charset=utf-8'):
        self.send_response(status);self.headers_common();self.send_header('Content-Type',mime);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
    def json(self,status,v):self.send(status,json.dumps(clean(v),ensure_ascii=False,allow_nan=False).encode())
    def parsed(self):
        p=urlparse(self.path);return p.path,{k:v[-1] for k,v in parse_qs(p.query,keep_blank_values=True,max_num_fields=40).items()}
    def guard(self,write=False):
        host=self.headers.get('Host','').split(':')[0]
        D.check(host in ('127.0.0.1','localhost'),'Сервер доступен только локально.')
        if write:
            D.check(secrets.compare_digest(self.headers.get('X-TxScope-Token',''),TOKEN),'Недопустимый запрос. Обновите страницу.')
            origin=self.headers.get('Origin')
            D.check(not origin or origin=='http://'+self.headers.get('Host'),'Недопустимый источник запроса.')
    def read_json(self):
        n=D.num(self.headers.get('Content-Length','0'),'Размер запроса',0,65536)
        return json.loads(self.rfile.read(n) or b'{}')
    def export(self,s,q):
        D.check(s.state=='ready','Сначала загрузите данные.')
        with closing(D.dbopen(s.db)) as c:
            if q.get('type')=='connections':sql,args=D.connections_query(s.kind,D.num(q.get('id'),'ID'),q,s.meta,True)
            elif s.kind=='elliptic':sql,args=D.elist_query(q,True)
            else:
                day=D.dayarg(q,s.meta)
                sql,args=D.pairs_query(q,day,o_sum(s,c,day),True) if q.get('type')=='pairs' else D.olist_query(q,day,True)
            cursor=c.execute(sql,args)
            self.send_response(200);self.headers_common()
            self.send_header('Content-Type','text/csv; charset=utf-8');self.send_header('Content-Disposition','attachment; filename="txscope_filtered.csv"');self.end_headers()
            self.wfile.write(b'\xef\xbb\xbf')
            buf=io.StringIO();w=csv.writer(buf,delimiter=';');w.writerow([r[0] for r in cursor.description]);self.wfile.write(buf.getvalue().encode())
            while batch:=cursor.fetchmany(2000):
                buf.seek(0);buf.truncate(0);w.writerows(batch);self.wfile.write(buf.getvalue().encode())
    def do_GET(self):
        try:
            self.guard();path,q=self.parsed()
            files={'/':('index.html','text/html'),'/app.js':('app.js','application/javascript'),'/style.css':('style.css','text/css'),'/network.js':('network.js','application/javascript'),'/favicon.svg':('favicon.svg','image/svg+xml')}
            if path in files:
                f,m=files[path];body=(STATIC/f).read_bytes()
                if path=='/':body=body.replace(b'__TOKEN__',TOKEN.encode())
                return self.send(200,body,m+'; charset=utf-8')
            if path=='/api/config':return self.json(200,{'catalog':D.CATALOG,'packages':modeling.available()})
            s=get_session(q)
            if path=='/api/status':return self.json(200,s.snapshot())
            if path=='/api/export':return self.export(s,q)
            return self.json(200,results(s,path,q))
        except (D.Problem,history.ApiError,ValueError) as e:self.json(400,{'error':str(e)})
        except (BrokenPipeError,ConnectionResetError):pass
        except Exception:
            traceback.print_exc();self.json(500,{'error':'Ошибка запроса. Подробности в терминале.'})
    def do_POST(self):
        try:
            self.guard(True);path,q=self.parsed();body=self.read_json()
            if path=='/api/session':
                kind=D.choice(body.get('kind'),('elliptic','orbitaal'))
                with LOCK:
                    # Bound disk usage. User can remove any completed session by returning home.
                    D.check(len(SESSIONS)<8,'Открыто слишком много наборов. Закройте один или перезапустите сервер.')
                    s=Session(kind);SESSIONS[s.id]=s
                return self.json(200,s.snapshot())
            s=get_session(q)
            if path=='/api/close':
                with s.lock:
                    D.check(s.state not in ('running','uploading') and s.model_state!='running','Дождитесь завершения расчёта.')
                    with LOCK:SESSIONS.pop(s.id,None)
                    shutil.rmtree(s.path,ignore_errors=True)
                return self.json(200,{'ok':True})
            with s.lock:
                if path=='/api/import':
                    D.check(s.state=='upload','Сессия уже обработана.')
                    required={'features','classes','edges'} if s.kind=='elliptic' else {'first'}
                    D.check(required<=s.files.keys(),'Не все обязательные файлы загружены.')
                    dates={}
                    if s.kind=='orbitaal':
                        for slot in s.files:
                            v=body.get(slot)
                            try:d=date.fromisoformat(v)
                            except (ValueError,TypeError):raise D.Problem('Укажите даты загруженных срезов.')
                            dates[slot]=d.isoformat()
                        D.check(len(set(dates.values()))==len(dates),'Даты срезов должны различаться.')
                    s.state='running';s.message='Подготовка данных';threading.Thread(target=do_import,args=(s,dates),daemon=True).start()
                    return self.json(200,s.snapshot())
                if path=='/api/train':
                    D.check(s.kind=='elliptic' and s.state=='ready','Сначала загрузите Elliptic.')
                    D.check(s.model_state!='running','Обучение уже выполняется.')
                    s.model_state='running';s.model_message='Подготовка';threading.Thread(target=do_model,args=(s,body),daemon=True).start()
                    return self.json(200,s.snapshot())
            raise D.Problem('Неизвестное действие.')
        except (D.Problem,ValueError,TypeError) as e:self.json(400,{'error':str(e)})
        except Exception:traceback.print_exc();self.json(500,{'error':'Ошибка обработки запроса.'})
    def do_PUT(self):
        s=None;part=None
        try:
            self.guard(True);path,q=self.parsed();D.check(path=='/api/upload','Неизвестный адрес загрузки.')
            s=get_session(q)
            slot=D.choice(q.get('slot'),('features','classes','edges') if s.kind=='elliptic' else ('first','second'))
            n=D.num(self.headers.get('Content-Length','0'),'Размер файла',1,MAX_UPLOAD)
            with s.lock:
                D.check(s.state=='upload','Сессия уже обработана или занята загрузкой.');s.state='uploading'
            part=s.path/(slot+'.part');dest=s.path/(slot+'.csv');h=hashlib.sha256()
            with part.open('wb') as f:
                rem=n
                while rem:
                    chunk=self.rfile.read(min(rem,1024*1024))
                    D.check(chunk,'Загрузка прервана.')
                    f.write(chunk);h.update(chunk);rem-=len(chunk)
            os.replace(part,dest)
            with s.lock:s.files[slot]=dest;s.hashes[slot]=h.hexdigest();s.state='upload'
            self.json(200,{'bytes':n,'sha256':h.hexdigest()})
        except (D.Problem,OSError,ValueError) as e:
            if part:
                try:part.unlink(missing_ok=True)
                except OSError:pass
                if s:s.state='upload'
            try:self.json(400,{'error':str(e)})
            except (BrokenPipeError,ConnectionResetError):pass
def main():
    parser=argparse.ArgumentParser(description='TxScope v2 :  локальный анализ CSV')
    parser.add_argument('--port',type=int,default=8766);parser.add_argument('--no-browser',action='store_true');args=parser.parse_args()
    with ThreadingHTTPServer(('127.0.0.1',args.port),Handler) as server:
        url=f'http://127.0.0.1:{server.server_port}'
        print('TxScope открыт: '+url+'\nCtrl+C :  остановить сервер. Файлы временные, исходники не изменяются.',flush=True)
        if not args.no_browser:threading.Timer(.6,lambda:webbrowser.open(url)).start()
        try:server.serve_forever()
        except KeyboardInterrupt:print('\nTxScope остановлен.')
if __name__=='__main__':main()
