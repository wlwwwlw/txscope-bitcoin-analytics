"""Fresh retrospective train/validation/test protocol; unknowns never train or evaluate."""
import math
from contextlib import closing
from data import dbopen, PACK, FSET, check, Problem, choice, num

def available():
    import importlib.util
    return {'sklearn':all(importlib.util.find_spec(m) is not None for m in ['numpy','sklearn','threadpoolctl']),'xgboost':importlib.util.find_spec('xgboost') is not None}

def train(path,opts,progress):
    try:
        import numpy as np
        from sklearn.preprocessing import StandardScaler
        from sklearn.linear_model import LogisticRegression
        from sklearn.ensemble import RandomForestClassifier, HistGradientBoostingClassifier
        from sklearn.metrics import average_precision_score,roc_auc_score
        from sklearn.utils.class_weight import compute_sample_weight
        from threadpoolctl import threadpool_limits
    except (ImportError,OSError) as exc:raise Problem('Для обучения установите библиотеки: python -m pip install -r txscope_v2/requirements-models.txt') from exc
    alg=choice(opts.get('algorithm','HGB'),('LR','RF','HGB','XGB','all'))
    fset=choice(opts.get('features','T18_I30'),('T18','T18_I30','ALL165','compare'))
    tr=num(opts.get('train_end',30),'Конец обучения',1,47);va=num(opts.get('val_end',39),'Конец валидации',2,48)
    check(tr<va,'Обучение должно предшествовать валидации.')
    fpr=num(opts.get('fpr',5),'Допустимый FPR, %',1,20)/100
    algos=['LR','RF','HGB'] if alg=='all' else [alg]
    if alg in ('XGB','all'):
        try:from xgboost import XGBClassifier
        except (ImportError,OSError) as exc:
            if alg=='XGB':raise Problem('XGBoost не установлен: python -m pip install xgboost') from exc
        else:
            if alg=='all':algos.append('XGB')
    sets=['T18','T18_I30','ALL165'] if fset=='compare' else [fset]
    scope=sorted(set([4]+[i for s in sets for i in FSET[s]]))
    colpos={v:i for i,v in enumerate(scope)}
    progress('Подготовка временных выборок')
    with closing(dbopen(path)) as c:
        n=c.execute('SELECT COUNT(*) FROM tx').fetchone()[0]
        X=np.empty((n,len(scope)),dtype=np.float64);ids=np.empty(n,dtype=np.int64);steps=np.empty(n,dtype=np.int16);y=np.empty(n,dtype=np.int8)
        for i,r in enumerate(c.execute('SELECT id,step,label,vec FROM tx ORDER BY id')):
            ids[i]=r['id'];steps[i]=r['step'];y[i]={'illicit':1,'licit':0,'unknown':-1}[r['label']];X[i]=np.frombuffer(r['vec'],dtype='<f8')[scope]
    known=y>=0;trainmask=(steps<=tr)&known;vmask=(steps>tr)&(steps<=va)&known;tmask=(steps>va)&known;predmask=steps>tr
    for name,m in [('Обучение',trainmask),('Валидация',vmask),('Тест',tmask)]:
        check(np.sum(y[m]==1)>=2 and np.sum(y[m]==0)>=2,f'{name}: необходимо не менее 2 операций каждого известного класса. Измените границы периода.')
    weights=compute_sample_weight('balanced',y[trainmask])
    ref_prevalence=float(y[vmask].mean())
    def threshold(yy,ss):
        # Whole equal-score groups; maximize TP subject to FPR then minimize FP.
        order=np.argsort(-ss,kind='stable');s=ss[order];v=yy[order];ends=np.r_[np.flatnonzero(s[1:]!=s[:-1]),len(s)-1]
        tp=np.r_[0,np.cumsum(v)[ends]];fp=np.r_[0,ends+1]-tp
        elig=np.flatnonzero(fp<=math.floor(fpr*int((yy==0).sum())+1e-10))
        best=elig[np.argmax(tp[elig])]
        return float(s[ends[best-1]]) if best else None
    def metrics(yy,ss,cut):
        p=int((yy==1).sum());neg=int((yy==0).sum());pred=(ss>=cut) if cut is not None else np.zeros(len(ss),dtype=bool)
        tp=int((pred&(yy==1)).sum());fp=int((pred&(yy==0)).sum())
        return {'n':p+neg,'illicit':p,'licit':neg,'prevalence':p/(p+neg) if p+neg else None,'ap':float(average_precision_score(yy,ss)) if p and neg else None,
                'ap_reference':float(average_precision_score(yy,ss,sample_weight=np.where(yy==1,ref_prevalence/p,(1-ref_prevalence)/neg))) if p and neg else None,
                'auc':float(roc_auc_score(yy,ss)) if p and neg else None,'recall':tp/p if p else None,'fpr':fp/neg if neg else None,'precision':tp/(tp+fp) if tp+fp else None,
                'tp':tp,'fp':fp,'fn':p-tp,'tn':neg-fp}
    models=[];best=None;best_ap=-1
    # Fit all on training, select using validation scores only, no test-score calls until selection is frozen.
    traincols={s:[colpos[i] for i in FSET[s]] for s in sets}
    xtrain=X[trainmask];xval=X[vmask];xpred=X[predmask]
    train_out=np.sort(xtrain[:,colpos[4]])
    def output_rule(x):
        v=x[:,colpos[4]];return 1-(np.searchsorted(train_out,v,'left')+np.searchsorted(train_out,v,'right'))/(2*len(train_out))
    def add(mid,ss,descriptor,fn,eligible=False):
        nonlocal best,best_ap
        cut=threshold(y[vmask],ss);m=metrics(y[vmask],ss,cut)
        models.append((mid,descriptor,fn,cut,m))
        if eligible and m['ap']>best_ap:best=mid;best_ap=m['ap']
    add('constant',np.full(vmask.sum(),y[trainmask].mean()),'Случайный ориентир (постоянный балл)',lambda x:np.full(len(x),y[trainmask].mean()))
    add('rule_L005',output_rule(xval),'Число выходов',output_rule)
    import warnings
    from sklearn.exceptions import ConvergenceWarning
    with threadpool_limits(limits=2):
        for a in algos:
            for s in sets:
                mid=a+'__'+s;cols=traincols[s];progress('Обучение '+mid)
                xx=xtrain[:,cols];scaler=None
                if a=='LR':scaler=StandardScaler();xx=scaler.fit_transform(xx);m=LogisticRegression(max_iter=1500,random_state=11)
                elif a=='RF':m=RandomForestClassifier(n_estimators=140,max_depth=14,min_samples_leaf=2,n_jobs=2,random_state=11)
                elif a=='HGB':m=HistGradientBoostingClassifier(max_iter=140,max_leaf_nodes=31,early_stopping=False,random_state=11)
                else:m=XGBClassifier(n_estimators=140,max_depth=5,learning_rate=.07,subsample=.85,colsample_bytree=.85,n_jobs=2,random_state=11,eval_metric='logloss')
                with warnings.catch_warnings():
                    warnings.filterwarnings('error',category=ConvergenceWarning)
                    try:m.fit(xx,y[trainmask],sample_weight=weights)
                    except ConvergenceWarning as exc:raise Problem('Логистическая регрессия не сошлась; выберите другой алгоритм или состав признаков.') from exc
                def predict(x,m=m,cols=cols,scaler=scaler):
                    z=x[:,cols]
                    return m.predict_proba(scaler.transform(z) if scaler is not None else z)[:,1]
                add(mid,predict(xval),s,predict,s!='ALL165')
        progress('Оценка на поздних шагах')
        output=[];saved=[];chosen_steps=None;drift=[]
        ypred=y[predmask];sp=steps[predmask];ip=ids[predmask]
        for mid,desc,fn,cut,v in models:
            ss=np.asarray(fn(xpred));check(np.isfinite(ss).all(),'Модель вернула некорректный балл.')
            periods={'validation':v}
            for p,mask in [('test',(sp>va)&(ypred>=0)),('early_test',(sp>va)&(sp<=va+3)&(ypred>=0)),('late_test',(sp>va+3)&(ypred>=0))]:
                periods[p]=metrics(ypred[mask],ss[mask],cut)
            output.append({'id':mid,'features':desc,'threshold':cut,'periods':periods})
            if mid==best:
                chosen_steps=[]
                def ks(a,b):
                    if len(a)<10 or len(b)<10:return None
                    a=np.sort(a);b=np.sort(b);points=np.union1d(a,b)
                    return float(np.max(np.abs(np.searchsorted(a,points,'right')/len(a)-np.searchsorted(b,points,'right')/len(b))))
                for step in sorted(set(sp[sp>va])):
                    mask=(sp==step)&(ypred>=0)
                    chosen_steps.append(dict(step=int(step),**metrics(ypred[mask],ss[mask],cut)))
                    ref=(sp<=va);cur=sp==step
                    row={'step':int(step),'all':ks(ss[ref],ss[cur])}
                    for label,cls in [('illicit',1),('licit',0),('unknown',-1)]:
                        row[label]=ks(ss[ref&(ypred==cls)],ss[cur&(ypred==cls)])
                    drift.append(row)
                # Only selected main candidate for ranking. Include validation scores for retrospective inspection.
                saved=[(mid,int(i),float(v)) for i,v in zip(ip,ss)]
        with closing(dbopen(path,True)) as c:
            c.execute('DELETE FROM score')
            c.executemany('INSERT INTO score VALUES(?,?,?)',saved);c.commit()
    return {'candidate':best,'models':output,'steps':chosen_steps or [],'drift':drift,'reference_prevalence':ref_prevalence,'train_end':tr,'val_end':va,'fpr_limit':fpr,
            'train_known':int(trainmask.sum()),'validation_known':int(vmask.sum()),'test_known':int(tmask.sum()),'algorithm':alg,'feature_set':fset,
            'parameters':'Новая историческая оценка, фиксированные настройки приложения; не повторение результатов ноутбука 06.'}
