"""ITKD unified correction service over immutable full-history materializations.

One SQLite WAL journal owns trades, OHLCV and EPS corrections, P1--P4 versions,
edge versions, and dependency records. All four families share ONE transaction tick.
The P4 population is the finite three-source exact-symbol universe in a supplied
20-joint-return / 10-stride full-batch base; it is not a corporate-action-vintage oracle.

EPS-TTM joins use an author-specified modeled fiscal-quarter availability calendar,
not created_at. Recorded created_at/published_date is retained in source correction
requests solely as an unverified diagnostic and does not control visibility.
"""
import bisect, hashlib, json, math, sqlite3, statistics, time
from collections import defaultdict
from pathlib import Path
import numpy as np


# Fixed modeled EPS-TTM availability calendar (NOT independently verified issuer disclosure dates).
MODELED_EPS_AVAILABILITY = {
    '2079/2080': ('2022-11-15','2023-02-14','2023-05-14','2023-08-14'),
    '2080/2081': ('2023-11-15','2024-02-14','2024-05-14','2024-08-14'),
    '2081/2082': ('2024-11-15','2025-02-14','2025-05-14','2025-08-14'),
    '2082/2083': ('2025-11-15','2026-02-14','2026-05-14','2026-08-14'),
    '2083/2084': ('2026-11-15', None, None, None),
}
def modeled_eps_date(fiscal_year, quarter):
    dates = MODELED_EPS_AVAILABILITY.get(str(fiscal_year))
    try:
        index=int(quarter)-1
        return dates[index] if dates and 0<=index<4 else None
    except (TypeError,ValueError):
        return None

def modeled_eligible_rows(rows, session_date):
    # A modeled quarter has one fixed availability day, ignoring mutable created_at.
    # Latest available reporting quarter wins; within that quarter the highest ID
    # is a deterministic non-vintage tie break, NOT a verified EPS restatement history.
    possible=[]
    for row in rows:
        available=modeled_eps_date(row.get('fiscal_year'),row.get('quarter'))
        if available and available<=session_date:
            possible.append((row,available))
    if not possible:return None
    record,available=max(possible,key=lambda item:(int(str(item[0]['fiscal_year']).split('/')[0]),int(item[0]['quarter']),int(item[0]['id'])))
    return {**record,'published_date':available}

def _canon(obj):return json.dumps(obj,sort_keys=True,separators=(',',':'),allow_nan=False)
def _key(parts):return _canon(parts)
def _eq(a,b,tol=1e-9):
    if a is None or b is None:return a is None and b is None
    if a.keys()!=b.keys():return False
    for k in a:
        x,y=a[k],b[k]
        if isinstance(x,(int,float)) and not isinstance(x,bool) and isinstance(y,(int,float)) and not isinstance(y,bool):
            if not math.isclose(x,y,abs_tol=tol,rel_tol=0):return False
        elif x!=y:return False
    return True

class UnifiedITKD:
    def __init__(self,raw,market,derived,p4,out_db,*,init=True):
        self.paths=[str(Path(x).resolve()) for x in (raw,market,derived,p4)]
        self.raw=sqlite3.connect(f'file:{self.paths[0]}?mode=ro',uri=True)
        self.market=sqlite3.connect(f'file:{self.paths[1]}?mode=ro',uri=True)
        self.derived=sqlite3.connect(f'file:{self.paths[2]}?mode=ro',uri=True)
        self.p4=sqlite3.connect(f'file:{self.paths[3]}?mode=ro',uri=True)
        out_db=Path(out_db);out_db.parent.mkdir(parents=True,exist_ok=True)
        self.db=sqlite3.connect(str(out_db),timeout=120)
        self.db.execute('PRAGMA journal_mode=WAL');self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('PRAGMA foreign_keys=ON');self.db.execute('PRAGMA busy_timeout=120000')
        self.db.executescript('''CREATE TABLE IF NOT EXISTS metadata(name TEXT PRIMARY KEY,value TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS events(tick INTEGER PRIMARY KEY,event_id TEXT NOT NULL UNIQUE,
            source TEXT NOT NULL,source_id TEXT NOT NULL,request_json TEXT NOT NULL,old_json TEXT,new_json TEXT,
            recorded_at TEXT DEFAULT CURRENT_TIMESTAMP);
          CREATE TABLE IF NOT EXISTS source_overrides(source TEXT,source_id TEXT,payload TEXT,
            PRIMARY KEY(source,source_id));
          CREATE TABLE IF NOT EXISTS broker_delta(symbol TEXT,trade_date TEXT,side TEXT,broker TEXT,delta INTEGER NOT NULL,
            PRIMARY KEY(symbol,trade_date,side,broker));
          CREATE TABLE IF NOT EXISTS stock_delta(symbol TEXT,trade_date TEXT,valid_delta INTEGER NOT NULL,qty_delta INTEGER NOT NULL,
            PRIMARY KEY(symbol,trade_date));
          CREATE TABLE IF NOT EXISTS pattern_versions(k TEXT NOT NULL,sys_from INTEGER NOT NULL CHECK(sys_from>0),sys_to INTEGER,
            payload TEXT,PRIMARY KEY(k,sys_from), CHECK(sys_to IS NULL OR sys_to>sys_from));
          CREATE INDEX IF NOT EXISTS pattern_asof ON pattern_versions(k,sys_from,sys_to);
          CREATE TABLE IF NOT EXISTS edge_versions(k TEXT NOT NULL,sys_from INTEGER NOT NULL CHECK(sys_from>0),sys_to INTEGER,
            qty INTEGER NOT NULL CHECK(qty>=0),PRIMARY KEY(k,sys_from), CHECK(sys_to IS NULL OR sys_to>sys_from));
          CREATE TABLE IF NOT EXISTS live_dependencies(k TEXT,source_ref TEXT,PRIMARY KEY(k,source_ref));
          CREATE INDEX IF NOT EXISTS dependency_reverse ON live_dependencies(source_ref);
          CREATE INDEX IF NOT EXISTS event_source_id ON events(source,source_id);''')
        self.universe=sorted({r[0] for r in self.p4.execute('SELECT DISTINCT symbol_a FROM p4_full_common')} |
                             {r[0] for r in self.p4.execute('SELECT DISTINCT symbol_b FROM p4_full_common')})
        self.universe_set=set(self.universe)
        dimension={'p4_universe':len(self.universe),'p4_base_count':self.p4.execute('SELECT COUNT(*) FROM p4_full_common').fetchone()[0],
                   'raw_count':self.raw.execute('SELECT COUNT(*) FROM floorsheet_import_manifest').fetchone()[0],
                   'derived_stages':self.derived.execute('SELECT COUNT(*) FROM build_stages WHERE completed=1').fetchone()[0],
                   'market_fundamentals':self.market.execute('SELECT COUNT(*) FROM fundamentals').fetchone()[0],
                   'market_adjusted_prices':self.market.execute("SELECT COUNT(*) FROM ohlcv WHERE source='adjusted'").fetchone()[0],
                   'published_date_semantics':'modeled fiscal-quarter schedule, fixed 17 dates; raw created_at only diagnostic'}
        # Pin the actual immutable SQLite baseline bytes, not merely table counts:
        # a different database with identical dimensions must not be replayed.
        source_content_sha256=[]
        for filename in self.paths:
            digest=hashlib.sha256()
            with open(filename,'rb') as source_file:
                for block in iter(lambda:source_file.read(1<<20),b''):
                    digest.update(block)
            source_content_sha256.append(digest.hexdigest())
        fingerprint=hashlib.sha256(_canon({'dimensions':dimension,'source_sha256':source_content_sha256}).encode()).hexdigest()
        prev=self.db.execute("SELECT value FROM metadata WHERE name='fingerprint'").fetchone()
        if prev and prev[0]!=fingerprint:raise ValueError('Source path/dimensions changed; refusing replay against different baseline')
        if not prev:
            self.db.execute('INSERT INTO metadata VALUES (?,?)',('fingerprint',fingerprint))
            self.db.execute('INSERT INTO metadata VALUES (?,?)',('dimensions',_canon(dimension)))
            self.db.execute('INSERT INTO metadata VALUES (?,?)',('source_sha256',_canon(source_content_sha256)))
            self.db.commit()
        self.tick=self.db.execute('SELECT COALESCE(MAX(tick),0) FROM events').fetchone()[0]
        self.overrides={(s,i):json.loads(v) if v is not None else None for s,i,v in self.db.execute('SELECT source,source_id,payload FROM source_overrides')}
        self.deltas={(s,d,side,b):int(q) for s,d,side,b,q in self.db.execute('SELECT symbol,trade_date,side,broker,delta FROM broker_delta')}
        self.stocks={(s,d):(int(n),int(q)) for s,d,n,q in self.db.execute('SELECT symbol,trade_date,valid_delta,qty_delta FROM stock_delta')}
        self._base_prices={};self._base_eps={};self._stock_days={};self._broker_cache={}
        self._base_trade_cache={};self._return_cache={}
        self._p4_window=20;self._p4_step=10

    def close(self):
        for con in [self.db,self.raw,self.market,self.derived,self.p4]:con.close()

    def _source_original(self,source,source_id):
        if source=='trade':
            if source_id not in self._base_trade_cache:
                r=self.raw.execute('SELECT trade_date,symbol,buyer,seller,quantity,rate,amount FROM floorsheet_full WHERE sn=?',(source_id,)).fetchone()
                if r and r[2] and r[3] and r[1] and r[4] and r[4]>0 and r[5] and r[5]>0 and r[6] is not None and r[6]>=0:
                    self._base_trade_cache[source_id]={'id':source_id,'date':r[0],'symbol':r[1],'buy':str(r[2]),'sell':str(r[3]),'qty':int(r[4])}
                else:self._base_trade_cache[source_id]=None
            return self._base_trade_cache[source_id]
        if source=='price':
            r=self.market.execute("SELECT symbol,trade_date,close,volume FROM ohlcv WHERE source='adjusted' AND source_id=?",(int(source_id),)).fetchone()
            return {'id':source_id,'symbol':r[0],'date':r[1],'close':float(r[2]),'volume':float(r[3]) if r[3] is not None else None} if r and r[2] is not None else None
        if source=='eps':
            r=self.market.execute("SELECT symbol,created_at,value_1,fiscal_year,quarter FROM fundamentals WHERE source_id=? AND metric='EPS - TTM'",(int(source_id),)).fetchone()
            return {'id':source_id,'symbol':r[0],'published_date':r[1],'eps':float(r[2]),'fiscal_year':r[3],'quarter':r[4]} if r and r[2] is not None else None
        raise ValueError(f'Unknown source type {source}')

    def source_current(self,source,source_id,tick=None):
        source_id=str(source_id)
        if tick is None or tick==self.tick:
            if (source,source_id) in self.overrides:return self.overrides[source,source_id]
            return self._source_original(source,source_id)
        if not 0<=tick<=self.tick:raise ValueError('System tick outside history')
        r=self.db.execute('SELECT new_json FROM events WHERE source=? AND source_id=? AND tick<=? ORDER BY tick DESC LIMIT 1',(source,source_id,tick)).fetchone()
        return (json.loads(r[0]) if r[0] is not None else None) if r is not None else self._source_original(source,source_id)

    def _prices_raw(self,s):
        if s not in self._base_prices:
            self._base_prices[s]={str(i):{'id':str(i),'symbol':s,'date':d,'close':float(close),'volume':float(vol) if vol is not None else None}
                for i,d,close,vol in self.market.execute("SELECT source_id,trade_date,close,volume FROM ohlcv WHERE source='adjusted' AND symbol=? AND close IS NOT NULL AND trade_date IS NOT NULL",(s,))}
        return self._base_prices[s]
    def _eps_raw(self,s):
        if s not in self._base_eps:
            self._base_eps[s]={str(i):{'id':str(i),'symbol':s,'published_date':dt,'eps':float(eps),'fiscal_year':fy,'quarter':q}
                 for i,dt,eps,fy,q in self.market.execute("SELECT source_id,created_at,value_1,fiscal_year,quarter FROM fundamentals WHERE metric='EPS - TTM' AND symbol=? AND value_1 IS NOT NULL",(s,))}
        return self._base_eps[s]
    def _source_rows(self,source,s,proposed=None):
        base=self._prices_raw(s) if source=='price' else self._eps_raw(s)
        all_rows=dict(base)
        for (src,sid),r in self.overrides.items():
            if src==source:
                if sid in all_rows:all_rows.pop(sid)
                if r is not None and r['symbol']==s:all_rows[sid]=r
        if proposed and proposed[0]==source:
            _,sid,replacement=proposed
            all_rows.pop(sid,None)
            if replacement is not None and replacement['symbol']==s:all_rows[sid]=replacement
        return list(all_rows.values())

    def price_series(self,s,proposed=None):
        # With duplicate source rows on a day, the highest original source ID wins.
        bydate={}
        for r in self._source_rows('price',s,proposed):
            d=r['date'];old=bydate.get(d)
            if old is None or int(r['id'])>int(old['id']):bydate[d]=r
        days=sorted(bydate)
        result={}
        for j,d in enumerate(days):
            r=bydate[d];close=float(r['close']);prev=bydate[days[j-1]] if j else None
            ret=(close/float(prev['close'])-1) if prev and close>0 and float(prev['close'])>0 else None
            history=[bydate[dd]['volume'] for dd in days[max(0,j-20):j]]
            good=[float(v) for v in history if v is not None and math.isfinite(v)]
            median=statistics.median(good) if len(good)>=5 else None
            vol=float(r['volume']) if r['volume'] is not None else None
            ratio=vol/median if vol is not None and median is not None and median>0 else None
            result[d]={'id':r['id'],'symbol':s,'date':d,'close':close,'volume':vol,'return':ret,'ratio':ratio}
        return result
    def eps_asof(self,s,d,proposed=None):
        return modeled_eligible_rows(self._source_rows('eps',s,proposed), d)

    def _days(self,s,stocks=None):
        if s not in self._stock_days:
            self._stock_days[s]={d:(int(n),int(q)) for d,n,q in self.derived.execute('SELECT trade_date,valid_trades,qty FROM stock_sessions WHERE symbol=?',(s,))}
        base=self._stock_days[s];overlay=self.stocks if stocks is None else stocks
        days=set(base)
        for (ss,d),(n,q) in overlay.items():
            if ss==s:days.add(d)
        out={d:(base.get(d,(0,0))[0]+overlay.get((s,d),(0,0))[0],base.get(d,(0,0))[1]+overlay.get((s,d),(0,0))[1]) for d in days}
        if any(n<0 or q<0 for n,q in out.values()):raise AssertionError('Negative stock-session aggregate')
        return {d:v for d,v in out.items() if v[1]>0}

    def broker_edges(self,s,d,side,deltas=None):
        k=(s,d,side)
        if k not in self._broker_cache:
            self._broker_cache[k]=dict((str(b),int(q)) for b,q in self.derived.execute('SELECT broker,qty FROM broker_sessions WHERE symbol=? AND trade_date=? AND side=?',(s,d,side)))
        out=self._broker_cache[k].copy();diff=self.deltas if deltas is None else deltas
        for (sym,dt,si,broker),q in diff.items():
            if (sym,dt,si)==k:
                n=out.get(broker,0)+q
                if n<0:raise AssertionError('Negative broker quantity')
                if n:out[broker]=n
                else:out.pop(broker,None)
        return out

    def _compute(self,key,*,deltas=None,stocks=None,proposed=None,series=None,eps_cache=None):
        family=key[0]
        if family in ('P1','P2'):
            _,s,d,*side=key;day_map=self._days(s,stocks)
            if d not in day_map:return None
            if family=='P1':
                buy=self.broker_edges(s,d,'buy',deltas);sell=self.broker_edges(s,d,'sell',deltas)
                if not buy or not sell:return None
                def hhi(q):
                    total=sum(q.values());return sum(float(x)*x for x in q.values())/(total*float(total))
                px=(series or {}).get(s)
                if px is None:px=self.price_series(s,proposed)
                feature=px.get(d);ret=feature['return'] if feature else None;ratio=feature['ratio'] if feature else None
                bh=hhi(buy);sh=hhi(sell);eligible=int(ret is not None and ratio is not None)
                raw=int(bh>=.5-1e-14 and ((ret is not None and abs(ret)>=.05) or (ratio is not None and ratio>=2)))
                n,qty=day_map[d]
                return {'trade_date':d,'symbol':s,'trades':None,'valid_trades':n,'qty':qty,'buy_hhi':bh,'sell_hhi':sh,
                        'return_1d':ret,'volume_ratio':ratio,'eligible':eligible,'raw_candidate':raw,'candidate':int(raw and eligible),
                        'price_source_id':int(feature['id']) if feature else None}
            dates=sorted(day_map);j=bisect.bisect_left(dates,d)
            if j==0:return None
            prev=dates[j-1];side=side[0]
            a=self.broker_edges(s,d,side,deltas);b=self.broker_edges(s,prev,side,deltas)
            sa=sum(a.values());sb=sum(b.values())
            if not sa or not sb:return None
            val=.5*sum(abs(a.get(k,0)/sa-b.get(k,0)/sb) for k in set(a)|set(b))
            return {'trade_date':d,'symbol':s,'prev_date':prev,'side':side,'tv_distance':max(0.,min(1.,val)),'candidate':int(val>=.5)}
        if family=='P3':
            _,s,d=key
            px=(series or {}).get(s)
            if px is None:px=self.price_series(s,proposed)
            feature=px.get(d)
            if not feature or feature['return'] is None:return None
            ep=self.eps_asof(s,d,proposed)
            if ep is None:return None
            return {'trade_date':d,'symbol':s,'price_source_id':int(feature['id']),'close':feature['close'],'return_1d':feature['return'],
                    'eps_source_id':int(ep['id']),'eps_ttm':ep['eps'],'availability_proxy':ep['published_date'],
                    'fiscal_year':ep['fiscal_year'],'quarter':ep['quarter'],'candidate':int(feature['return']>=.05 and ep['eps']<0),
                    'availability_basis':'MODELED_FISCAL_QUARTER_UNVERIFIED'}
        raise ValueError(key)

    def _baseline(self,key):
        family=key[0]
        if family=='P4':
            _,a,b,d=key
            r=self.p4.execute('SELECT correlation,shared_sessions FROM p4_full_common WHERE symbol_a=? AND symbol_b=? AND window_end=?',(a,b,d)).fetchone()
            return {'window_end':d,'symbol_a':a,'symbol_b':b,'correlation':float(r[0]),'shared_sessions':int(r[1])} if r else None
        if family=='P3':
            # IMPORTANT: the historical immutable derived.p3 was built with created_at.
            # It is NOT a valid baseline under the modeled disclosure calendar.
            _,sym,day=key
            r=self.derived.execute('SELECT source_id,close,return_1d FROM price_features WHERE symbol=? AND trade_date=?',(sym,day)).fetchone()
            if r is None or r[2] is None:return None
            e=modeled_eligible_rows(self._eps_raw(sym).values(),day)
            if e is None:return None
            return {'trade_date':day,'symbol':sym,'price_source_id':int(r[0]),'close':float(r[1]),
               'return_1d':float(r[2]),'eps_source_id':int(e['id']),'eps_ttm':e['eps'],
               'availability_proxy':e['published_date'],'fiscal_year':e['fiscal_year'],
               'quarter':e['quarter'],'candidate':int(float(r[2])>=.05 and e['eps']<0),
               'availability_basis':'MODELED_FISCAL_QUARTER_UNVERIFIED'}
        self.derived.row_factory=sqlite3.Row
        try:
            if family=='P1':r=self.derived.execute('SELECT * FROM p1 WHERE symbol=? AND trade_date=?',(key[1],key[2])).fetchone()
            elif family=='P2':r=self.derived.execute('SELECT * FROM p2 WHERE symbol=? AND trade_date=? AND side=?',(key[1],key[2],key[3])).fetchone()
            else:raise ValueError(key)
            out=dict(r) if r else None
        finally:self.derived.row_factory=None
        if family=='P2' and out:out['candidate']=int(out['tv_distance']>=.5)
        return out

    def pattern_asof(self,key,tick=None):
        tick=self.tick if tick is None else tick
        if not 0<=tick<=self.tick:raise ValueError('Invalid historical tick')
        row=self.db.execute('SELECT payload FROM pattern_versions WHERE k=? AND sys_from<=? AND (sys_to IS NULL OR sys_to>?) ORDER BY sys_from DESC LIMIT 1',(_key(key),tick,tick)).fetchone()
        if row is not None:return json.loads(row[0]) if row[0] is not None else None
        return self._baseline(key)

    def edge_asof(self,k,tick=None):
        tick=self.tick if tick is None else tick
        if not 0<=tick<=self.tick:raise ValueError('Invalid historical tick')
        row=self.db.execute('SELECT qty FROM edge_versions WHERE k=? AND sys_from<=? AND (sys_to IS NULL OR sys_to>?) ORDER BY sys_from DESC LIMIT 1',(_key(k),tick,tick)).fetchone()
        if row is not None:return row[0]
        return self._broker_cache.get(k[:3],{}).get(k[3],0) if k[:3] in self._broker_cache else int((self.derived.execute('SELECT qty FROM broker_sessions WHERE symbol=? AND trade_date=? AND side=? AND broker=?',k).fetchone() or [0])[0])

    def _p4_partner_rows(self,s,proposed=None):
        if proposed is None and s in self._return_cache:return self._return_cache[s]
        if proposed is None and not any(src=='price' and
             ((r is not None and r['symbol']==s) or (self._source_original('price',sid) or {}).get('symbol')==s)
             for (src,sid),r in self.overrides.items()):
            # The derived-return table is the exact immutable source used to build P4.
            out={d:float(v) for d,v in self.derived.execute('SELECT trade_date,return_1d FROM price_features WHERE symbol=? AND return_1d IS NOT NULL',(s,)) if math.isfinite(v)}
        else:
            sr=self.price_series(s,proposed)
            out={d:row['return'] for d,row in sr.items() if row['return'] is not None and math.isfinite(row['return'])}
        if proposed is None:self._return_cache[s]=out
        return out

    def _p4_value_only_changes(self,source_sym,changed_dates,proposal):
        # Fixed price calendar -> exactly the windows containing the two changed returns.
        if source_sym not in self.universe_set:
            return {},0  # fixed P4 cohort: no new pair admission from an external stock
        changes={};rr=self._p4_partner_rows(source_sym,proposal);paircount=0
        for other in self.universe:
            if other==source_sym:continue
            a,b=sorted((source_sym,other));oo=self._p4_partner_rows(other)
            common=sorted(set(rr)&set(oo));n=len(common)
            if n<20:continue
            paircount+=1
            indexes=[i for i,d in enumerate(common) if d in changed_dates]
            if not indexes:continue
            endings=set()
            for i in indexes:
                for e in range(max(19,i),min(n-1,i+19)+1):
                    if (e+1-20)%10==0:endings.add(e)
            for e in endings:
                days=common[e-19:e+1]
                x=np.fromiter((rr[d] if source_sym==a else oo[d] for d in days),dtype=float,count=20)
                y=np.fromiter((oo[d] if source_sym==a else rr[d] for d in days),dtype=float,count=20)
                if x.std()==0 or y.std()==0:new=None
                else:
                    corr=float(np.corrcoef(x,y)[0,1]);corr=max(-1.,min(1.,corr))
                    new={'window_end':days[-1],'symbol_a':a,'symbol_b':b,'correlation':corr,'shared_sessions':20}
                key=('P4',a,b,days[-1]);prev=self.pattern_asof(key)
                if not _eq(prev,new,1e-8):changes[key]=new
        return changes,paircount

    @staticmethod
    def _p4_pair(a,b,x,y):
        common=sorted(x.keys()&y.keys());n=len(common);w=20;step=10
        if n<w:return {}
        xx=np.fromiter((x[d] for d in common),dtype='f8',count=n)
        yy=np.fromiter((y[d] for d in common),dtype='f8',count=n)
        ends=np.arange(w,n+1,step)
        X=np.r_[0.,np.cumsum(xx)];Y=np.r_[0.,np.cumsum(yy)]
        XX=np.r_[0.,np.cumsum(xx*xx)];YY=np.r_[0.,np.cumsum(yy*yy)];XY=np.r_[0.,np.cumsum(xx*yy)]
        sx=X[ends]-X[ends-w];sy=Y[ends]-Y[ends-w]
        vx=XX[ends]-XX[ends-w]-sx*sx/w;vy=YY[ends]-YY[ends-w]-sy*sy/w
        cv=XY[ends]-XY[ends-w]-sx*sy/w
        good=(vx>1e-22)&(vy>1e-22)
        rho=np.zeros(len(ends));rho[good]=cv[good]/np.sqrt(vx[good]*vy[good])
        return {common[e-1]:{'window_end':common[e-1],'symbol_a':a,'symbol_b':b,'correlation':float(np.clip(v,-1,1)),'shared_sessions':w}
              for e,v,ok in zip(ends,rho,good&np.isfinite(rho)) if ok}

    def _p4_changes(self,syms,proposed):
        changes={};paircount=0
        corrected={s:self._p4_partner_rows(s,proposed) for s in syms if s in self.universe_set}
        if not corrected:return changes,paircount
        for a_idx,a in enumerate(self.universe):
            for b in self.universe[a_idx+1:]:
                if a not in corrected and b not in corrected:continue
                paircount+=1
                xa=corrected.get(a) if a in corrected else self._p4_partner_rows(a)
                yb=corrected.get(b) if b in corrected else self._p4_partner_rows(b)
                values=self._p4_pair(a,b,xa,yb)
                base_dates={r[0] for r in self.p4.execute('SELECT window_end FROM p4_full_common WHERE symbol_a=? AND symbol_b=?',(a,b))}
                prefix=_key(('P4',a,b))[:-1]+','
                active_extra=set()
                for (kk,) in self.db.execute('SELECT k FROM pattern_versions WHERE sys_to IS NULL AND k>=? AND k<?',
                                             (prefix,prefix+'\uffff')):
                    try:active_extra.add(json.loads(kk)[3])
                    except (ValueError,IndexError):pass
                for day in (base_dates|set(values)|active_extra):
                    key=('P4',a,b,day)
                    prev=self.pattern_asof(key)
                    new=values.get(day)
                    if not _eq(prev,new,tol=1e-8):changes[key]=new
        return changes,paircount

    def _refs(self,key,payload):
        if payload is None:return []
        f=key[0]
        if f=='P1':return [f'trade_session:{key[1]}:{key[2]}',f'price_session:{key[1]}:{key[2]}']
        if f=='P2':return [f'trade_session:{key[1]}:{key[2]}',f'trade_session:{key[1]}:{payload["prev_date"]}']
        if f=='P3':return [f'price:{payload["price_source_id"]}',f'eps:{payload["eps_source_id"]}']
        if f=='P4':return [f'price_symbol:{key[1]}',f'price_symbol:{key[2]}',f'joint_window_end:{key[3]}']
        return []

    def _affected_keys(self,source,old,new,new_stocks,proposal):
        touched={r['symbol'] for r in (old,new) if r}
        changes={};series={}
        if source=='trade':
            for r in (old,new):
                if r is None:continue
                s,d=r['symbol'],r['date']
                changes[('P1',s,d)]=None
                dates=sorted(set(self._days(s))|set(self._days(s,new_stocks)))
                j=bisect.bisect_left(dates,d)
                for dt in dates[max(0,j-1):min(len(dates),j+3)]:
                    for side in ('buy','sell'):changes[('P2',s,dt,side)]=None
        elif source=='price':
            value_only=old is not None and new is not None and (old['symbol'],old['date'])==(new['symbol'],new['date'])
            for s in touched:
                series[s]=self.price_series(s,proposal)
                if value_only:
                    days=sorted(self.price_series(s));j=bisect.bisect_left(days,old['date'])
                    changed={old['date']}
                    if j+1<len(days):changed.add(days[j+1])
                    p1_days=set(changed)
                    if old['volume']!=new['volume']:p1_days.update(days[j+1:j+21])
                    for d in p1_days:
                        if d in self._days(s):changes[('P1',s,d)]=None
                    for d in changed:changes[('P3',s,d)]=None
                else:
                    # Date or symbol movement changes the ordered calendar, so use its closure.
                    for d in self._days(s):changes[('P1',s,d)]=None
                    for d in set(self.price_series(s))|set(series[s]):changes[('P3',s,d)]=None
        elif source=='eps':
            for s in touched:
                series[s]=self.price_series(s)
                for d in series[s]:changes[('P3',s,d)]=None
        return changes,series,touched

    def apply(self,event,*,inject_failure=False):
        """One atomic commit for source, broker state, P1/P2/P3/P4, dependencies, graph versions.

        Request {'event_id':..., 'source':'trade'|'price'|'eps', 'id':..., 'new':record|None}.
        Repeating an identical request is idempotent. No partial commit on an injected crash.
        """
        required={'event_id','source','id','new'}
        if not required<=event.keys():raise ValueError('Event missing required fields')
        eid=str(event['event_id']);source=event['source'];sid=str(event['id']);new=event['new']
        if source not in ('trade','price','eps'):raise ValueError('Unknown source')
        request={'event_id':eid,'source':source,'id':sid,'new':new}
        encoded=_canon(request)
        old_event=self.db.execute('SELECT tick,request_json FROM events WHERE event_id=?',(eid,)).fetchone()
        if old_event:
            if old_event[1]!=encoded:raise ValueError('Conflicting duplicate event ID')
            return {'duplicate':True,'tick':old_event[0]}
        if new is not None:
            new=dict(new);new['id']=str(new['id'])
            if new['id']!=sid or not new.get('symbol'):raise ValueError('Invalid new source identity')
            if source=='trade':
                if not new.get('date') or not new.get('buy') or not new.get('sell') or type(new.get('qty'))!=int or new['qty']<=0:raise ValueError('Invalid trade')
                new['buy']=str(new['buy']);new['sell']=str(new['sell'])
            elif source=='price':
                if not new.get('date') or not math.isfinite(float(new.get('close',float('nan')))) or float(new['close'])<=0:raise ValueError('Invalid close')
                if new.get('volume') is not None and (not math.isfinite(float(new['volume'])) or float(new['volume'])<0):raise ValueError('Invalid volume')
                new['close']=float(new['close']);new['volume']=float(new['volume']) if new.get('volume') is not None else None
            else:
                if not new.get('published_date') or not math.isfinite(float(new.get('eps',float('nan')))):raise ValueError('Invalid EPS')
                new['eps']=float(new['eps']);new.setdefault('fiscal_year',None);new.setdefault('quarter',None)
        t_start_ns=time.perf_counter_ns()
        self.db.execute('BEGIN IMMEDIATE')
        t_begin_ns=time.perf_counter_ns()
        try:
            old=self.source_current(source,sid)
            t_lookup_ns=time.perf_counter_ns()
            # Matched-policy extension: perform alternative SQL maintenance inside
            # the SAME BEGIN IMMEDIATE transaction before deriving P1--P4.
            # Default unified-journal policy performs no additional maintenance.
            hook=getattr(self,'_before_derived_recompute',None)
            if hook is not None:hook(source,sid,old,new)
            t_backend_ns=time.perf_counter_ns()
            proposed=(source,sid,new)
            ndeltas=dict(self.deltas);nstocks=dict(self.stocks)
            graph_keys=set()
            if source=='trade':
                for r,sign in ((old,-1),(new,1)):
                    if r is None:continue
                    k=(r['symbol'],r['date'])
                    x,y=nstocks.get(k,(0,0));nstocks[k]=(x+sign,y+sign*r['qty'])
                    for side,field in (('buy','buy'),('sell','sell')):
                        g=(r['symbol'],r['date'],side,r[field]);ndeltas[g]=ndeltas.get(g,0)+sign*r['qty'];graph_keys.add(g)
                for k in graph_keys:
                    s,d,side,broker=k
                    if self.broker_edges(s,d,side,ndeltas).get(broker,0)<0:raise AssertionError('Negative broker quantity')
                for s in {r['symbol'] for r in (old,new) if r}:self._days(s,nstocks)
            t_edge_calc_ns=time.perf_counter_ns()
            candidates,series,syms=self._affected_keys(source,old,new,nstocks,proposed)
            dirty={}
            for k in sorted(candidates):
                new_payload=self._compute(k,deltas=ndeltas,stocks=nstocks,proposed=proposed,series=series)
                if k[0]=='P1' and new_payload is not None:
                    # Source stock_sessions stores every trade count separately. Our overlay
                    # changes valid count and quantities; unchanged total-trades remain source value.
                    orig=self.derived.execute('SELECT trades,valid_trades FROM stock_sessions WHERE symbol=? AND trade_date=?',(k[1],k[2])).fetchone()
                    valid0=orig[1] if orig else 0
                    new_payload['trades']=(orig[0] if orig else 0)+(new_payload['valid_trades']-valid0)
                if not _eq(self.pattern_asof(k),new_payload):dirty[k]=new_payload
            p4pairs=0
            if getattr(self,'full_recompute_all_p4',False):
                p4diff,p4pairs=self._p4_changes(set(self.universe),proposed)
                dirty.update(p4diff)
            elif source=='price':
                # A volume-only correction does not affect correlation; unchanged calendars
                # touch at most 2 return positions and at most 4 windows per stock pair.
                if old is None or new is None or (old['symbol'],old['date'],old['close'])!=(new['symbol'],new['date'],new['close']):
                    if old is not None and new is not None and (old['symbol'],old['date'])==(new['symbol'],new['date']):
                        pricedates=sorted(self.price_series(old['symbol']));j=bisect.bisect_left(pricedates,old['date'])
                        rd={old['date']}
                        if j+1<len(pricedates):rd.add(pricedates[j+1])
                        p4diff,p4pairs=self._p4_value_only_changes(old['symbol'],rd,proposed)
                    else:p4diff,p4pairs=self._p4_changes(syms,proposed)
                    dirty.update(p4diff)
            t_pattern_calc_ns=time.perf_counter_ns()
            gchanges={}
            for k in graph_keys:
                if self.edge_asof(k)!=self.broker_edges(k[0],k[1],k[2],ndeltas).get(k[3],0):
                    gchanges[k]=self.broker_edges(k[0],k[1],k[2],ndeltas).get(k[3],0)
            t_graph_check_ns=time.perf_counter_ns()
            tick=self.tick+1
        except BaseException:
            self.db.rollback()
            raise
        # The BEGIN IMMEDIATE lock covers read/closure/recompute AND all version writes.
        version_write_ns=dependency_write_ns=edge_write_ns=0
        t_write_start_ns=time.perf_counter_ns()
        try:
            self.db.execute('INSERT INTO events(tick,event_id,source,source_id,request_json,old_json,new_json) VALUES (?,?,?,?,?,?,?)',
                            (tick,eid,source,sid,encoded,_canon(old) if old is not None else None,_canon(new) if new is not None else None))
            self.db.execute('INSERT OR REPLACE INTO source_overrides VALUES (?,?,?)',(source,sid,_canon(new) if new is not None else None))
            if source=='trade':
                for k in graph_keys:
                    self.db.execute('INSERT OR REPLACE INTO broker_delta VALUES (?,?,?,?,?)',(*k,ndeltas[k]))
                for k in {(r['symbol'],r['date']) for r in (old,new) if r}:
                    self.db.execute('INSERT OR REPLACE INTO stock_delta VALUES (?,?,?,?)',(*k,*nstocks[k]))
            t_source_writes_ns=time.perf_counter_ns()
            for k,payload in dirty.items():
                t_part_ns=time.perf_counter_ns()
                kk=_key(k)
                self.db.execute('UPDATE pattern_versions SET sys_to=? WHERE k=? AND sys_to IS NULL',(tick,kk))
                self.db.execute('INSERT INTO pattern_versions VALUES (?,?,?,?)',(kk,tick,None,_canon(payload) if payload is not None else None))
                version_write_ns+=time.perf_counter_ns()-t_part_ns
                t_dep_ns=time.perf_counter_ns()
                self.db.execute('DELETE FROM live_dependencies WHERE k=?',(kk,))
                self.db.executemany('INSERT INTO live_dependencies VALUES (?,?)',[(kk,ref) for ref in self._refs(k,payload)])
                dependency_write_ns+=time.perf_counter_ns()-t_dep_ns
            for k,qty in gchanges.items():
                t_part_ns=time.perf_counter_ns()
                kk=_key(k)
                self.db.execute('UPDATE edge_versions SET sys_to=? WHERE k=? AND sys_to IS NULL',(tick,kk))
                self.db.execute('INSERT INTO edge_versions VALUES (?,?,?,?)',(kk,tick,None,qty))
                edge_write_ns+=time.perf_counter_ns()-t_part_ns
            if inject_failure:raise RuntimeError('Injected failure before COMMIT')
            t_commit_start_ns=time.perf_counter_ns()
            self.db.commit()
            t_commit_end_ns=time.perf_counter_ns()
        except BaseException:
            self.db.rollback();raise
        self.tick=tick;self.overrides[source,sid]=new
        self.deltas=ndeltas;self.stocks=nstocks
        if source=='price':self._return_cache.clear()
        return {'timing_ms':{'lookup':(t_lookup_ns-t_start_ns)/1e6,
                'backend_sql_maintenance':(t_backend_ns-t_lookup_ns)/1e6,
                'broker_edge_precompute':(t_edge_calc_ns-t_backend_ns)/1e6,
                'pattern_recompute':(t_pattern_calc_ns-t_edge_calc_ns)/1e6,
                'changed_edge_check':(t_graph_check_ns-t_pattern_calc_ns)/1e6,
                'source_delta_writes':(t_source_writes_ns-t_write_start_ns)/1e6,
                'version_writes':version_write_ns/1e6,
                'dependency_writes':dependency_write_ns/1e6,
                'edge_history_writes':edge_write_ns/1e6,
                'commit':(t_commit_end_ns-t_commit_start_ns)/1e6,
                'begin_commit':(t_commit_end_ns-t_begin_ns)/1e6,
                'full_call':(t_commit_end_ns-t_start_ns)/1e6},
                'duplicate':False,'tick':tick,'family_changes':{f:sum(k[0]==f for k in dirty) for f in ('P1','P2','P3','P4')},
                'graph_versions':len(gchanges),'p4_pairs_examined':p4pairs,'total_pattern_versions':len(dirty)}

    def audit_interval_chains(self):
        problems=[]
        for table in ('pattern_versions','edge_versions'):
            rows=self.db.execute(f'SELECT k,sys_from,sys_to FROM {table} ORDER BY k,sys_from')
            last_key=None;last_to=None
            for k,start,end in rows:
                if end is not None and end<=start: problems.append((table,k,'nonpositive',start,end))
                if k==last_key:
                    if last_to is None: problems.append((table,k,'overlapping_open',start,end))
                    elif last_to!=start: problems.append((table,k,'gap_or_overlap',last_to,start))
                last_key,last_to=k,end
        return {'problems':problems[:100],'problem_count':len(problems)}

    def integrity(self):
        return {'quick_check':self.db.execute('PRAGMA quick_check').fetchone()[0],
                'tick':self.tick,'events':self.db.execute('SELECT COUNT(*) FROM events').fetchone()[0],
                'pattern_versions':self.db.execute('SELECT COUNT(*) FROM pattern_versions').fetchone()[0],
                'edge_versions':self.db.execute('SELECT COUNT(*) FROM edge_versions').fetchone()[0],
                'dependencies':self.db.execute('SELECT COUNT(*) FROM live_dependencies').fetchone()[0],
                'invalid_intervals':self.db.execute('SELECT COUNT(*) FROM pattern_versions WHERE sys_to IS NOT NULL AND sys_to<=sys_from').fetchone()[0],
                'interval_chain_violations':self.audit_interval_chains()['problem_count'],
                'missing_event_ticks':self.tick-self.db.execute('SELECT COUNT(*) FROM events').fetchone()[0]}
