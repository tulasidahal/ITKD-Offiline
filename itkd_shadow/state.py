"""Local-only version journal. SQLite transaction owns the entire observed batch."""
import hashlib,json,sqlite3,time
from pathlib import Path
from datetime import datetime,timezone
from itertools import combinations
from collections import Counter
from .evaluator import Evaluator
from .research_engine import _eq

def canon(x): return json.dumps(x,sort_keys=True,separators=(',',':'),allow_nan=False)
def digest(x): return hashlib.sha256(canon(x).encode()).hexdigest()
def utc(): return datetime.now(timezone.utc).isoformat()

class Journal:
    def __init__(self,path,scope):
        path=Path(path).resolve(); path.parent.mkdir(parents=True,exist_ok=True)
        self.db=sqlite3.connect(path,timeout=30); self.db.execute('PRAGMA journal_mode=WAL'); self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''CREATE TABLE IF NOT EXISTS config(k TEXT PRIMARY KEY,v TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS runs(tick INTEGER PRIMARY KEY, observed_at TEXT NOT NULL, summary TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS source_versions(k TEXT NOT NULL, first_tick INTEGER NOT NULL, last_tick INTEGER, payload TEXT NOT NULL, PRIMARY KEY(k,first_tick));
        CREATE UNIQUE INDEX IF NOT EXISTS src_live ON source_versions(k) WHERE last_tick IS NULL;
        CREATE TABLE IF NOT EXISTS output_versions(k TEXT NOT NULL, first_tick INTEGER NOT NULL, last_tick INTEGER, payload TEXT, refs TEXT NOT NULL, PRIMARY KEY(k,first_tick));
        CREATE UNIQUE INDEX IF NOT EXISTS out_live ON output_versions(k) WHERE last_tick IS NULL;''')
        self.scope=scope
        old=self.db.execute("SELECT v FROM config WHERE k='scope'").fetchone()
        if old and not self._scope_compatible(json.loads(old[0]), scope):
            self.close(); raise ValueError('State scope/config changed incompatibly; use the original market shard configuration or a new state directory')

    @staticmethod
    def _scope_compatible(old, new):
        """Permit append-only symbol-universe growth within a pinned shard.

        Every other scope dimension (models, date modes, P4 cohort, rule version,
        ClickHouse table and shard count) must remain byte-for-byte equivalent.
        Removing or moving symbols is rejected.
        """
        if old == new:
            return True
        old_other = dict(old); new_other = dict(new)
        old_symbols = set(old_other.pop('symbols', []))
        new_symbols = set(new_other.pop('symbols', []))
        return old_other == new_other and old_symbols.issubset(new_symbols)
    def close(self): self.db.close()
    def current(self,table):
        assert table in ('source_versions','output_versions')
        return {tuple(json.loads(k)):(json.loads(p) if p is not None else None,t) for k,p,t in self.db.execute(f'SELECT k,payload,first_tick FROM {table} WHERE last_tick IS NULL')}
    def asof(self,tick=None,family=None):
        last=self.db.execute('SELECT COALESCE(MAX(tick),0) FROM runs').fetchone()[0]
        tick=last if tick is None else tick
        if not 0<=tick<=last: raise ValueError('Unknown system tick')
        return [{'key':json.loads(k),'payload':json.loads(p),'source_versions':json.loads(refs),'system_tick':t} for k,p,refs,t in self.db.execute('SELECT k,payload,refs,first_tick FROM output_versions WHERE first_tick<=? AND (last_tick IS NULL OR last_tick>?) AND payload IS NOT NULL ORDER BY k',(tick,tick)) if not family or json.loads(k)[0]==family]
    def run(self,fetch,accept_removals=False,verify=False,metadata=None):
        started=time.perf_counter(); self.db.execute('BEGIN IMMEDIATE')
        try:
            oldscope=self.db.execute("SELECT v FROM config WHERE k='scope'").fetchone()
            if oldscope:
                old_value=json.loads(oldscope[0])
                if not self._scope_compatible(old_value, self.scope):
                    raise ValueError('Scope changed incompatibly')
                if old_value != self.scope:
                    self.db.execute("UPDATE config SET v=? WHERE k='scope'",(canon(self.scope),))
            else:
                self.db.execute("INSERT INTO config VALUES('scope',?)",(canon(self.scope),))
            tick=self.db.execute('SELECT COALESCE(MAX(tick),0)+1 FROM runs').fetchone()[0]
            old=self.current('source_versions'); inputs=fetch(set(old)); fetched_at=utc(); read_seconds=time.perf_counter()-started
            active={k:p for k,(p,t) in old.items()}; source_ticks={k:t for k,(p,t) in old.items()}
            changed=set(); input_rows=0
            for k,rows in sorted(inputs.items()):
                rows=sorted(rows,key=lambda r:str(r['id'])); input_rows+=len(rows)
                if len({str(r['id']) for r in rows})!=len(rows): raise ValueError(f'Duplicate source ID in {k}')
                prev=active.get(k)
                if prev is not None and not accept_removals and ({str(r['id']) for r in prev}-{str(r['id']) for r in rows}): raise ValueError(f'Source rows disappeared at {k}; verify completeness, then use --accept-removals')
                if prev==rows: continue
                changed.add(k); active[k]=rows; source_ticks[k]=tick
                key=canon(k); self.db.execute('UPDATE source_versions SET last_tick=? WHERE k=? AND last_tick IS NULL',(tick,key)); self.db.execute('INSERT INTO source_versions VALUES(?,?,NULL,?)',(key,tick,canon(rows)))
            # Contract IDs are globally unique within the observed scope, including untouched slices.
            contract_ids=set()
            for k,rows in active.items():
                if k[0]!='trade': continue
                for r in rows:
                    if r['id'] in contract_ids: raise ValueError('Contract ID repeated across observed sessions; re-read both old and new slices')
                    contract_ids.add(r['id'])
            hashes={k:digest(rows) for k,rows in active.items()}
            e=Evaluator(active); syms={k[1] for k in changed if k[0] in ('trade','adjusted','eps')}; price_syms={k[1] for k in changed if k[0]=='adjusted'}
            cohort=self.scope['p4_symbols']; pairs=[(a,b) for a,b in combinations(cohort,2) if a in syms or b in syms]
            outputs={}; evaluated=0
            for s in sorted(syms): outputs.update(e.symbol_outputs(s))
            for a,b in pairs: outputs.update(e.pair_outputs(a,b))
            evaluated=len(outputs); prior=self.current('output_versions')
            targets=set(outputs)|{k for k in prior if (k[0]!='P4' and k[1] in syms) or (k[0]=='P4' and (k[1],k[2]) in pairs)}
            versions=0; tombstones=0
            for k in sorted(targets):
                p=outputs.get(k); prev=prior.get(k,(None,None))[0]; key=canon(k)
                refs=[{'key':list(r),'tick':source_ticks[r],'sha256':hashes[r]} for r in e.dependencies(k,p,active)] if p is not None else []
                if _eq(prev,p,1e-8):
                    if p is None: continue
                    before=self.db.execute('SELECT refs FROM output_versions WHERE k=? AND last_tick IS NULL',(key,)).fetchone()
                    if before and before[0]==canon(refs): continue
                self.db.execute('UPDATE output_versions SET last_tick=? WHERE k=? AND last_tick IS NULL',(tick,key))
                self.db.execute('INSERT INTO output_versions VALUES(?,?,NULL,?,?)',(key,tick,canon(p) if p is not None else None,canon(refs)))
                versions+=1; tombstones+=p is None
            if verify:
                full={}
                for s in self.scope['symbols']: full.update(e.symbol_outputs(s))
                for a,b in combinations(cohort,2): full.update(e.pair_outputs(a,b))
                got={k:p for k,(p,t) in self.current('output_versions').items() if p is not None}
                if full.keys()!=got.keys() or any(not _eq(p,got[k],1e-8) for k,p in full.items()): raise AssertionError('Full-scope recomputation mismatch; rolled back')
            summary={'tick':tick,'observed_at':fetched_at,'status':'observed_shadow_complete' if any(rows for k,rows in inputs.items() if k[0]!='eps') else 'no_session_data_observed','input_rows':input_rows,'rows_by_source':{kind:sum(len(rows) for k,rows in inputs.items() if k[0]==kind) for kind in ('trade','raw','adjusted','eps')},'changed_source_snapshots':len(changed),'affected_symbols':sorted(syms),'affected_p4_pairs':len(pairs),'evaluated_present_outputs':evaluated,'output_versions_written':versions,'tombstones':tombstones,'full_recompute_checked':verify,'source_read_seconds':read_seconds,'elapsed_before_commit_seconds':time.perf_counter()-started,'availability_basis':'modeled EPS calendar; current adjusted price vintage; observation time only'}
            live={k:p for k,(p,t) in self.current('output_versions').items() if p is not None}
            summary['current_output_counts']=dict(Counter(k[0] for k in live))
            summary['current_candidate_counts']=dict(Counter(k[0] for k,p in live.items() if p.get('candidate')==1))
            observed_days=sorted({k[2] for k in inputs if k[0]=='trade'})
            summary['observed_day_coverage']=[{'date':d,**{kind:sum(bool(rows) for k,rows in inputs.items() if k[0]==kind and k[2]==d) for kind in ('trade','raw','adjusted')}} for d in observed_days]
            if metadata: summary.update(metadata)
            self.db.execute('INSERT INTO runs VALUES(?,?,?)',(tick,fetched_at,canon(summary))); self.db.commit(); summary['elapsed_including_commit_seconds']=time.perf_counter()-started; return summary
        except BaseException: self.db.rollback(); raise
