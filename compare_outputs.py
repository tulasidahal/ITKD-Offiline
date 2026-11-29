#!/usr/bin/env python3
"""Compare selected deterministic results from capture and offline replay."""
import argparse, csv, gzip, hashlib, json, sqlite3
from pathlib import Path
from collections import Counter
from contextlib import closing
APP='itkd_shadow'
CSV={
 'traderecon':{'bars.csv':None,'adjusted_bars.csv':None,'broker_candidates.csv':None,'fundamental_coverage.csv':None},
 'pit_shadow':{'features.csv':None,'withheld.csv':None,'retrospective_adjustment_diagnostic.csv':None},
 'broker_mining_shadow':{'features.csv':None,'edges.csv':None},
 'corpact_shadow':{'changes.csv':None,'sparse.csv':['affected','universe','revised','method','repetition','errors'],'samples.csv':['workload','seed','kind','affected','universe','repetition','first_method','compared_output_cells','compared_rsi_state_cells','errors','full_rows_read','selective_rows_read','selective_checksum_input_rows','selective_checksum_result_rows'],'checksum_probes.csv':['table','repetition','checksum_input_rows','checksum_result_rows']},
}
JSON={
 'traderecon':{'summary.json':['status','date','trade_rows','reference_rows','matched_keys','discrepant_keys','evidence_sha256']},
 'pit_shadow':{'summary.json':['status','date','expected_keys','session_dates','floorsheet_trades_today','floorsheet_trades_read','generated_keys','withheld_keys','fundamental_rows_read','fundamental_covered_keys','fundamental_status_counts','withholding_reasons','publication_violations','availability_violations','feature_sha256']},
 'broker_mining_shadow':{'metrics.json':['date','stage','status','source_rows','rejected','graphs','edges','equal']},
 'finrel_shadow':{'candidates.json':None,'context.json':None,'manifest.json':['status','session_date','kernel_signature','source_price_digest','context_digest','window_start','window_end','candidate_count','finite_directed_lag_scores','tested_directed_lag_slots','mode','verification']},
 'corpact_shadow':{'metadata.json':['status','cutoff','scope','eligible_differing_symbols','hash_mode'],'summary.json':['status','mode','cutoff','scope','snapshot_sha256','matched_keys','raw_only_valid_keys','adjusted_only_valid_keys','previous_sha256']},
 'itkd_shadow':{'market_run_summary.json':['status','start','end','market_universe_symbols','universe_sha256','input_rows','rows_by_source','changed_source_snapshots','affected_symbols','affected_p4_pairs','evaluated_present_outputs','output_versions_written','tombstones','current_output_counts','current_candidate_counts','full_recompute_checked','observed_day_coverage']},
}
def canonical(x): return json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False)
def selected(x,keys): return x if keys is None else {k:x[k] for k in keys if k in x}
def digest(x): return hashlib.sha256(canonical(x).encode()).hexdigest()
def read(root):
    result={}
    for name,keys in CSV.get(APP,{}).items():
        items=[]
        for p in root.rglob(name):
            with p.open(newline='',encoding='utf-8') as f:
                r=csv.DictReader(f)
                if keys is not None and not set(keys)&set(r.fieldnames or []): continue
                items.append(digest([selected(x,keys) for x in r]))
        if items: result[name]=Counter(items)
    for name,keys in JSON.get(APP,{}).items():
        items=[]
        for p in root.rglob(name):
            x=json.loads(p.read_text(encoding='utf-8'))
            if not isinstance(x,dict) and keys is not None: continue
            items.append(digest(selected(x,keys)))
        if items: result[name]=Counter(items)
    if APP=='corpact_shadow':
        items=[]
        for p in root.rglob('snapshot.json.gz'):
            with gzip.open(p,'rt',encoding='utf-8') as f: x=json.load(f)
            items.append(digest(selected(x,['kind','cutoff','scope','sha256','panel'])))
        if items:result['snapshot panels']=Counter(items)
        # Verify cache array values, not ZIP headers/timestamps.
        import numpy as np
        items=[]
        for p in root.rglob('indicator_cache.npz'):
            h=hashlib.sha256()
            with np.load(p,allow_pickle=False) as f:
                for k in sorted(f.files):
                    a=f[k];h.update(k.encode());h.update(str(a.dtype).encode());h.update(str(a.shape).encode());h.update(a.tobytes())
            items.append(h.hexdigest())
        if items:result['indicator cache arrays']=Counter(items)
    if APP=='itkd_shadow':
        items=[]
        for p in root.glob('shard_*/journal.sqlite'):
            h=hashlib.sha256()
            with closing(sqlite3.connect(p.resolve().as_uri()+'?mode=ro',uri=True)) as c:
                for table in ('config','source_versions','output_versions'):
                    for row in c.execute('SELECT * FROM '+table+' ORDER BY 1,2'):
                        h.update(canonical(row).encode()+b'\n')
            items.append(p.parent.name+':'+h.hexdigest())
        if items:result['journal source and output versions']=Counter(items)
    return result
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--captured',type=Path,required=True);p.add_argument('--replayed',type=Path,required=True);o=p.parse_args()
    a,b=read(o.captured),read(o.replayed)
    if not a or not b:raise SystemExit('No comparable deterministic artifacts; no parity claim.')
    fail=False
    for k in sorted(a.keys()|b.keys()):
        same=a.get(k)==b.get(k);print(('MATCH' if same else 'DIFFER'),k,'captured',sum(a.get(k,{}).values()),'replayed',sum(b.get(k,{}).values()));fail|=not same
    if fail:raise SystemExit(1)
    print('Selected deterministic artifacts match. Timing, SQL execution and original paper parity are not established by this check.')
