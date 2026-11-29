#!/usr/bin/env python3
"""Compare replay to hashes and values calculated from original server artifacts."""
import argparse, json, math
from pathlib import Path
from collections import Counter
from compare_outputs import APP, read
ROOT=Path(__file__).resolve().parent

def candidate_groups(root):
    groups={}
    for p in sorted(root.rglob('candidates.json')):
        date=p.parent.parent.name
        rows=json.loads(p.read_text())
        key=lambda x:(x['source'],x['target'],x['lag'])
        ids=tuple(sorted(key(x) for x in rows))
        group=(date,ids)
        if group in groups: raise ValueError('Ambiguous candidate snapshot: '+date)
        if len(ids)!=len(set(ids)): raise ValueError('Duplicate candidate identity')
        groups[group]={key(x):x for x in rows}
    return groups

def compare_candidates(ref,rep):
    a,b=candidate_groups(ref),candidate_groups(rep)
    if not a or set(a)!=set(b): raise ValueError('Candidate snapshot or identity mismatch')
    count=0; changed=0; max_abs=0.0
    for g,rows in a.items():
        for k,u in rows.items():
            v=b[g][k]; count+=1
            if {k:x for k,x in u.items() if k!='correlation'}!={k:x for k,x in v.items() if k!='correlation'}: raise ValueError('Candidate non-score field mismatch')
            x,y=u['correlation'],v['correlation']
            if not math.isfinite(x) or not math.isfinite(y): raise ValueError('Non-finite score')
            err=abs(x-y); max_abs=max(max_abs,err); changed+=err!=0
            if err>1e-12: raise ValueError('Candidate score differs by more than 1e-12')
    return {'snapshots':len(a),'candidate_rows':count,'nonidentical_scores':changed,'maximum_absolute_difference':max_abs,'absolute_tolerance':1e-12,'order_checked':False}

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--replayed',type=Path,required=True);o=p.parse_args()
    import hashlib
    sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
    refs=json.loads((ROOT/'verification/reference_file_hashes.json').read_text())
    actual_refs={p.relative_to(ROOT).as_posix():sha(p) for p in (ROOT/'reference_outputs').rglob('*') if p.is_file()}
    if refs!=actual_refs: raise SystemExit('Reference file integrity mismatch')
    completion=json.loads((ROOT/'verification/COMPLETE.json').read_text())
    if sha(ROOT/'inputs/manifest.json')!=completion['inputs_manifest_sha256'] or sha(ROOT/'verification/result_hashes.json')!=completion['result_hashes_sha256']: raise SystemExit('Original capture receipt integrity mismatch')
    baseline=json.loads((ROOT/'verification/server_reference_digests.json').read_text())
    actual=read(o.replayed)
    if APP=='finrel_shadow': actual.pop('candidates.json',None)
    expected={k:Counter(v) for k,v in baseline.items()}
    if not expected or expected!=actual:
        for k in sorted(expected.keys()|actual.keys()): print('MATCH' if expected.get(k)==actual.get(k) else 'DIFFER',k)
        raise SystemExit(1)
    for k in sorted(expected): print('MATCH',k,sum(expected[k].values()),'artifacts')
    if APP=='finrel_shadow': print('NUMERICAL MATCH',json.dumps(compare_candidates(ROOT/'reference_outputs',o.replayed),sort_keys=True))
    receipt=json.loads((o.replayed/'OFFLINE_REPLAY.json').read_text())
    import hashlib
    if receipt['status']!='all_source_calls_replayed' or receipt['input_manifest_sha256']!=hashlib.sha256((ROOT/'inputs/manifest.json').read_bytes()).hexdigest(): raise SystemExit('Replay receipt mismatch')
    print('PASS: selected captured server results reproduced; production timing and historical paper parity are not tested.')
