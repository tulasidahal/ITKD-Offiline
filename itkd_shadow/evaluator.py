"""Adapter for the unchanged research P1–P4 evaluator. No database connections."""
from collections import defaultdict
from itertools import combinations
from .research_engine import UnifiedITKD, modeled_eps_date

class Evaluator(UnifiedITKD):
    def __init__(self, snapshots):
        self.prices=defaultdict(list); self.eps=defaultdict(list)
        self.days=defaultdict(dict); self.edges=defaultdict(dict)
        for (kind,s,d),rows in snapshots.items():
            if kind=='adjusted': self.prices[s].extend(rows)
            elif kind=='eps': self.eps[s].extend(rows)
            elif kind=='trade' and rows:
                self.days[s][d]=(len(rows),sum(r['qty'] for r in rows))
                for side in ('buy','sell'):
                    out=defaultdict(int)
                    for r in rows: out[r[side]]+=r['qty']
                    self.edges[s,d,side]=dict(out)
    def _source_rows(self,source,s,proposed=None):
        return self.prices[s] if source=='price' else self.eps[s]
    def _days(self,s,stocks=None): return self.days[s]
    def broker_edges(self,s,d,side,deltas=None): return self.edges[s,d,side]
    def symbol_outputs(self,s):
        prices=self.price_series(s); out={}
        for d in sorted(self.days[s]):
            for k in [('P1',s,d),('P2',s,d,'buy'),('P2',s,d,'sell')]:
                p=self._compute(k,series={s:prices})
                if p is not None: out[k]=p
            for side in ('buy','sell'):
                for b,q in self.broker_edges(s,d,side).items():
                    out['EDGE',s,d,side,b]={'qty':q}
        for d in prices:
            k=('P3',s,d); p=self._compute(k,series={s:prices})
            if p is not None: out[k]=p
        return out
    def pair_outputs(self,a,b):
        if not all(self.days[s] and self.eps[s] and self.prices[s] for s in (a,b)): return {}
        def ret(s): return {d:r['return'] for d,r in self.price_series(s).items() if r['return'] is not None}
        return {('P4',a,b,d):p for d,p in self._p4_pair(a,b,ret(a),ret(b)).items()}

    def dependencies(self,k,p,snapshots):
        # Snapshot references include all price history for P1/P3/P4 (conservative).
        f=k[0]; s=k[1]
        if f=='EDGE': return [('trade',s,k[2])]
        if f=='P2': return [('trade',s,k[2]),('trade',s,p['prev_date'])]
        syms={s,k[2]} if f=='P4' else {s}
        end=k[3] if f=='P4' else k[2]
        refs=[x for x in snapshots if x[0]=='adjusted' and x[1] in syms and x[2]<=end]
        if f=='P1': refs.append(('trade',s,k[2]))
        if f=='P4':
            # Cohort membership is supported by any observed trade and EPS snapshot.
            for symbol in syms:
                trade_keys=sorted(x for x in snapshots if x[0]=='trade' and x[1]==symbol and snapshots[x])
                if trade_keys: refs.append(trade_keys[0])
                refs.append(('eps',symbol,''))
        if f=='P3': refs.append(('eps',s,''))
        return sorted(set(refs))
