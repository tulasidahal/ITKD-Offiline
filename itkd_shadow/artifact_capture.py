"""Exact input-boundary capture and file-only replay. No pickle or database writes.
Capture bundles are PRIVATE pending a source-data redistribution review.
"""
import base64, gzip, hashlib, importlib, inspect, json, math, os, shutil, sqlite3, sys
from contextlib import ExitStack, nullcontext, closing, closing
from datetime import date, datetime, time, timezone, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from collections.abc import Iterator

PROFILES = {'itkd_shadow_market': ('itkd_shadow', 'ITKD_SHADOW', 'Sources', ['preflight', 'fetch'])}
APP = 'itkd_shadow'
FORMAT = 1

# Explicit type tags retain tuple keys, Decimal precision, temporal values and
# non-finite source values. Never execute code or deserialize a pickle.
def encode(x):
    if x is None or type(x) in (bool,int,str): return x
    if type(x) is float: return x if math.isfinite(x) else {'$':'float','v':repr(x)}
    if isinstance(x, Decimal): return {'$':'decimal','v':str(x)}
    if isinstance(x, datetime): return {'$':'datetime','v':x.isoformat()}
    if isinstance(x, date): return {'$':'date','v':x.isoformat()}
    if isinstance(x, time): return {'$':'time','v':x.isoformat()}
    if isinstance(x, Path): return {'$':'path','v':str(x)}
    if isinstance(x, bytes): return {'$':'bytes','v':base64.b64encode(x).decode('ascii')}
    if isinstance(x, dict): return {'$':'map','v':[[encode(k),encode(v)] for k,v in x.items()]}
    if isinstance(x, tuple): return {'$':'tuple','v':[encode(v) for v in x]}
    if isinstance(x, (set,frozenset)): return {'$':'set','v':sorted((encode(v) for v in x),key=lambda v:json.dumps(v,sort_keys=True))}
    if isinstance(x, list): return [encode(v) for v in x]
    # NumPy scalar values may occur at a numerical source boundary.
    if type(x).__module__.startswith('numpy') and hasattr(x,'item') and getattr(x,'ndim',None)==0: return encode(x.item())
    raise TypeError('Unsupported captured type: '+type(x).__name__)

def decode(x):
    if isinstance(x,list): return [decode(v) for v in x]
    if not isinstance(x,dict): return x
    k,v=x['$'],x['v']
    if k=='map': return {decode(a):decode(b) for a,b in v}
    if k=='tuple': return tuple(decode(a) for a in v)
    if k=='set': return set(decode(a) for a in v)
    if k=='date': return date.fromisoformat(v)
    if k=='datetime': return datetime.fromisoformat(v)
    if k=='time': return time.fromisoformat(v)
    if k=='decimal': return Decimal(v)
    if k=='float': return float(v)
    if k=='bytes': return base64.b64decode(v)
    if k=='path': return Path(v)
    raise ValueError('Unknown type tag')

def dump(x): return json.dumps(encode(x),ensure_ascii=False,allow_nan=False,separators=(',',':'))
def load(s): return decode(json.loads(s))
def sha(p):
    h=hashlib.sha256()
    with p.open('rb') as f:
        for chunk in iter(lambda:f.read(1024*1024),b''): h.update(chunk)
    return h.hexdigest()
def hashes(root):
    return {p.relative_to(root).as_posix():sha(p) for p in sorted(root.rglob('*')) if p.is_file() and not p.is_symlink()}
def code_hashes():
    root=Path(__file__).parent
    return {p.relative_to(root).as_posix():sha(p) for p in sorted(root.rglob('*')) if p.is_file() and p.suffix in ('.py','.json','.csv') and '__pycache__' not in p.parts and p.name!='artifact_capture.py' and not p.stem.endswith('_export_inputs')}
def write_json(p,x): p.write_text(json.dumps(x,indent=2,allow_nan=False,ensure_ascii=False)+'\n',encoding='utf-8')
def private_meta(v):
    # Preflight may include CURRENT_USER(). No raw connection settings exported.
    if isinstance(v,dict): return {k:('[REDACTED]' if str(k).lower() in {'mysql_account','password','host','user','username','account','dsn','token','secret','api_key'} else private_meta(x)) for k,x in v.items()}
    if isinstance(v,list): return [private_meta(x) for x in v]
    if isinstance(v,tuple): return tuple(private_meta(x) for x in v)
    return v

class Recorder:
    def __init__(self,root): self.root=root; root.mkdir(); self.events=[]
    def invoke(self,name,fn,args,kwargs,instance=None):
        i=len(self.events); path=self.root/f'{i:06d}.jsonl.gz'
        event={'name':name,'file':path.name,'complete':False}; self.events.append(event)
        # Arguments include exact query scope; never include a connection/config object.
        header={'args':args,'kwargs':kwargs,'symbols':tuple(instance.symbols) if name=='fetch' else None}
        result=fn()
        if isinstance(result,Iterator):
            event['stream']=True
            def stream():
                with gzip.open(path,'xt',encoding='utf-8',compresslevel=3) as f:
                    f.write(dump(header)+'\n')
                    count=0
                    for item in result:
                        f.write(dump(item)+'\n');count+=1;yield item
                event['items']=count;event['complete']=True
            return stream()
        event['stream']=False
        if isinstance(result,(dict,list,tuple,set)): event['top_level_items']=len(result)
        extra={}
        if APP=='pit_shadow' and instance is not None: extra['stats']=instance.stats
        if name in ('preflight','check','server_info'): saved=private_meta(result)
        else: saved=result
        with gzip.open(path,'xt',encoding='utf-8',compresslevel=3) as f:
            f.write(dump(header)+'\n');f.write(dump(saved)+'\n');f.write(dump(extra)+'\n')
        event['complete']=True
        return result

class Player:
    def __init__(self,root,events): self.root=root;self.events=events;self.i=0
    def invoke(self,name,args,kwargs,instance=None):
        if self.i>=len(self.events): raise ValueError('Replay requested uncaptured call '+name)
        event=self.events[self.i];self.i+=1
        if event['name']!=name or not event['complete']: raise ValueError('Capture call sequence mismatch: '+name)
        p=self.root/event['file']
        expected={'args':args,'kwargs':kwargs,'symbols':tuple(instance.symbols) if name=='fetch' else None}
        def check(f):
            if dump(load(f.readline()))!=dump(expected): raise ValueError('Captured call arguments differ: '+name)
        if event['stream']:
            def stream():
                with gzip.open(p,'rt',encoding='utf-8') as f:
                    check(f)
                    for line in f: yield load(line)
            return stream()
        with gzip.open(p,'rt',encoding='utf-8') as f:
            check(f); result=load(f.readline()); extra=load(f.readline())
            if f.readline(): raise ValueError('Unexpected trailing capture data')
        if instance is not None and 'stats' in extra: instance.stats=extra['stats']
        return result

# Preserve only experiment configuration; never export credentials, driver
# options or full Django settings. Identifiers can still be sensitive.
CONFIG_KEYS={
 'traderecon': 'mysql_alias raw_model adjusted_model fundamental_model raw_date_mode adjusted_date_mode ch_table trade_id_column amount_column max_trades max_reference_rows min_quantity same_broker_threshold concentration_min_trades concentration_percent mysql_timeout_ms',
 'pit_shadow': 'mysql_alias raw_model adjusted_model fundamental_model raw_date_mode adjusted_date_mode fundamental_timestamp_timezone floorsheet_table trade_date_column symbol_column trade_id_column buyer_column seller_column quantity_column rate_column amount_column max_trades_per_day max_daily_symbols max_fundamental_rows max_fundamental_chunk_rows symbol_chunk mysql_timeout_ms max_ch_rows_to_read max_ch_result_rows max_ch_seconds max_ch_memory max_ch_threads lookback_days fundamental_policy',
 'finrel_shadow': 'mysql_alias raw_model adjusted_model fundamental_model raw_date_mode adjusted_date_mode max_calendar_days max_symbols max_price_rows max_fundamental_rows window max_lag min_obs threshold lookback_days sector_map fundamental_fields fundamental_release_dates floorsheet_table floorsheet_date_field floorsheet_symbol_field floorsheet_quantity_field floorsheet_rate_field floorsheet_amount_field mysql_max_execution_ms',
 'itkd_shadow': 'mysql_alias clickhouse_table raw_model adjusted_model eps_model raw_date_mode adjusted_date_mode symbols p4_symbols max_rows_per_day max_mysql_rows max_universe_symbols market_shard_count market_max_symbols_per_shard',
 'corpact_shadow': 'mysql_alias allowed_mysql_aliases raw_model adjusted_model raw_date_mode adjusted_date_mode symbols max_mysql_rows max_total_rows max_universe_symbols symbol_batch_size max_execution_time_ms',
 'broker_mining_shadow': 'database table trade_date_column sn_column symbol_column buyer_column seller_column quantity_column rate_column',
}
GENERIC={'verbosity','settings','pythonpath','traceback','no_color','force_color','skip_checks','stdout','stderr','capture_dir','fresh_state'}

def copy_file(src,dst):
    if src.is_symlink() or not src.is_file(): raise ValueError('Missing or symlinked required input: '+src.name)
    dst.parent.mkdir(parents=True,exist_ok=True); shutil.copyfile(src,dst)

def prior_state(name,cfg,o,inputs,fresh):
    prior=inputs/'prior';prior.mkdir()
    if APP=='corpact_shadow' and o.get('previous'):
        p=Path(o['previous']).resolve();copy_file(p,prior/'snapshot.json.gz')
        cache=p.parent/'indicator_cache.npz'
        if name=='corpact_shadow' and cache.exists():
            copy_file(cache,prior/cache.name)
            sidecar=Path(str(cache)+'.sha256')
            if sidecar.exists(): copy_file(sidecar,prior/sidecar.name)
        o['previous']=Path('prior/snapshot.json.gz')
    if APP=='finrel_shadow':
        if cfg.get('calendar_file'): copy_file(Path(cfg['calendar_file']),prior/'calendar.csv')
        if not fresh:
            from .store import select
            cfg={**cfg};cfg.setdefault('output_dir','finrel_shadow_outputs')
            first=date.fromisoformat(o.get('from_date') or o['date']);end=date.fromisoformat(o['date'])
            start=first-timedelta(days=o['lookback_days'] if o.get('lookback_days') is not None else cfg.get('lookback_days',400))
            if (end-start).days>cfg.get('max_calendar_days',730) or start>end: raise ValueError('Invalid FinRel date range')
            for n in range((end-start).days+1):
                d=start+timedelta(days=n); p=select(cfg,d)
                if p:
                    for file in ('manifest.json','candidates.json','context.json','state.npz'):
                        if (p/file).exists(): copy_file(p/file,prior/'state'/str(d)/p.name/file)
    if APP=='itkd_shadow' and not fresh:
        root=Path(o.get('state_root') or str(cfg.get('state_dir','itkd_shadow_outputs'))+'_sector_equities').resolve()
        if (root/'market_manifest.json').exists(): copy_file(root/'market_manifest.json',prior/'state'/'market_manifest.json')
        for p in sorted(root.glob('shard_*/journal.sqlite')):
            if p.is_symlink(): raise ValueError('Symlinked journal refused')
            dst=prior/'state'/p.parent.name/p.name;dst.parent.mkdir(parents=True,exist_ok=True)
            # SQLite backup reads a consistent committed snapshot including WAL.
            with closing(sqlite3.connect(p.as_uri()+'?mode=ro',uri=True)) as src, closing(sqlite3.connect(dst)) as out: src.backup(out)

def prepare_paths(name,cfg,o,inputs,outputs):
    cfg=dict(cfg);o=dict(o);outputs.mkdir(mode=0o700)
    prior=inputs/'prior'
    if (prior/'state').exists(): shutil.copytree(prior/'state',outputs,dirs_exist_ok=True)
    if APP=='traderecon': cfg['output_dir']=str(outputs.resolve())
    elif APP=='pit_shadow': o['output_dir']=str(outputs.resolve());cfg['output_dir']=str(outputs.resolve())
    elif APP=='finrel_shadow':
        cfg['output_dir']=str(outputs.resolve());cfg['calendar_file']=str(prior/'calendar.csv') if (prior/'calendar.csv').is_file() else None
    elif APP=='itkd_shadow': o['state_root']=str(outputs.resolve())
    else: o['output']=outputs.resolve() if APP=='corpact_shadow' else str(outputs.resolve())
    if o.get('previous'): o['previous']=prior/'snapshot.json.gz'
    return cfg,o

def target(name): return importlib.import_module(APP+'.management.commands.'+name)
def class_module(m,name):
    if APP=='itkd_shadow': return importlib.import_module(APP+'.sources')
    return m

def attach_record(stack,m,name,rec):
    _,_,cls,methods=PROFILES[name]
    def wrap_function(method,original):
        def f(cfg,*a,**kw): return rec.invoke(method,lambda:original(cfg,*a,**kw),a,kw)
        return f
    def wrap_method(method,original):
        def f(obj,*a,**kw): return rec.invoke(method,lambda:original(obj,*a,**kw),a,kw,obj)
        return f
    if cls is None:
        for method in methods: stack.enter_context(patch.object(m,method,wrap_function(method,getattr(m,method))))
    else:
        real=getattr(class_module(m,name),cls)
        for method in methods: stack.enter_context(patch.object(real,method,wrap_method(method,getattr(real,method))))
    if APP=='corpact_shadow':
        original=m.discover
        stack.enter_context(patch.object(m,'discover',lambda *a,**kw:rec.invoke('discover',lambda:original(*a,**kw),a,kw)))
    if APP=='itkd_shadow':
        original=m._sector_symbol_universe
        stack.enter_context(patch.object(m,'_sector_symbol_universe',lambda:rec.invoke('universe',original,(),{})))

def attach_player(stack,m,name,player):
    _,_,cls,methods=PROFILES[name]
    def func(method):
        return lambda cfg,*a,**kw:player.invoke(method,a,kw)
    def method_fn(method):
        return lambda self,*a,**kw:player.invoke(method,a,kw,self)
    if cls is None:
        for method in methods: stack.enter_context(patch.object(m,method,func(method)))
    else:
        class OfflineSource:
            def __init__(self,*a):
                self.stats=[];self.sql_log={};self.symbols=()
                if APP=='itkd_shadow': self.cfg=a[0]
                if APP=='corpact_shadow':
                    cfg,self.alias,self.total=a;self.cap=int(cfg.get('max_mysql_rows',100000));self.batch=int(cfg.get('symbol_batch_size',16));self.timeout=int(cfg.get('max_execution_time_ms',60000))
            def close(self): pass
            def __enter__(self): return self
            def __exit__(self,*a): pass
            def readonly(self): return nullcontext()
        for method in methods: setattr(OfflineSource,method,method_fn(method))
        stack.enter_context(patch.object(class_module(m,name),cls,OfflineSource))
    if APP=='corpact_shadow': stack.enter_context(patch.object(m,'discover',lambda *a,**kw:player.invoke('discover',a,kw)))
    if APP=='itkd_shadow': stack.enter_context(patch.object(m,'_sector_symbol_universe',lambda:player.invoke('universe',(),{})))

def capture(command,name,options):
    from django.conf import settings
    from django.test import override_settings
    from django.core.management.base import CommandError
    if not options.get('confirm_select_only'): raise CommandError('Use a DBA-verified SELECT-only account and --confirm-select-only')
    if options.get('check') or options.get('plan'): raise CommandError('Input export requires an actual experiment, not --check or --plan')
    _,key,_,_=PROFILES[name]
    root=Path(options['capture_dir']).expanduser().resolve()
    old_umask=os.umask(0o077)
    try:
        root.mkdir(mode=0o700,parents=True,exist_ok=False)
        inputs=root/'inputs';inputs.mkdir(); outputs=root/'run_outputs'; cfg=dict(getattr(settings,key,{}))
        o={k:v for k,v in options.items() if k not in GENERIC}
        # --output/--output-dir is redirected; --state-root refers to the prior state only.
        for k in ('output','output_dir'): 
            if k in o: o[k]=None
        fresh=bool(options.get('fresh_state'))
        prior_state(name,cfg,o,inputs,fresh)
        if 'state_root' in o: o['state_root']=None
        clean={k:cfg[k] for k in CONFIG_KEYS[APP].split() if k in cfg}
        if APP=='finrel_shadow' and (inputs/'prior'/'calendar.csv').exists(): clean['calendar_file']='prior/calendar.csv'
        # Explicit config whitelist; original live config retained ONLY in memory.
        live_cfg,run_opts=prepare_paths(name,cfg,o,inputs,outputs)
        rec=Recorder(inputs/'calls');m=target(name)
        with override_settings(**{key:live_cfg}),ExitStack() as stack:
            attach_record(stack,m,name,rec)
            original=m.Command(stdout=command.stdout,stderr=command.stderr)
            original.handle(**run_opts)
        if any(not e['complete'] for e in rec.events): raise ValueError('Source iterator was not fully consumed; incomplete capture')
        import django
        from importlib.metadata import version,PackageNotFoundError
        versions={}
        for p in ('Django','numpy','scipy','pandas','clickhouse-driver'):
            try: versions[p]=version(p)
            except PackageNotFoundError: pass
        manifest={'format':FORMAT,'status':'complete','app':APP,'command':name,'captured_at_utc':datetime.now(timezone.utc).isoformat(),'python':sys.version.split()[0],'packages':versions,'classification':'PRIVATE_PENDING_REDISTRIBUTION_REVIEW','configuration':encode(clean),'options':encode(o),'fresh_state':fresh,'events':rec.events,'input_files':hashes(inputs),'source_code_sha256':code_hashes(),'timing_note':'Capture overhead present; do not use as original production latency or SQL benchmark.'}
        write_json(inputs/'manifest.json',manifest)
        write_json(root/'result_hashes.json',hashes(outputs))
        write_json(root/'COMPLETE.json',{'inputs_manifest_sha256':sha(inputs/'manifest.json'),'result_hashes_sha256':sha(root/'result_hashes.json')})
        command.stdout.write('Private capture complete: '+str(root))
    except BaseException:
        # No COMPLETE marker on failures. Preserve partial data locally for diagnosis.
        raise
    finally: os.umask(old_umask)

def verify_inputs(inputs):
    manifest=json.loads((inputs/'manifest.json').read_text(encoding='utf-8'))
    if manifest['format']!=FORMAT or manifest['status']!='complete' or manifest['app']!=APP or manifest['command'] not in PROFILES: raise ValueError('Wrong or incomplete capture')
    actual=hashes(inputs);actual.pop('manifest.json')
    if actual!=manifest['input_files']: raise ValueError('Input file set or SHA-256 mismatch')
    if any(p.is_symlink() for p in inputs.rglob('*')): raise ValueError('Symlink in input bundle')
    for i,event in enumerate(manifest['events']):
        if not event['complete'] or event['file']!=f'{i:06d}.jsonl.gz': raise ValueError('Invalid event index')
    # Compare all retained computation files; source adapter files may be absent
    # from a public template because replay does not use them.
    current=code_hashes();expected=manifest['source_code_sha256']
    skip={'sources.py','e2e_source.py'}
    if {k:v for k,v in current.items() if k not in skip}!={k:v for k,v in expected.items() if k not in skip}: raise ValueError('Computation code differs from captured version')
    return manifest

def replay(inputs,outputs):
    from django.conf import settings
    from django.test import override_settings
    inputs=Path(inputs).resolve();outputs=Path(outputs).resolve()
    if outputs==inputs or inputs in outputs.parents or outputs in inputs.parents: raise ValueError('Replay output must be separate from the input bundle')
    manifest=verify_inputs(inputs);name=manifest['command'];_,key,_,_=PROFILES[name]
    cfg,o=prepare_paths(name,decode(manifest['configuration']),decode(manifest['options']),inputs,outputs)
    m=target(name);player=Player(inputs/'calls',manifest['events'])
    with override_settings(**{key:cfg}),ExitStack() as stack:
        attach_player(stack,m,name,player)
        m.Command().handle(**o)
    if player.i!=len(player.events): raise ValueError('Replay did not consume every recorded source call')
    write_json(outputs/'OFFLINE_REPLAY.json',{'status':'all_source_calls_replayed','input_manifest_sha256':sha(inputs/'manifest.json'),'source_calls':player.i,'timing_note':'File replay only; recorded source timings are observations from the capture, not offline SQL execution. New kernel timings are machine-specific.'})
