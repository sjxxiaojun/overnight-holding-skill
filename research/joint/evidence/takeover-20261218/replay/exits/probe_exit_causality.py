"""Preregistered stress test: same real frozen positions, with/without minutes AFTER execution. Not a return estimate."""
import argparse, hashlib, json, sys
from collections import Counter,defaultdict
from dataclasses import asdict, replace
from pathlib import Path
import duckdb,pandas as pd
h=Path(__file__).resolve().parent;repo=h.parent/'repo';sys.path.insert(0,str(repo))
from research.joint.exits import ExitCosts,ExitSession,FrozenEntry,MinuteBar,OpeningContext,simulate_exit
from research.joint.audit_orders import _source_paths
p=argparse.ArgumentParser();p.add_argument('directory',type=Path);p.add_argument('--cache',type=Path,default=repo/'market_data');p.add_argument('--universe',default='original',choices=('original','broad'));p.add_argument('--count',type=int,default=24);args=p.parse_args();base=args.directory
entries={}
for ln in (base/'frozen_entries.jsonl').open():
 r=json.loads(ln);k=(r['date'],r['symbol']);assert k not in entries;entries[k]=r
def digest(s):return hashlib.sha256(s.encode()).hexdigest()
sample=sorted(entries,key=lambda k:digest('v42-causal-exit-20261218|'+k[0]+'|'+k[1]))[:args.count]
if not sample:
 out=dict(design='Pre-registered diagnostic not estimable: no frozen baseline entries; do not infer that execution checks passed.',universe=args.universe,sample_size=0,counts={},unresolved={},status='no_frozen_entries')
 (base/'audit_exit_causality.json').write_text(json.dumps(out,indent=2));print(json.dumps(out));raise SystemExit(0)
chosen=set(sample);wanted=pd.DataFrame([(k[1][:6],entries[k]['exit_day']) for k in sample],columns=['code','day']).drop_duplicates()
paths=_source_paths(args.cache,args.universe,set(wanted.code)); db=duckdb.connect(config={'threads':1,'memory_limit':'250MB'});db.register('wanted',wanted)
bars=defaultdict(dict)
for code,day,lab,op,hi,lo,cl,v,turn in db.execute("""select w.code,w.day,strftime(b.timestamp,'%H:%M'), round(b.open,2),round(b.high,2),round(b.low,2),round(b.close,2),b.volume,b.turnover from wanted w join read_parquet(?,union_by_name=true) b on b.symbol=w.code and w.day::date=b.timestamp::date where b.timestamp::time between time '09:31' and time '14:30' order by 1,2,3""",[paths]).fetchall():
 if lab in bars[(day,code)]:raise ValueError(('duplicate raw bar',day,code,lab))
 bars[(day,code)][lab]=MinuteBar(lab,op,hi,lo,cl,v,turn)
counts=Counter();checked=set();records=[];pending=Counter()
fields=('status','reason','strategy','trigger','observed_at','first_label','fill_label','reference','price','net_pnl','entry_stress_charge','blocked_attempts','failure_label')
def comparable(x):return tuple(x.get(k) for k in fields)
for ln in (base/'exits/exit_fills.jsonl').open():
 # All emitted rows have cost first. Parse only the primary cost; no sample selection by outcome.
 if not ln.startswith('{"cost":"5bp",'):continue
 r=json.loads(ln);raw=r['entry'];key=raw['date'],raw['symbol'];
 if key not in chosen:continue
 recorded=r['exit'];policy=recorded['strategy']; uniq=(*key,policy);assert uniq not in checked;checked.add(uniq)
 assert entries[key]==raw
 ent=FrozenEntry(raw['date'],raw['exit_day'],raw['symbol'],raw['price'],raw['shares'],raw['entry_fee'],raw['reference'])
 sess=ExitSession(ent.exit_day,ent.symbol,bars[(ent.exit_day,ent.symbol[:6])],r['limit_down'],r['previous_close'],r['corporate_action'],r['tradable_exit'])
 ctx=OpeningContext(**r['opening_context']) if r.get('opening_context') else None
 cfg=ExitCosts(**r['exit_costs']);normal=simulate_exit(ent,sess,policy,cfg,ctx)
 assert comparable(asdict(normal))==comparable(recorded),('unmodified raw replay differs',uniq,normal,recorded)
 counts['matched_vendor_replays']+=1
 if normal.status!='closed': pending[normal.reason]+=1;continue
 label=normal.fill_label
 prefix=replace(sess,bars={k:v for k,v in sess.bars.items() if k<=label})
 shortened=simulate_exit(ent,prefix,policy,cfg,ctx)
 assert normal==shortened,('future price bars change an earlier fill',uniq)
 counts['post_fill_cutoff_invariant']+=1
 missing=replace(sess,bars={k:v for k,v in sess.bars.items() if k!=label})
 removed=simulate_exit(ent,missing,policy,cfg,ctx)
 assert removed.status=='unresolved' and removed.price is None and removed.fill_label is None,('silent fill without recorded minute',uniq,removed)
 counts['missing_needed_bar_blocks_fill']+=1
 records.append(dict(day=ent.entry_day,symbol=ent.symbol,exit_day=ent.exit_day,policy=policy,fill_label=label,observation=normal.observed_at))
assert len(checked)==len(sample)*10 and counts['matched_vendor_replays']==len(checked)
out=dict(design='Fixed SHA256 sample of 24 or fewer entry-day-symbol keys, selected without looking at return, status, fill times or policy differences; fixed 5bp scenario. The truncated-tape mutation is a causality diagnostic, not market data in the backtest. Raw metadata/limit status and opening-sector context are retained from separately audited frozen files. Does not test PIT universe availability or same-minute queue.',universe=args.universe,seed_label='v42-causal-exit-20261218',sample_size=len(sample),sample=[list(k) for k in sample],counts=dict(counts),unresolved=dict(pending),rows=records)
(base/'audit_exit_causality.json').write_text(json.dumps(out,indent=2,allow_nan=False));print(json.dumps({k:v for k,v in out.items() if k not in ('rows','sample')}))
