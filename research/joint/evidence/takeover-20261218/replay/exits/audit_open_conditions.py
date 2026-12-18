"""Independent audit of the two conditional-exit decisions using raw 09:31/09:35 bars, not earlier claims about their triggers."""
import json, hashlib, argparse, math, sys
from pathlib import Path
from collections import Counter
import duckdb,pandas as pd,numpy as np
base=Path(__file__).resolve().parent; repo=base.parent/'repo';sys.path.insert(0,str(repo))
from research.joint.run_portfolio import resolve_raw_paths
ap=argparse.ArgumentParser();ap.add_argument('directory',type=Path);ap.add_argument('--cache',type=Path,default=repo/'market_data');ap.add_argument('--panel',type=Path);ap.add_argument('--universe',default='original',choices=['original','broad']);args=ap.parse_args();src=args.directory
frozen=[json.loads(s) for s in (src/'frozen_entries.jsonl').open()];days=sorted({e['exit_day'] for e in frozen});panel=args.panel or args.cache/'joint'/f'panel_{args.universe}.parquet'
if not days:
 out=dict(scope='Prespecified opening-condition recomputation not estimable: no frozen baseline entries.',universe=args.universe,status='no_frozen_entries',counts={},total_errors=None)
 (src/'audit_conditional_raw.json').write_text(json.dumps(out,indent=2));print(json.dumps(out));raise SystemExit(0)
raw=[p for p in resolve_raw_paths(args.universe,args.cache) if p.parent.name!='retry' and 'etf_510210' not in p.name]
db=duckdb.connect(config={'threads':1,'memory_limit':'500MB'}); dates=pd.DataFrame({'d':pd.to_datetime(days)});db.register('demand_days',dates)
roster=db.execute("""select p.day::date as d,p.symbol,p.sector,p.prev_close,p.prior_is_st from read_parquet(?) p inner join demand_days w on p.day=w.d where p.prev_close>0""",[str(panel)]).df()
tape=db.execute("""select b.timestamp::date as d, b.symbol as code, strftime(timestamp,'%H:%M') as label, round(b.open,2) as op,b.close as close_raw,round(b.close,2) as close_cent
 from read_parquet(?,union_by_name=true) b inner join demand_days w on b.timestamp::date=w.d where b.timestamp>=?::date and b.timestamp<?::date+interval '1 day'
 and b.timestamp::time in (time '09:31',time '09:35') and b.close>0 and b.turnover>0 and b.volume>0""",[[str(p) for p in raw],min(days),max(days)]).df()
db.close()
# Independent pandas pairing by effective date/symbol; ambiguous labels excluded (matches frozen handling).
tape=tape[~tape.duplicated(['d','code','label'],keep=False)].copy()
tape['d']=tape.d.dt.strftime('%Y-%m-%d');roster['d']=roster.d.dt.strftime('%Y-%m-%d');roster['code']=roster.symbol.str[:6]
m=tape.merge(roster,on=['d','code'],validate='many_to_one')
label35=m[m['label']=='09:35'].copy();label35['ret']=label35.close_raw/label35.prev_close-1.
valid=label35[label35.prior_is_st==False].copy();valid['advance']=valid.ret>0
univ=valid.groupby('d').advance.agg(['count','mean']);groups=valid.groupby(['d','sector']).ret.agg(['count','mean'])
market={d:v['mean'] for d,v in univ[univ['count']>=3].iterrows()}
sectors={k:float(x) for k,x in groups.loc[groups['count']>=3,'mean'].items()}
cl={(x.d,x.symbol):x.close_cent for x in label35.itertuples(index=False)};op={(x.d,x.symbol):x.op for x in m[m.label=='09:31'].itertuples(index=False)}
counts=Counter();choices=Counter();hi=0.;seen=set();errors=[]
for line in (src/'exits/exit_fills.jsonl').open():
 if not line.startswith('{"cost":"5bp",'):continue
 r=json.loads(line);e,f=r['entry'],r['exit'];policy=f['strategy']
 if policy not in ('sector_breadth','opening_strength'):continue
 day=e['exit_day']; code=e['symbol']; key=(day,code);k=(e['date'],code,policy);assert k not in seen;seen.add(k)
 counts['frozen_policy_cases']+=1
 if policy=='sector_breadth':
  sec=sectors.get((day,e['sector']));wide=market.get(day);ctx=r['opening_context']
  if sec is None or wide is None:
   if ctx is not None:errors.append([k,'unexpected_context'])
   counts['missing_context']+=1;continue
  if ctx is None:errors.append([k,'withheld_context']);continue
  dv=max(abs(sec-ctx['sector_return']),abs(wide-ctx['breadth']));hi=max(hi,dv)
  if dv>5e-12:errors.append([k,'numeric_context',dv])
  counts['raw_breadth_and_sector_recomputed']+=1;expect=sec>0 and wide>=.55
 else:
  if key not in op or key not in cl or not r.get('previous_close'):continue
  expect=cl[key]>=r['previous_close']*1.005 and cl[key]>op[key]
 if f['trigger'] not in ('opening_hold','opening_exit'):
  counts['pretrade_or_unresolved_no_trigger']+=1;continue
 target='opening_hold' if expect else 'opening_exit';label='10:01' if expect else '09:36'
 if target!=f['trigger'] or label!=f['first_label'] or f['observed_at']!='09:35': errors.append([k,target,f['trigger'],label,f['first_label']])
 counts[policy+'_raw_trigger_checked']+=1;choices[(policy,target)]+=1
assert len(seen)==len(frozen)*2
out=dict(scope='All frozen entries, 5bp conditional strategies. Recompute sector mean and breadth from raw 09:35 close, membership/prior close/previous ST supplied by original audited panel. Per-instrument strength uses 09:31 raw open and 09:35 close. This does not establish independence of vendor data or order-book fillability.',universe=args.universe,counts=dict(counts),choices={k+':'+v:c for (k,v),c in choices.items()},maximum_sector_breadth_float_error=hi,errors=errors[:30],total_errors=len(errors))
(src/'audit_conditional_raw.json').write_text(json.dumps(out,indent=2,allow_nan=False));print(json.dumps(out));assert not errors
