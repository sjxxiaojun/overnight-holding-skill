"""Run prespecified main fixed-entry contrasts on broad-shard daily results, with exact domain of inference."""
from pathlib import Path
import hashlib,sys,os,json,csv
import pandas as pd
h=Path(__file__).resolve().parent
repo=h.parent/'repo'
sys.path.insert(0,str(repo))
from research.joint.audit import paired_inference, EXIT_VARIANTS
years=('2023','2024')
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
inputs={};cost_tables=[]
for y in years:
 p=h/'broad'/y
 cert=json.loads((p/'complete.json').read_text())
 assert cert['branch']=='b16e6aea3ca194b83376ef36157c5e8dc33d438f' and cert['universe_stocks']==1000 and cert['year']==y
 daily=p/'exits/daily.csv'; assert cert['signatures']['exits/daily.csv']==sha(daily)
 df=pd.read_csv(daily)
 assert set(df.universe)=={'broad'} and set(df.day.str[:4])=={y}
 assert len(df)==30*cert['calendar_sessions'] and len(df.drop_duplicates(['day','strategy','cost']))==len(df)
 cost_tables.append(df);inputs[y]={'frozen_trades':cert['frozen_trade_cohort'],'daily_sha256':sha(daily),'upstream_portfolio_sha256':cert['upstream_signature'],'calendar_sessions':cert['calendar_sessions']}
df=pd.concat(cost_tables,ignore_index=True)
groups={}
for cost in ('5bp','15bp_exit_only','double'):
 rows=df[df.cost==cost]
 table=rows.pivot(index='day',columns='strategy',values='account_100k_return').sort_index()
 assert len(table)==484
 controls={v:(v,'legacy_0935_label') for v in EXIT_VARIANTS}
 full=paired_inference(table,controls,sessions=list(table.index))
 common=paired_inference(table,controls,sessions=list(table.index),available_sessions=list(table.dropna().index))
 groups[cost]={'fixed_nominal_full_calendar':full,'all_route_complete_case_secondary':common,'blockage_counts':{s:sub.cohort_status.value_counts().to_dict() for s,sub in rows.groupby('strategy')}}
out={'scope':'Frozen 2019 high-liquidity broad 1000, external historically specified sensitivity, not a point-in-time all-market test or untouched future. 5bp 2023/24 designated, 15bp_exit_only/double sensitivity; do not pick rules or costs by return.','input':inputs,'costs':groups}
t=h/'broad_validation.part';t.write_text(json.dumps(out, indent=2,allow_nan=False));t.replace(h/'broad_validation.json')
for cost,z in groups.items():
 q=z['fixed_nominal_full_calendar'];v=z['all_route_complete_case_secondary'];print(cost, q['included_sessions'],[r['status'] for r in q['comparisons'].values()],v['included_sessions'], [(k,round(r['familywise_p'],4)) for k,r in v['comparisons'].items() if r.get('familywise_p') is not None])
