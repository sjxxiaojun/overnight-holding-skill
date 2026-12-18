"""Reconcile complete natural-year broad outputs without inventing data from missing years."""
from broad_watch import H,R,M,J,NEED,link,sha,rd,save
import sys, csv,json,hashlib,shutil,os
from pathlib import Path
sys.path.insert(0,str(R))
import duckdb,pandas as pd
from research.joint.publish_accounts import expected_keys,validate,SESSION_COUNTS
from research.joint.review import RANK,columns
from research.joint.audit import paired_inference
D=H/'reconciled'
def assemble():
 D.mkdir(exist_ok=True); wd=D/'work';wd.mkdir(exist_ok=True);os.chdir(wd); trials=[]; year_meta={}; rank_daily=[];panels=[]
 for y,n in SESSION_COUNTS.items():
  d=H/'scopes'/y; rec=d/'complete.json'
  if not rec.exists():continue
  z=rd(rec);result=d/'results';report=rd(result/'portfolio_results.json');assert z['portfolio_sha256']==sha(result/'portfolio_results.json'); m=z['panel'];assert m['sessions']==n and m['stocks']==1000 and m['rows']==1000*n
  assert report['year_coverage']=={y:n}; yy=report['years'][y]; assert len(yy)==126 and {(x['scenario'],x['cost'],x['capital_mode']) for x in yy}==expected_keys()
  for r in yy:validate(r,n)
  csvpath=D/f'accounts_{y}.csv'
  with csvpath.open('w',newline='') as f:
   w=csv.DictWriter(f,fieldnames=list(yy[0]),lineterminator='\n');w.writeheader()
   for row in yy:w.writerow({k:(json.dumps(v,sort_keys=True,separators=(',',':')) if isinstance(v,dict) else round(v,10) if isinstance(v,float) else v) for k,v in row.items()})
  base=next(r for r in yy if (r['scenario'],r['cost'],r['capital_mode'])==('baseline_v4','5bp','compound'))
  year_meta[y]={'scope':'full natural year' if y!='2026' else 'partial year, through 2026-08-06','panel_sha256':report['panel_sha256'],'calendar_sha256':report['exchange_calendar_sha256'],'file_sha256':z['portfolio_sha256'],'accounts_csv_sha256':sha(csvpath),'completed_trials':len(yy),'scenario_base5bp':base}
  if y in ('2023','2024'):
   e=pd.read_csv(result/'equity_audit.csv');selected=e[(e.cost=='5bp')&(e.capital_mode=='compound')&(e.scenario.isin(columns(RANK)))].copy()
   selected.loc[(selected.status=='LIQUIDATION_ONLY')&(selected.positions!=0),'net_strategy_return']=float('nan')
   q=selected.pivot(index='date',columns='scenario',values='net_strategy_return').sort_index();assert q.index.tolist()==rd(d/'cache/joint/sessions.json');assert len(q)==242
   q.to_csv(D/f'daily_rank_{y}.csv',index_label='day');rank_daily.append(q)
  panels.append(str(d/'cache/joint/panel_broad.parquet'))
 if len(rank_daily)==2:
  ranks=pd.concat(rank_daily).sort_index(); res=paired_inference(ranks,RANK,sessions=list(ranks.index));save(D/'preregistered_rank_family_2023_24.json',res)
 save(D/'year_manifest.json',{'years_complete':list(year_meta),'expected_years':list(SESSION_COUNTS),'combined_execution':False,'notes':'Annual registered replay using separately built annual panels with 90 calendar days warmup. Never multiply years as independent replicates.', 'source_gates':year_meta})
 if len(panels)==7:
  combo=D/'panel_broad.parquet';tmp=combo.with_suffix('.part')
  if not combo.exists():
   c=duckdb.connect(config={'threads':1,'memory_limit':'700MB'});c.sql("select * from read_parquet(?) order by day, symbol",params=[panels]).write_parquet(str(tmp),compression='zstd');tmp.replace(combo)
  sessions=[d for y in SESSION_COUNTS for d in rd(H/'scopes'/y/'cache/joint/sessions.json')];assert len(sessions)==1598 and sessions==sorted(set(sessions));save(D/'sessions.json',sessions)
  # Read-only canonical-input view with shard outputs; source auditors can use --cache.
  cdir=D/'cache';jdir=cdir/'joint';jdir.mkdir(exist_ok=True,parents=True)
  for f in M.iterdir():
   if f.is_file() and (f.suffix=='.parquet' or f.suffix=='.csv'):link(f,cdir/f.name)
  for sub in ('receipts','signal','bars','retry','audit_raw','sources.json','universe.csv'):
   if (J/sub).exists():link(J/sub,jdir/sub)
  link(combo,jdir/'panel_broad.parquet');link(D/'sessions.json',jdir/'sessions.json')
  save(D/'panel_receipt.json',{'sessions':len(sessions),'rows':len(sessions)*1000,'n_stocks':1000,'sha256':sha(combo),'sessions_sha256':sha(D/'sessions.json'),'split_panel_sha256':{y:v['panel_sha256'] for y,v in year_meta.items()}})
 if len(panels)==7:
  from st_quality import audit
  audit()
 from report_years import render
 render()
 from compact_summary import report
 report()
 print('broad reconciled',list(year_meta))
if __name__=='__main__':assemble()
