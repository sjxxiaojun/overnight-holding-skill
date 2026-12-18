"""Per complete calendar-year shard only. No stage may run on a partial universe or market rows."""
from pathlib import Path
import json, subprocess, sys, datetime as dt,hashlib,os,fcntl
root=Path(__file__).resolve().parent;repo=root.parent/'repo';exe=root.parent/'venv/bin/python'
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def run_year(year):
 if year not in {str(y) for y in range(2020,2027)}:raise ValueError('full natural year or frozen 2026 partial required')
 s=root.parent/'broad/scopes'/year;receipt=json.loads((s/'complete.json').read_text()); cache=s/'cache';j=cache/'joint'; source=s/'results';dest=root/'broad'/year;dest.mkdir(exist_ok=True,parents=True)
 if receipt['scope']!=year or receipt['original_head']!='b16e6aea3ca194b83376ef36157c5e8dc33d438f' or receipt['cross_section']!=1000 or receipt['annual_trials']!=126 or receipt['portfolio_sha256']!=sha(source/'portfolio_results.json'):raise ValueError('invalid broad completion receipt')
 lock=(dest/'run.lock').open('a+');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
 if (dest/'complete.json').is_file():return
 for n in ('equity_audit.csv','frozen_entries.jsonl'):
  tar=source/n;link=dest/n
  if not link.exists():link.symlink_to(tar)
  assert link.resolve()==tar.resolve()
 env={**os.environ,'OPENBLAS_NUM_THREADS':'1','MKL_NUM_THREADS':'1','OMP_NUM_THREADS':'1','PYTHONUNBUFFERED':'1'}
 cmds=[['-m','research.joint.paired_exits','--universe','broad','--cache',str(cache),'--panel',str(j/'panel_broad.parquet'),'--calendar',str(j/'sessions.json'),'--portfolio-output',str(dest),'--output',str(dest/'exits'),'--evidence-dir',str(dest/'evidence'),'--from-year',year,'--to-year',year],['-m','research.joint.audit_orders','--universe','broad','--cache',str(cache),'--directory',str(dest),'--skip-portfolio','--exit-cohorts','--output',str(dest/'audit_execution.json')]]
 for i,cmd in enumerate(cmds):
  with (dest/('run'+str(i)+'.log')).open('w',buffering=1) as f:
   print('ARGV',json.dumps(cmd),file=f,flush=True);subprocess.run([str(exe),*cmd],check=True,cwd=repo,env=env,stdout=f,stderr=subprocess.STDOUT)
 with (dest/'causality.log').open('w') as f:
  subprocess.run([str(exe),str(root/'probe_exit_causality.py'),str(dest),'--universe','broad','--cache',str(cache)],check=True,cwd=repo,env=env,stdout=f,stderr=subprocess.STDOUT)
 with (dest/'condition.log').open('w') as f:
  subprocess.run([str(exe),str(root/'audit_open_conditions.py'),str(dest),'--universe','broad','--cache',str(cache),'--panel',str(j/'panel_broad.parquet')],check=True,cwd=repo,env=env,stdout=f,stderr=subprocess.STDOUT)
 ar=json.loads((dest/'audit_execution.json').read_text());summary=json.loads((dest/'exits/summary.json').read_text());calendar=json.loads((j/'sessions.json').read_text());assert ar['fixed_entry_exits']['exit_trials']==30*summary['frozen_entries'];assert ar['fixed_entry_exits']['cohort_rows']==30*len(calendar)
 snapshot={'branch':receipt['original_head'],'year':year,'upstream_signature':receipt['portfolio_sha256'],'calendar_sessions':len(calendar),'universe_stocks':1000,'frozen_trade_cohort':summary['frozen_entries'],'audit':ar,'signatures':{n:sha(dest/n) for n in ('evidence/exits_by_year.csv','exits/daily.csv','exits/exit_fills.jsonl','exits/summary.json','audit_execution.json','audit_exit_causality.json','audit_conditional_raw.json')},'utc':dt.datetime.now(dt.UTC).isoformat(),'note':'Year-specific on frozen authentic sources; 2020–22 development, 2023–24 historical validation, 2025–26 exposed. Full-market and prospective claims not supported.'}
 tmp=dest/'complete.part';tmp.write_text(json.dumps(snapshot,indent=2));tmp.replace(dest/'complete.json');print(json.dumps(snapshot))
if __name__=='__main__':
 run_year(sys.argv[1])
 if all((root/'broad'/y/'complete.json').is_file() for y in ('2023','2024')) and not (root/'broad_validation.json').exists():
  subprocess.run([str(exe),str(root/'analyze_broad_validation.py')],cwd=repo,check=True)

