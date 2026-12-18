"""Gate a real, full-cross-section broad replay; no downloads or imputed records."""
import argparse,csv,datetime,hashlib,json,os,subprocess,sys,time
from pathlib import Path
H=Path(__file__).resolve().parent; R=H.parent/'repo'; M=R/'market_data'; J=M/'joint'; E=R/'research/joint/evidence'; PY=H.parent/'venv/bin/python'
PIN='b16e6aea3ca194b83376ef36157c5e8dc33d438f'
SALIENT=('signal','bars','retry'); NEED=('CryUshio_index_daily.parquet','CryUshio_trade_calendar.parquet','neigezhu_market_calendar.csv','CryUshio_stock_basic.parquet','CryUshio_adj_factor.parquet','CryUshio_daily.parquet','CryUshio_valuation.parquet','neigezhu_etf_510210.parquet')
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def rd(p):return json.loads(p.read_text())
def save(path,obj):
 temp=path.with_suffix('.part');temp.write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False)+'\n');temp.replace(path)
def now():return datetime.datetime.now(datetime.UTC).isoformat()
def evidence():
 cov=rd(E/'broad_coverage.json'); uni={r['stock_code'] for r in csv.DictReader((E/'broad_universe.csv').open())}; manifest={r['stock_code']:r['sha256'] for r in csv.DictReader((E/'broad_minute_sha256.csv').open())}
 assert len(uni)==1000 and set(manifest)==uni and len(set(manifest.values()))==1000 and sha(E/'broad_universe.csv')==cov['roster_sha256']; assert cov['minute_commit']=='ba589a11534825044fe5a6b84838f50ba8d8d188';return cov,uni,manifest
def check_inputs(full_hash=False):
 cov,uni,manifest=evidence(); errors=[]; present=0; receipts={}
 local_roster_ok=(J/'universe.csv').is_file() and sha(J/'universe.csv')==cov['roster_sha256']; prereq=[f for f in NEED if not (M/f).is_file()];
 for code in sorted(uni):
  p=J/'receipts'/f'{code}.json';
  if not p.is_file():continue
  v=rd(p); files=[J/item/f'{code}.parquet' for item in SALIENT];
  ok=(v.get('code')==code and v.get('status')=='ready' and v.get('sha256')==manifest[code] and all(f.is_file() for f in files))
  if ok and full_hash:ok=all(sha(f)==v[f'{k}_sha256'] for k,f in zip(SALIENT,files))
  if ok:present+=1;receipts[code]=v
  else:errors.append(code)
 info={'scope':'local-source gate; no simulated P&L','base_sha':subprocess.check_output(['git','rev-parse','HEAD'],cwd=R,text=True).strip(),'roster_and_manifest_codes':len(uni),'roster_matches_published':local_roster_ok,'required_refdata_missing':prereq,'ready_verified_receipts':present,'invalid_receipts':errors,'rehash_compacted_files':full_hash,'canonical_minute_ref':cov['minute_commit'],'observed_at':now()}
 info['ready']=(info['base_sha']==PIN and local_roster_ok and not prereq and present==1000 and not errors);save(H/'gate.json',info); print(json.dumps(info),flush=True);return info

def link(src,dest):
 if dest.is_symlink():
  if dest.resolve()!=src.resolve():raise ValueError(f'Unexpected link {dest}')
 elif dest.exists():raise ValueError(f'Unsafe pre-existing path {dest}')
 else:dest.symlink_to(src.resolve(),target_is_directory=src.is_dir())

def one_scope(name,start,end):
 # Isolated cache/output keeps canonical sessions and all other lanes intact.
 d=H/'scopes'/name; cache=d/'cache'; jj=cache/'joint'; jj.mkdir(parents=True,exist_ok=True); results=d/'results'; receipt=d/'complete.json';
 if receipt.exists():
  prev=rd(receipt)
  if prev.get('portfolio_sha256')==sha(results/'portfolio_results.json'):print('already',name,flush=True);return
  raise ValueError(f'Existing scope fingerprint mismatch: {name}')
 for f in M.iterdir():
  if f.is_file() and (f.suffix=='.parquet' or f.name in NEED):link(f,cache/f.name)
 for sub in ('receipts','signal','bars','retry','audit_raw','sources.json','universe.csv'):
  if (J/sub).exists():link(J/sub,jj/sub)
 if not all((cache/f).exists() for f in NEED):raise ValueError('Required reference inputs unavailable')
 # IO-bound command own cache; CPU use bounded and 90-day lag preserved in each shard.
 work=d/'work';work.mkdir(exist_ok=True); env=dict(os.environ,OPENBLAS_NUM_THREADS='1',OMP_NUM_THREADS='1',MKL_NUM_THREADS='1',PYTHONUNBUFFERED='1',PYTHONPATH=str(R)+(os.pathsep+os.environ['PYTHONPATH'] if os.environ.get('PYTHONPATH') else ''));
 cmds=[['-m','research.joint.panel','--universe','broad','--cache',str(cache),'--start',start,'--end',end,'--threads','1'],['-m','research.joint.run_portfolio','--universe','broad','--cache',str(cache),'--calendar',str(jj/'sessions.json'),'--output',str(results),'--from-year',start[:4],'--to-year',end[:4]]]; start_time=now();
 for i,cmd in enumerate(cmds):
  if (d/'STOP').exists():raise SystemExit('stop requested')
  with (d/f'entry_{i}.log').open('a',buffering=1) as log:
   log.write('CMD '+json.dumps(cmd)+'\n')
   with subprocess.Popen([str(PY),*cmd],cwd=work,env=env,stdout=log,stderr=subprocess.STDOUT) as proc:
    while proc.poll() is None:
     if (H/'STOP').exists() or (d/'STOP').exists():
      proc.terminate()
      try:proc.wait(12)
      except subprocess.TimeoutExpired:proc.kill();proc.wait()
      raise SystemExit('operator_stop')
     time.sleep(2)
    if proc.returncode:raise subprocess.CalledProcessError(proc.returncode,cmd)
  if i==0:
   m=rd(jj/'panel_broad_meta.json'); assert m['stocks']==1000 and not m['missing_archives'] and m['rows']==1000*m['sessions'] and m['last_signal_label']=='14:29';
 z=rd(results/'portfolio_results.json'); y=z['years'][start[:4]]; assert len(y)==126 and set(z['year_coverage'].values())=={m['sessions']};assert z['panel_sha256']==sha(jj/'panel_broad.parquet') and z['exchange_calendar_sha256']==sha(jj/'sessions.json');
 save(receipt,{'scope':name,'date_start':start,'date_end':end,'original_head':PIN,'prospective':False,'cross_section':1000,'panel':m,'start_time':start_time,'end_time':now(),'annual_trials':len(y),'portfolio_sha256':sha(results/'portfolio_results.json'),'commands':cmds,'scope_note':('Development-period short plumbing check with artificial terminal liquidation; never report as annual evidence.' if name=='plumbing' else 'Natural year or 2026 observed partial year. Not a future test.')} )

if __name__=='__main__':
 a=argparse.ArgumentParser();a.add_argument('--mode',choices=['status','plumbing','year'],default='status');a.add_argument('--year',type=int,choices=range(2020,2027));a.add_argument('--rehash',action='store_true');x=a.parse_args();g=check_inputs(x.rehash)
 if x.mode=='status':sys.exit(0)
 if not g['ready']:sys.exit('Full 1000-name input gate not met. No performance run.')
 if x.mode=='plumbing':one_scope('plumbing','2020-01-01','2020-01-10')
 else:
  if x.year is None:sys.exit('--year missing')
  y=str(x.year);one_scope(y,y+'-01-01','2026-08-06' if y=='2026' else y+'-12-31')
