"""Use immutable full-breadth annual panels from the broad lane; run the frozen original factor CLI unchanged.
No signal/price substitutions. A short annual subset is NOT a completed multi-year experiment."""
import argparse,csv,datetime,hashlib,json,os,shlex,subprocess,sys,time
from pathlib import Path
import duckdb
H=Path(__file__).resolve().parent;B=H.parent;R=B/'repo';M=R/'market_data';J=M/'joint';PY=B/'venv/bin/python'
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def stamp():return datetime.datetime.now(datetime.timezone.utc).isoformat()
def log(ev,**kv):
 with (H/'broad_events.jsonl').open('a') as fp: fp.write(json.dumps({'t':stamp(),'event':ev,**kv})+'\n')
def mem_bytes():
 for line in Path('/proc/meminfo').read_text().splitlines():
  if line.startswith('MemAvailable:'):return int(line.split()[1])*1024
 return None
def run(*,years):
 pin='b16e6aea3ca194b83376ef36157c5e8dc33d438f';assert subprocess.check_output(['git','rev-parse','HEAD'],cwd=R,text=True).strip()==pin
 assert years==sorted(set(years)) and years and all(2020<=y<=2026 for y in years)
 tag='broad_'+str(years[0])+'_'+str(years[-1]);out=H/tag;out.mkdir(exist_ok=True)
 pan,journals={},{};derived={}
 universe=list(csv.DictReader((R/'research/joint/evidence/broad_universe.csv').open())); expected={r['stock_code'] for r in universe};assert len(expected)==1000
 file_inputs=list(sorted((J/'bars').glob('*.parquet')))
 assert {p.stem for p in file_inputs}==expected,'Missing or unknown broad symbol'
 for y in years:
  j=B/'broad/scopes'/str(y)/'cache/joint';source=j/'panel_broad.parquet';meta=json.loads((j/'panel_broad_meta.json').read_text());assert meta['stocks']==1000 and not meta['missing_archives'] and meta['first_session'].startswith(str(y)) and meta['last_session'].startswith(str(y)) and meta['rows']==1000*meta['sessions']
  pan[y]=source; journals[y]={'panel_sha':sha(source),'snapshot':meta}
 assert mem_bytes()>3_900_000_000,'Inadequate spare memory for 2 GiB isolated factor CLI'
 manifest={'tag':tag,'head':pin,'scope':'real fixed roster; locked factor recipe; partial annual subset if fewer than 7 years; 2025–26 not fresh',
           'years':years,'raw_minute_archives':1000,'panel_shards':journals,'input_calendar_sha256':sha(M/'CryUshio_trade_calendar.parquet'),
           'bar_source_receipts':{p.stem:sha(p) for p in file_inputs}}
 for code,h in manifest['bar_source_receipts'].items():assert json.loads((J/'receipts'/f'{code}.json').read_text())['bars_sha256']==h,(code,'bar file changed')
 (out/'inputs.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
 start=years[0];end=years[-1];pout=out/'combined_panel.parquet';tape=out/'label_minutes.parquet';cal=out/'calendar_subset.parquet'
 with duckdb.connect(config={'threads':1,'memory_limit':'640MB'}) as db:
  canonical=B/'broad/reconciled/panel_broad.parquet';fingerprint=B/'broad/reconciled/panel_receipt.json'
  if len(years)==7 and canonical.is_file() and fingerprint.is_file():
   rec=json.loads(fingerprint.read_text());assert rec['sha256']==sha(canonical) and rec['sessions']==1598 and rec['n_stocks']==1000
   assert rec['split_panel_sha256']=={str(k):v['panel_sha'] for k,v in journals.items()}
   if not pout.exists():pout.symlink_to(canonical.resolve())
   assert pout.resolve()==canonical.resolve()
  else:
   db.execute("copy (select * from read_parquet(?) order by day, symbol) to ? (format parquet,compression zstd)",[[str(x) for x in pan.values()],str(pout)])
  assert db.execute("select count(*)=count(distinct (day,symbol)) from read_parquet(?)",[str(pout)]).fetchone()[0]
  db.execute(f"""copy (select symbol,timestamp,open,low,high,volume,turnover from read_parquet(?) where year(timestamp) in ({','.join(map(str,years))}) and timestamp::time in (time '14:36',time '09:35')) to ? (format parquet,compression zstd)""",[[str(x) for x in file_inputs],str(tape)])
  db.execute(f"""copy (select * from read_parquet(?) where year(date) in ({','.join(map(str,years))}) order by date) to ? (format parquet,compression zstd)""",[str(M/'CryUshio_trade_calendar.parquet'),str(cal)])
  derived['label_bars']=db.execute("select count(*) from read_parquet(?)",[str(tape)]).fetchone()[0]
 derived.update({'panel_sha256':sha(pout),'label_bars_sha256':sha(tape),'calendar_sha256':sha(cal)})
 (out/'derived.json').write_text(json.dumps(derived,indent=2)+'\n')
 cmd=[str(PY),'-m','research.joint.factor_diagnostics','--panel',str(pout),'--bars',str(tape),'--calendar',str(cal),'--universe','broad','--output',str(out/'output'),'--evidence',str(out/'evidence')]
 with (out/'run.log').open('w') as f:
  f.write(shlex.join(cmd)+'\n');f.flush();t=time.monotonic();log('run',tag=tag)
  rc=subprocess.run(cmd,cwd=out,env={**os.environ,'PYTHONPATH':str(R),'OPENBLAS_NUM_THREADS':'1','OMP_NUM_THREADS':'1','MKL_NUM_THREADS':'1'},stdout=f,stderr=subprocess.STDOUT).returncode
 log('end',tag=tag,rc=rc,wall_s=time.monotonic()-t);assert rc==0
 result=json.loads((out/'output/factor_results_broad.json').read_text()); study=[]
 for window,p in result['periods'].items():
  if not p['sessions_with_eligible_rows']:continue
  bits={'window':window,'declared_scope':years,'eligible_rows':p['eligible_rows'],'labeled_rows':p['labeled_rows'],'sessions':p['sessions'],'any_eligible':p['sessions_with_eligible_rows']}
  for metric in ('rank_ic','net_quintile_spread'):bits['signif_'+metric]=sum(z[metric]['p_holm'] is not None and z[metric]['p_holm']<=.05 for z in p['factors'])
  a=next(z for z in p['factors'] if z['name']=='sector_neutral__late_low_range_30m')
  bits['preflagged_original_30m_low_range']={'net_top_bp':a['mean_top_net']*1e4,'spread_bp':a['net_quintile_spread']['mean']*1e4,'p_holm':a['net_quintile_spread']['p_holm']}
  study.append(bits)
 (out/'verified.json').write_text(json.dumps({'head':pin,'actual_start_end':years,'output_sha256':sha(out/'output/factor_results_broad.json'),'summary':study},ensure_ascii=False,indent=2)+'\n')
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('years',type=int,nargs='+');a=p.parse_args();run(years=a.years)
