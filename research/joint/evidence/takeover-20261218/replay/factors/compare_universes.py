"""Compare all frozen reports and all windows without promotion, direction flipping, or tuning."""
import csv,json,sys
from pathlib import Path
H=Path(__file__).resolve().parent;periods=['development_2020_22','historical_validation_2023_24','exposed_2025_26']; pools={'original':H/'raw_rerun/outputs/original','broad':H/'broad_2020_2026/evidence/broad'}
def main():
 d={}; scopes={}; periods_read={}; 
 for group,root in pools.items():
  if not root.exists():continue
  periods_read[group]=[]
  for per in periods:
   path=root/f'factors_{per}.csv'
   if not path.is_file():continue
   rows=list(csv.DictReader(path.open()));assert len(rows)==len({r['name'] for r in rows})==100
   if not all(r['mean_top_net']!='' for r in rows):continue
   periods_read[group].append(per);rby={r['name']:r for r in rows};d[group,per]=rby
   scopes[group+':'+per]={'signif_5pct_within_period_ic':sum(r['ic_significant_5pct_holm']=='True' for r in rows),'signif_5pct_within_period_spread':sum(r['spread_significant_5pct_holm']=='True' for r in rows),'factors_highest_quintile_net_above_zero':sum(float(r['mean_top_net'])>0 for r in rows),'factors_lowest_quintile_net_above_zero':sum(float(r['mean_bottom_net'])>0 for r in rows)}
 assert set(periods_read)==set(pools) and all(v==periods for v in periods_read.values()),'Missing pooled period'
 any_rows=next(iter(d.values()))
 stable={}
 for m in ['ic','spread']:
  stable[m]=[]
  for k in any_rows:
   z=[v[k] for v in d.values()]
   if all(x[m+'_significant_5pct_holm']=='True' for x in z) and (all(float(x[m+'_mean'])>0 for x in z) or all(float(x[m+'_mean'])<0 for x in z)):
    stable[m].append(k)
 q0=pools['broad'].parent.parent.parent.parent/'broad_2023_2024/evidence/broad/factors_historical_validation_2023_24.csv'
 # Cross-validate separate 2023/24-only factor CLI versus slicing pooled output.
 q0=H/'broad_2023_2024/evidence/broad/factors_historical_validation_2023_24.csv';q1=pools['broad']/'factors_historical_validation_2023_24.csv'
 a=list(csv.DictReader(q0.open()));b=list(csv.DictReader(q1.open())); assert len(a)==len(b)==100
 numeric=0.; exceptions=[]
 for rr,ss in zip(a,b):
  assert rr.keys()==ss.keys() and rr['name']==ss['name']
  for k in rr:
   if rr[k]==ss[k]:continue
   try:x=float(rr[k]);y=float(ss[k]);de=abs(x-y)/max(1,abs(x),abs(y));numeric=max(numeric,de)
   except ValueError:exceptions.append([rr['name'],k,rr[k],ss[k]]);continue
   if de>1e-8:exceptions.append([rr['name'],k,x,y])
 note='Predeclared factors, within-window families; six cells share dates, instruments and/or sector grouping approximations. Descriptive intersection, NOT another independent test or future period. Sector-group definition differs across baskets. Confidence is not familywise across windows/universes; do not promote from counts.'
 result={'periods_read':periods_read,'scopes':scopes,'same_sign_Holm_within_all_six_cells':stable,'interpretation':note,
  'primary_two_year_replay_vs_all_years_v4_1':{'numeric_max_scaled_absolute_error':numeric,'exceptions':exceptions[:20],'n_exceptions':len(exceptions)}}
 (H/'cross_universe.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps(result,indent=2));assert not exceptions
if __name__=='__main__':main()
