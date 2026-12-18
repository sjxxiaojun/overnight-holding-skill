"""Compare direct raw-market-data CLI replay with all frozen annual evidence."""
import csv
import hashlib
import json
import math
from pathlib import Path

base=Path(__file__).resolve().parent
pub=base/'published'
local=base/'original'
def sha(p):
    with p.open('rb') as f: return hashlib.file_digest(f,'sha256').hexdigest()
def canonical(v):
    if isinstance(v,dict): return json.dumps(v,sort_keys=True,separators=(',',':'))
    if v is None: return ''
    if isinstance(v,float): return str(round(v,10))
    return str(v)
def main():
    a=json.loads((local/'portfolio_results.json').read_text())
    e=json.loads((pub/'accounts.json').read_text())
    verified_files={k:{'this':sha(local/k),'published':v} for k,v in e['local_execution_sha256'].items()}
    for v in verified_files.values(): v['identical']=v['this']==v['published']
    labels=('scenario','cost','capital_mode')
    mismatches=[]
    balances=0
    for yr,rows in a['years'].items():
        with (pub/f'accounts_{yr}.csv').open() as f: old=list(csv.DictReader(f))
        lookup={tuple(r[k] for k in labels):r for r in old}
        assert len(lookup)==len(rows)==126
        for r in rows:
            key=tuple(r[k] for k in labels)
            ex=lookup.pop(key)
            assert set(ex)==set(r)
            for k in ex:
                if canonical(r[k])!=ex[k]:
                    mismatches.append({'year':yr,'key':key,'field':k,'ours':canonical(r[k]),'published':ex[k]})
            if r['summary_complete']:
                assert math.isclose(r['closed_pnl_cny'],r['net_return']*1e5,abs_tol=.005)
            else:
                assert r['net_return'] is None and r['max_drawdown'] is None
            balances+=1
        assert not lookup
    assert balances==882
    summary={'kind':'replay of original 120-stock universe from raw source data, compared with frozen account blobs',
        'commit':'b16e6aea3ca194b83376ef36157c5e8dc33d438f','annual_accounts_checked':balances,
        'numeric_and_field_mismatches':len(mismatches),'first_10_mismatches':mismatches[:10],
        'panel_sha256_replay':a['panel_sha256'],'panel_sha256_published':e['panel_sha256'],
        'raw_ledger_hashes':verified_files,
        'calendar_digest_same':a['exchange_calendar_sha256']==e['exchange_calendar_sha256'],
        'protocol_digest_same':a['portfolio_protocol_sha256']==e['portfolio_protocol_sha256'],
        'year_coverage_same':a['year_coverage']==e['year_coverage']}
    (base/'independent_replay.json').write_text(json.dumps(summary,indent=2)+'\n')
    print(json.dumps(summary,indent=2))
    if mismatches or not all(summary[k] for k in ['calendar_digest_same','protocol_digest_same','year_coverage_same']):
        raise SystemExit(2)
if __name__=='__main__': main()
