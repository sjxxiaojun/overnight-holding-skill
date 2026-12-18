"""Run the pinned research CLIs from their checkout, keeping evidence in this lane."""
import datetime as dt
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent
REPO = BASE.parent / 'repo'
PY = str(BASE.parent / 'venv/bin/python')
os.environ.update(OPENBLAS_NUM_THREADS='1', OMP_NUM_THREADS='1', NUMEXPR_MAX_THREADS='1', PYTHONUNBUFFERED='1')
events = BASE / 'events.jsonl'
def event(kind, **fields):
    with events.open('a') as f:
        print(json.dumps(dict(timestamp=dt.datetime.now(dt.timezone.utc).isoformat(), kind=kind, **fields)), file=f, flush=True)
def cli(tag, args):
    start = time.monotonic()
    event('start', tag=tag, argv=args)
    with (BASE / (tag+'.log')).open('w') as log:
        p = subprocess.run([PY, *args], cwd=REPO, stdout=log, stderr=subprocess.STDOUT)
    event('end', tag=tag, rc=p.returncode, seconds=round(time.monotonic()-start, 2))
    if p.returncode:
        raise SystemExit(p.returncode)
def main():
    manifest = json.loads((REPO / 'research/sources.json').read_text())
    expected = [REPO/'market_data'/(key+'_'+Path(p).name) for key, ds in manifest.items() for p in ds['files']]
    event('waiting_for_pinned_inputs', files=len(expected))
    t = time.monotonic()
    while not all(f.is_file() for f in expected):
        if time.monotonic()-t > 4200:
            event('blocked_missing', missing=[f.name for f in expected if not f.is_file()])
            raise SystemExit(4)
        time.sleep(5)
    cli('verify_raw', ['-c','from research.inputs import verify_sources; verify_sources(); print("131/131 pinned file hashes verified")'])
    cli('panel_original', ['-m','research.joint.panel','--universe','original','--threads','2'])
    cli('portfolio_original', ['-m','research.joint.run_portfolio','--universe','original','--output', str(BASE/'original')])
    cli('signal_parity', ['-m','research.joint.check_v4_parity','--output',str(BASE/'v4_signal_parity.json')])
    cli('v4_legacy', ['-m','research.experiment'])
    cli('v4_legacy_audit', ['-m','research.audit'])
    event('finished')
if __name__ == '__main__':
    main()
