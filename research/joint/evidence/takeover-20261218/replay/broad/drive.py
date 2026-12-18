"""Run a single resumable queue of frozen years. Read-only source; never starts downloads."""
import datetime,fcntl,json,shutil,subprocess,os,time,sys
from broad_watch import H,R,J,M,PY,sha,rd,save,now,check_inputs,one_scope
# Precommitted order: technical check; primary historical years; remaining years in calendar order.
ORDER=('plumbing',2023,2024,2020,2021,2022,2025,2026)
def start():
 lock=(H/'queue.lock').open('a')
 try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
 except BlockingIOError:raise SystemExit('Another broad queue holds lock')
 path=H/'queue_status.json';s={'phase':'waiting_for_inputs','pid':os.getpid(),'start':now(),'order':ORDER,'completed':[]};save(path,s);open(H/'queue.pid','w').write(str(os.getpid())+'\n')
 terminal=time.monotonic()+2.1*3600
 try:
  while True:
   if (H/'STOP').exists():raise SystemExit('operator_stop')
   if time.monotonic()>terminal:raise TimeoutError('Data gate deadline reached; no incomplete output blessed')
   g=check_inputs()
   free=shutil.disk_usage(H).free
   if g['ready'] and free>=12*1024**3:break
   s.update(check_time=now(),n_ready=g['ready_verified_receipts'],free_bytes=free);save(path,s);time.sleep(30)
  if not check_inputs(full_hash=True)['ready']:raise ValueError('Compact hashes failed. No run.')
  # Entire original manifest is feasible once after caching, with no downloads.
  subprocess.run([str(PY),'-c','from research.inputs import verify_sources; verify_sources(download=False)'],check=True,cwd=R)
  for name in ORDER:
   if (H/'STOP').exists():raise SystemExit('operator_stop')
   if shutil.disk_usage(H).free < 6*1024**3:raise OSError('Under 6 GiB free: preserving evidence and waiting for operator')
   # Do not compete with a high-memory baseline/diagnostic pass. Confirm actual MemAvailable.
   while int(next(line.split()[1] for line in open('/proc/meminfo') if line.startswith('MemAvailable:')))<3_200_000:
    if (H/'STOP').exists():raise SystemExit('operator_stop')
    if time.monotonic()>terminal:raise TimeoutError('Resource gate deadline reached')
    s.update(phase='waiting_memory',current=name,check_time=now());save(path,s);time.sleep(20)
   s.update(phase='running',current=name,change_time=now());save(path,s)
   y=str(name);one_scope(y, '2020-01-01' if name=='plumbing' else y+'-01-01', '2020-01-10' if name=='plumbing' else ('2026-08-06' if y=='2026' else y+'-12-31'))
   s['completed'].append(name);save(path,s)
   if name!='plumbing':subprocess.run([str(PY),str(H/'assemble.py')],check=True)
  s.update(phase='complete',end=now());save(path,s)
 except BaseException as ex:
  s.update(phase='stopped' if isinstance(ex,SystemExit) else 'blocked',end=now(),reason=repr(ex));save(path,s);raise
if __name__=='__main__':start()
