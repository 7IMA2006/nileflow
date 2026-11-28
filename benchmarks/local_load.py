"""Correctness + local timing harness, not a production capacity claim."""
import argparse,json,platform,sqlite3,tempfile,time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from nileflow.engine import Engine

def main(count,workers,output):
    with tempfile.TemporaryDirectory() as tmp:
        engine=Engine(Path(tmp)/'bench.db')
        begin=time.perf_counter()
        wid=engine.submit([dict(name=str(i),handler='noop') for i in range(count)],'load')
        submitted=time.perf_counter()-begin
        def work(_):
            e=Engine(engine.path);n=0;durations=[]
            while True:
                start=time.perf_counter();task=e.claim(60)
                if task is None:break
                e.complete(task['id'],task['lease_token'],None)
                durations.append(time.perf_counter()-start);n+=1
            return n,durations
        begin=time.perf_counter()
        with ThreadPoolExecutor(workers) as pool:results=list(pool.map(work,range(workers)))
        elapsed=time.perf_counter()-begin
        tasks=engine.snapshot(wid)
        assert all(t['state']=='succeeded' and t['attempt']==1 for t in tasks)
        assert sum(n for n,_ in results)==count
        times=sorted(t for _,ds in results for t in ds)
        result={'python':platform.python_version(),'sqlite':sqlite3.sqlite_version,'platform':platform.platform(),'tasks':count,'threads':workers,'handler':'noop; no application work','submit_seconds':submitted,'execute_seconds':elapsed,'tasks_per_second':count/elapsed,'claim_plus_complete_p50_seconds':times[len(times)//2],'claim_plus_complete_p95_seconds':times[int(len(times)*.95)],'all_succeeded_once':True,'limits':'one local temporary DB; single run; threads not network workers; no durable hardware/fsync audit; not an SLO or maximum capacity'}
        Path(output).write_text(json.dumps(result,indent=2));print(json.dumps(result,indent=2))
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--tasks',type=int,default=1000);p.add_argument('--workers',type=int,default=4);p.add_argument('--output',default='evidence/local-load.json');a=p.parse_args()
    if not 1<=a.tasks<=1000 or a.workers<1:p.error('tasks 1..1000; workers >=1')
    main(a.tasks,a.workers,a.output)
