"""Concurrent local scheduler workload, not capacity/SLO evidence."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import platform
import sqlite3
import tempfile
import time
from nileflow.engine import Engine


def run(workflows=200,workers=4):
    if type(workflows) is not int or not 1<=workflows<=1000 or type(workers) is not int or not 1<=workers<=8:raise ValueError('bounded workload required')
    with tempfile.TemporaryDirectory() as root:
        e=Engine(Path(root)/'e.db');started=time.monotonic()
        ids=[e.submit([dict(name='extract',handler='local',payload=i),dict(name='transform',handler='local',depends_on=['extract']),dict(name='load',handler='local',depends_on=['transform'])],str(i)) for i in range(workflows)]
        def worker():
            completed=0;retries=0
            while time.monotonic()-started<120:
                task=e.claim()
                if task is None:
                    m=e.metrics()
                    if sum(m['tasks'][s] for s in ['succeeded','failed','cancelled'])==workflows*3:return completed,retries
                    time.sleep(.005);continue
                if task['name']=='transform' and task['attempt']==1:
                    e.fail(task['id'],task['lease_token'],'authored transient failure',backoff_seconds=0);retries+=1
                else:
                    e.complete(task['id'],task['lease_token'],dict(parent_count=len(task['parents'])));completed+=1
            raise RuntimeError('workload deadline exceeded')
        with ThreadPoolExecutor(workers) as pool:counts=list(pool.map(lambda _:worker(),range(workers)))
        m=e.metrics()
        if m['tasks']['succeeded']!=workflows*3 or m['retry_attempts']!=workflows:raise RuntimeError('terminal invariant failed')
        for wid in ids:
            rows=e.snapshot(wid)
            if [r['attempt'] for r in rows]!=[1,2,1] or [r['result']['parent_count'] for r in rows]!=[0,1,1]:raise RuntimeError('DAG result invariant failed')
        elapsed=time.monotonic()-started
        return dict(scope='one local synthetic concurrent DAG/retry functional run, not controlled capacity or production latency',workflows=workflows,tasks=workflows*3,workers=workers,completed=sum(x[0] for x in counts),injected_retries=sum(x[1] for x in counts),metrics=m,all_dag_results_verified=True,elapsed_seconds=round(elapsed,4),environment=dict(python=platform.python_version(),sqlite=sqlite3.sqlite_version,platform=platform.platform()))

if __name__=='__main__':print(json.dumps(run(),indent=2))
