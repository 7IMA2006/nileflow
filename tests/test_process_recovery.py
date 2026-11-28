"""Use actual OS process exit, not only an in-memory clock."""
import os
import subprocess
import sys
from nileflow.engine import Engine, LostLease
import pytest


def test_worker_process_dies_after_claim(tmp_path):
    path=tmp_path/'crash.db'
    now=[100.0]
    engine=Engine(path,clock=lambda:now[0])
    wid=engine.submit([dict(name='a',handler='x')],'process-crash')
    child=subprocess.run([sys.executable,'-c',
        "import os,sys,json;from nileflow.engine import Engine;e=Engine(sys.argv[1],clock=lambda:100);t=e.claim(5);print(json.dumps(t),flush=True);os._exit(17)",str(path)],capture_output=True,text=True)
    assert child.returncode==17
    import json
    stale=json.loads(child.stdout)
    assert engine.snapshot(wid)[0]['state']=='running'
    now[0]=106
    recovered=engine.claim(10)
    assert recovered['id']==stale['id'] and recovered['attempt']==2
    with pytest.raises(LostLease):engine.complete(stale['id'],stale['lease_token'],0)
    engine.complete(recovered['id'],recovered['lease_token'],1)
    assert [e['type'] for e in engine.events(wid)]==['submitted','claimed','lease_expired','claimed','succeeded']


def test_independent_process_claimers(tmp_path):
    path=tmp_path/'processes.db'
    e=Engine(path)
    wid=e.submit([dict(name=str(i),handler='x') for i in range(60)],'parallel-processes')
    code="""
import sys
from nileflow.engine import Engine
e=Engine(sys.argv[1])
while True:
    t=e.claim(60)
    if t is None:break
    e.complete(t['id'],t['lease_token'],t['name'])
"""
    workers=[subprocess.Popen([sys.executable,'-c',code,str(path)],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) for _ in range(4)]
    for p in workers:
        stdout,stderr=p.communicate(timeout=30)
        assert p.returncode==0,stderr
    assert all(t['state']=='succeeded' and t['attempt']==1 for t in e.snapshot(wid))
    assert sum(x['type']=='claimed' for x in e.events(wid))==60
