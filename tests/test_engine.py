from concurrent.futures import ThreadPoolExecutor
import pytest
from nileflow.engine import Engine,LostLease
from nileflow.worker import run_once

@pytest.fixture
def engine(tmp_path):
    return Engine(tmp_path/'jobs.db')

def one(**kw): return [dict(name='a',handler='identity',**kw)]

def test_idempotency(engine):
    w=engine.submit(one(),'key')
    assert w==engine.submit(one(),'key')
    with pytest.raises(ValueError):engine.submit(one(payload=2),'key')

@pytest.mark.parametrize('spec',[
 [{'name':'a','handler':'x','depends_on':['b']}],
 [{'name':'a','handler':'x','depends_on':['a']}],
 [{'name':'a','handler':'x','depends_on':['b']},{'name':'b','handler':'x','depends_on':['a']}],
 [{'name':'a','handler':'x'},{'name':'a','handler':'x'}],
 [{'name':'a','handler':'x','max_attempts':0}],
])
def test_bad_dag(engine,spec):
    with pytest.raises(ValueError):engine.submit(spec,'bad')

def test_dependency_outputs_and_restart(engine):
    w=engine.submit([{'name':'a','handler':'x'},{'name':'b','handler':'y','depends_on':['a']}],'dag')
    t=engine.claim();assert t['name']=='a';assert engine.claim() is None
    engine.complete(t['id'],t['lease_token'],12)
    restarted=Engine(engine.path)
    t=restarted.claim();assert t['parents']=={'a':12}
    restarted.complete(t['id'],t['lease_token'],24)
    assert [t['result'] for t in restarted.snapshot(w)]==[12,24]

def test_expired_worker_cannot_publish(engine):
    clock=[0];engine.clock=lambda:clock[0]
    w=engine.submit(one(),'recovery');a=engine.claim(10)
    clock[0]=11;b=engine.claim(10)
    assert b['id']==a['id'] and b['attempt']==2
    with pytest.raises(LostLease):engine.complete(a['id'],a['lease_token'],'stale')
    engine.complete(b['id'],b['lease_token'],'fresh')
    assert engine.snapshot(w)[0]['result']=='fresh'

def test_expired_last_attempt_fails_and_cancels_chain(engine):
    clock=[0];engine.clock=lambda:clock[0]
    w=engine.submit([{'name':'a','handler':'x','max_attempts':1},{'name':'b','handler':'x','depends_on':['a']},{'name':'c','handler':'x','depends_on':['b']}],'chain')
    engine.claim(1);clock[0]=2
    assert engine.claim() is None
    assert [t['state'] for t in engine.snapshot(w)]==['failed','cancelled','cancelled']

def test_retry_backoff(engine):
    clock=[0];engine.clock=lambda:clock[0]
    engine.submit(one(),'retry');t=engine.claim()
    engine.fail(t['id'],t['lease_token'],'transient',5)
    assert engine.claim() is None
    clock[0]=5;t=engine.claim();assert t['attempt']==2

def test_heartbeat_extends_ownership(engine):
    clock=[0];engine.clock=lambda:clock[0]
    engine.submit(one(),'beat');t=engine.claim(5)
    clock[0]=4;engine.heartbeat(t['id'],t['lease_token'],10)
    clock[0]=8;assert engine.claim() is None
    engine.complete(t['id'],t['lease_token'],1)

def test_cancel_fences_running_worker(engine):
    w=engine.submit(one(),'cancel');t=engine.claim()
    assert engine.cancel(w)==1
    with pytest.raises(LostLease):engine.complete(t['id'],t['lease_token'],1)
    assert engine.snapshot(w)[0]['state']=='cancelled'

def test_parallel_claims_are_unique(engine):
    engine.submit([{'name':str(i),'handler':'x'} for i in range(40)],'parallel')
    with ThreadPoolExecutor(max_workers=8) as pool:
        tasks=list(pool.map(lambda _:engine.claim(),range(40)))
    assert len({t['id'] for t in tasks})==40
    assert engine.claim() is None

def test_worker_handler_failure_is_recorded(engine):
    w=engine.submit(one(max_attempts=1),'failure')
    assert run_once(engine,{})
    assert engine.snapshot(w)[0]['state']=='failed'
    assert engine.events(w)[-1]['type']=='failed'

def test_invalid_result_is_not_marked_success(engine):
    w=engine.submit(one(),'invalid');t=engine.claim()
    with pytest.raises(ValueError): engine.complete(t['id'],t['lease_token'],float('nan'))
    assert engine.snapshot(w)[0]['state']=='running'


def test_full_depth_validation(engine):
    spec=[dict(name=str(i),handler='x',depends_on=[str(i-1)] if i else []) for i in range(1000)]
    assert engine.submit(spec,'deep')

def test_invalid_worker_result_retries(engine):
    w=engine.submit(one(max_attempts=1),'bad-result')
    run_once(engine,{'identity':lambda p,d:float('nan')})
    assert engine.snapshot(w)[0]['state']=='failed'
