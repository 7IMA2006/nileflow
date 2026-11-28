from concurrent.futures import ThreadPoolExecutor
import threading
import pytest
from nileflow.engine import Engine,LostLease


def test_cancel_complete_race_is_serializable(tmp_path):
    e=Engine(tmp_path/'race.db')
    for i in range(30):
        wid=e.submit([dict(name='a',handler='x')],str(i));task=e.claim()
        barrier=threading.Barrier(2)
        def complete():
            barrier.wait()
            try:e.complete(task['id'],task['lease_token'],1);return 'completed'
            except LostLease:return 'fenced'
        def cancel():barrier.wait();return e.cancel(wid)
        with ThreadPoolExecutor(2) as pool:
            a=pool.submit(complete);b=pool.submit(cancel);outcome=a.result();cancelled=b.result()
        state=e.snapshot(wid)[0]['state']
        assert (state,outcome,cancelled) in [('succeeded','completed',0),('cancelled','fenced',1)]
        terminal=[x for x in e.events(wid) if x['type'] in ('succeeded','cancelled')]
        assert len(terminal)==1


def test_expiry_heartbeat_boundary_is_fenced(tmp_path):
    clock=[1];e=Engine(tmp_path/'expiry.db',clock=lambda:clock[0])
    e.submit([dict(name='a',handler='x')],'a');t=e.claim(1)
    clock[0]=2
    with pytest.raises(LostLease):e.heartbeat(t['id'],t['lease_token'])
    assert e.claim()['attempt']==2


def test_metrics_read_does_not_reconcile(tmp_path):
    clock=[0];e=Engine(tmp_path/'metrics.db',clock=lambda:clock[0])
    w=e.submit([dict(name='a',handler='x'),dict(name='b',handler='x',depends_on=['a'])],'m')
    assert e.metrics()['ready']==1
    t=e.claim(1);clock[0]=2
    before=len(e.events(w));m=e.metrics()
    assert m['expired_leases']==1 and m['tasks']['running']==1 and m['ready']==0
    assert len(e.events(w))==before
    e.claim();assert e.metrics()['retry_attempts']==1
