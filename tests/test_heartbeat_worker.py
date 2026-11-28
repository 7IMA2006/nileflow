import time
from nileflow.engine import Engine
from nileflow.worker import run_with_heartbeat

def test_handler_outlives_original_lease(tmp_path):
    engine=Engine(tmp_path/'beat.db')
    wid=engine.submit([dict(name='a',handler='slow')],'slow')
    def slow(payload,parents):
        time.sleep(.25)
        assert engine.claim() is None
        return 42
    assert run_with_heartbeat(engine,{'slow':slow},lease_seconds=.15)
    t=engine.snapshot(wid)[0]
    assert t['state']=='succeeded' and t['attempt']==1 and t['result']==42


def test_oversized_result_fails_without_waiting_for_expiry(tmp_path):
    from nileflow.worker import run_once
    for worker in (run_once,run_with_heartbeat):
        engine=Engine(tmp_path/(worker.__name__+'.db'))
        wid=engine.submit([dict(name='a',handler='big',max_attempts=1)],'big')
        assert worker(engine,{'big':lambda payload,parents:'x'*1_000_001})
        task=engine.snapshot(wid)[0]
        assert task['state']=='failed'
        assert task['attempt']==1
        assert '1 MB' in task['error']
        assert task['result'] is None


def test_nonserializable_and_nonfinite_results_fail_both_workers(tmp_path):
    from nileflow.worker import run_once
    for i,result in enumerate([{'bad':object()},float('inf')]):
        for worker in (run_once,run_with_heartbeat):
            engine=Engine(tmp_path/(str(i)+worker.__name__+'.db'))
            wid=engine.submit([dict(name='a',handler='bad',max_attempts=1)],'bad')
            assert worker(engine,{'bad':lambda payload,parents:result})
            assert engine.snapshot(wid)[0]['state']=='failed'
