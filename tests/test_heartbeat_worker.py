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
