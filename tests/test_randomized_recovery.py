"""Seeded randomized scenarios, no external property-testing dependency."""
import random
import pytest
from nileflow.engine import Engine,LostLease

@pytest.mark.parametrize('seed',range(10))
def test_seeded_dag_fail_recover_invariants(tmp_path,seed):
    rng=random.Random(seed);clock=[1.0]
    e=Engine(tmp_path/'random.db',clock=lambda:clock[0])
    spec=[]
    for i in range(15):
        parents=[str(j) for j in range(i) if rng.random()<.12]
        spec.append(dict(name=str(i),handler='x',depends_on=parents,max_attempts=3))
    wid=e.submit(spec,str(seed));stale=[]
    for _ in range(150):
        task=e.claim(2)
        if not task:break
        states={t['name']:t['state'] for t in e.snapshot(wid)}
        assert all(states[p]=='succeeded' for p in spec[int(task['name'])]['depends_on'])
        action=rng.choice(['complete','fail','expire'])
        if action=='complete':e.complete(task['id'],task['lease_token'],task['name'])
        elif action=='fail':e.fail(task['id'],task['lease_token'],'simulated',backoff_seconds=0)
        else:
            stale.append(task);clock[0]+=3
    final=e.snapshot(wid)
    assert all(t['state'] in ['succeeded','failed','cancelled'] for t in final)
    assert all(t['attempt']<=3 for t in final)
    for old in stale:
        with pytest.raises(LostLease):e.complete(old['id'],old['lease_token'],'late')
    events=e.events(wid)
    assert [t['seq'] for t in events]==sorted({t['seq'] for t in events})
    for t in final:
        assert sum(x['type']=='succeeded' for x in events if x['task_id']==t['id'])<=1
