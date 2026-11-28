import pytest
from nileflow.engine import Engine


def test_submit_rolls_back_partial_inserts(tmp_path,monkeypatch):
    e=Engine(tmp_path/'rollback.db');original=e._event;calls=[0]
    def broken(*args,**kw):
        calls[0]+=1
        if calls[0]==2:raise RuntimeError('simulated persistence failure')
        return original(*args,**kw)
    monkeypatch.setattr(e,'_event',broken)
    spec=[dict(name='a',handler='x'),dict(name='b',handler='x')]
    with pytest.raises(RuntimeError):e.submit(spec,'transaction')
    assert sum(e.metrics()['tasks'].values())==0
    assert e.metrics()['events']=={}
    monkeypatch.setattr(e,'_event',original)
    wid=e.submit(spec,'transaction');assert len(e.snapshot(wid))==2


def test_complete_rolls_back_state_when_event_write_fails(tmp_path,monkeypatch):
    e=Engine(tmp_path/'complete.db');wid=e.submit([dict(name='a',handler='x')],'a');t=e.claim()
    def broken(*a,**kw):raise RuntimeError('simulated event failure')
    monkeypatch.setattr(e,'_event',broken)
    with pytest.raises(RuntimeError):e.complete(t['id'],t['lease_token'],1)
    assert e.snapshot(wid)[0]['state']=='running'
    assert [r['type'] for r in e.events(wid)]==['submitted','claimed']


@pytest.mark.parametrize('value',[float('nan'),float('inf'),float('-inf'),0,-1])
def test_invalid_lease_cannot_claim(tmp_path,value):
    e=Engine(tmp_path/'finite.db')
    with pytest.raises(ValueError):e.claim(value)


def test_oversized_submission_is_rejected_without_rows(tmp_path):
    e=Engine(tmp_path/'large.db')
    with pytest.raises(ValueError):e.submit([dict(name='a',handler='x',payload='x'*1_000_001)],'large')
    assert sum(e.metrics()['tasks'].values())==0

@pytest.mark.parametrize('value',[float('nan'),float('inf'),-1])
def test_invalid_backoff_does_not_change_ownership(tmp_path,value):
    e=Engine(tmp_path/'backoff.db');wid=e.submit([dict(name='a',handler='x')],'b');t=e.claim()
    with pytest.raises(ValueError):e.fail(t['id'],t['lease_token'],'bad',value)
    assert e.snapshot(wid)[0]['state']=='running'


def test_oversized_result_keeps_lease_recoverable(tmp_path):
    e=Engine(tmp_path/'result.db');wid=e.submit([dict(name='a',handler='x')],'r');t=e.claim()
    with pytest.raises(ValueError):e.complete(t['id'],t['lease_token'],'x'*1_000_001)
    assert e.snapshot(wid)[0]['state']=='running'
    e.complete(t['id'],t['lease_token'],'small')
    assert e.snapshot(wid)[0]['result']=='small'
