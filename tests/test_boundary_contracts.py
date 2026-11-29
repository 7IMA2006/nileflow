import asyncio
import pytest
from fastapi.testclient import TestClient
from nileflow.api import create_app,BodyLimit
from nileflow.engine import Engine


@pytest.mark.parametrize('value',[True,0,-1,float('inf'),float('nan'),10**1000,86401])
def test_lease_numeric_contract(tmp_path,value):
    e=Engine(tmp_path/'e.db')
    with pytest.raises(ValueError):e.claim(value)
    with pytest.raises(ValueError):e.heartbeat('x','y',value)


def test_backoff_numeric_and_unknown_task_fields(tmp_path):
    e=Engine(tmp_path/'e.db')
    for value in [True,-1,float('nan'),10**1000,3601]:
        with pytest.raises(ValueError):e.fail('x','y','bad',value)
    with pytest.raises(ValueError,match='unexpected'):e.submit([dict(name='a',handler='h',max_atempts=1)],'k')


def test_large_raw_and_extra_submission_rejected(tmp_path,monkeypatch):
    monkeypatch.setenv('NILEFLOW_API_KEY','key')
    c=TestClient(create_app(tmp_path/'api.db'),headers={'X-API-Key':'key'})
    assert c.post('/workflows',content=b'x'*1_050_001).status_code==413
    assert c.post('/workflows',json=dict(idempotency_key='k',tasks=[dict(name='a',handler='h')],extra=1)).status_code==422


def test_unicode_auth_configuration_no_server_error(tmp_path,monkeypatch):
    monkeypatch.setenv('NILEFLOW_API_KEY','non-ascii-\u00e9')
    c=TestClient(create_app(tmp_path/'api.db'))
    assert c.get('/metrics',headers={'X-API-Key':'ascii'}).status_code==401


def test_chunked_limit_does_not_invoke_app():
    async def scenario():
        sent=[];called=[]
        messages=iter([dict(type='http.request',body=b'123',more_body=True),dict(type='http.request',body=b'456',more_body=False)])
        async def receive():return next(messages)
        async def send(m):sent.append(m)
        async def app(*args):called.append(True)
        await BodyLimit(app,5)(dict(type='http'),receive,send)
        assert not called and sent[0]['status']==413
    asyncio.run(scenario())
