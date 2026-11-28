from fastapi.testclient import TestClient
from nileflow.api import create_app

def test_api(tmp_path,monkeypatch):
    monkeypatch.setenv("NILEFLOW_API_KEY","test-only-key")
    c=TestClient(create_app(tmp_path/'api.db'),headers={'X-API-Key':'test-only-key'})
    r=c.post('/workflows',json={'idempotency_key':'one','tasks':[{'name':'a','handler':'x'}]})
    assert r.status_code==201
    wid=r.json()['id']
    assert c.get('/workflows/'+wid).json()['tasks'][0]['state']=='pending'
    assert c.post('/workflows/'+wid+'/cancel').json()['cancelled']==1
    assert c.get('/workflows/missing').status_code==404
    assert c.post('/workflows',json={'idempotency_key':'bad','tasks':[{'name':'a'}]}).status_code==422


def test_api_auth_fails_closed(tmp_path,monkeypatch):
    monkeypatch.delenv('NILEFLOW_API_KEY',raising=False)
    c=TestClient(create_app(tmp_path/'auth.db'))
    assert c.get('/workflows/unknown').status_code==503
    monkeypatch.setenv('NILEFLOW_API_KEY','test-key')
    assert c.get('/workflows/unknown').status_code==401
