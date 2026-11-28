from fastapi.testclient import TestClient
from nileflow.api import create_app

def test_api(tmp_path):
    c=TestClient(create_app(tmp_path/'api.db'))
    r=c.post('/workflows',json={'idempotency_key':'one','tasks':[{'name':'a','handler':'x'}]})
    assert r.status_code==201
    wid=r.json()['id']
    assert c.get('/workflows/'+wid).json()['tasks'][0]['state']=='pending'
    assert c.post('/workflows/'+wid+'/cancel').json()['cancelled']==1
    assert c.get('/workflows/missing').status_code==404
    assert c.post('/workflows',json={'idempotency_key':'bad','tasks':[{'name':'a'}]}).status_code==422
