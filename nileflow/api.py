"""Loopback-only demo API. Add authentication before exposing to a network."""
import os
import secrets
from fastapi import FastAPI,HTTPException,Depends,Header
from pydantic import BaseModel,Field,ConfigDict
from fastapi.responses import PlainTextResponse
from nileflow.engine import Engine

class BodyLimit:
    """Bound actual request bytes before JSON parsing, including chunked input.

    Buffers up to the cap. This is a local memory bound, not a network timeout
    or reverse-proxy replacement. No Content-Length trust is required.
    """
    def __init__(self,app,limit):self.app=app;self.limit=limit
    async def __call__(self,scope,receive,send):
        if scope['type']!='http':return await self.app(scope,receive,send)
        chunks=[];size=0
        while True:
            message=await receive()
            if message['type']=='http.disconnect':return
            if message['type']!='http.request':continue
            body=message.get('body',b'');size+=len(body)
            if size>self.limit:
                await send(dict(type='http.response.start',status=413,headers=[(b'content-type',b'text/plain')]))
                await send(dict(type='http.response.body',body=b'request body exceeds local byte limit'))
                return
            chunks.append(body)
            if not message.get('more_body',False):break
        delivered=False
        async def replay():
            nonlocal delivered
            if not delivered:
                delivered=True
                return dict(type='http.request',body=b''.join(chunks),more_body=False)
            return await receive()
        await self.app(scope,replay,send)

def create_app(path=None):
    engine=Engine(path or os.environ.get('NILEFLOW_DB','nileflow.db'))
    app=FastAPI(title='NileFlow local scheduler',version='0.2.0')
    def authorize(x_api_key: str | None = Header(default=None)):
        expected=os.environ.get('NILEFLOW_API_KEY','')
        if not expected:raise HTTPException(503,'Set NILEFLOW_API_KEY to enable API access')
        if not x_api_key or not secrets.compare_digest(x_api_key.encode('utf-8'),expected.encode('utf-8')):raise HTTPException(401,'Invalid API key')
    app.router.dependencies.append(Depends(authorize))
    app.add_middleware(BodyLimit,limit=1_050_000)
    class Submission(BaseModel):
        model_config=ConfigDict(extra='forbid')
        idempotency_key: str=Field(min_length=1,max_length=200)
        tasks: list[dict]=Field(min_length=1,max_length=1000)
    @app.post('/workflows',status_code=201)
    def submit(body:Submission):
        try: return {'id':engine.submit(body.tasks,body.idempotency_key)}
        except (ValueError,KeyError,TypeError,RecursionError) as e: raise HTTPException(422,str(e))
    @app.get('/workflows/{wid}')
    def status(wid:str):
        try: return {'tasks':engine.snapshot(wid)}
        except KeyError: raise HTTPException(404,'workflow not found')
    @app.get('/workflows/{wid}/events')
    def events(wid:str): return {'events':engine.events(wid)}
    @app.post('/workflows/{wid}/cancel')
    def cancel(wid:str): return {'cancelled':engine.cancel(wid)}
    @app.get('/metrics',response_class=PlainTextResponse)
    def metrics():
        m=engine.metrics()
        lines=['# TYPE nileflow_tasks gauge']
        for state,count in m['tasks'].items():lines.append(f'nileflow_tasks{{state="{state}"}} {count}')
        for key in ['ready','expired_leases','retry_attempts']:
            lines.extend([f'# TYPE nileflow_{key} gauge',f'nileflow_{key} {m[key]}'])
        return '\n'.join(lines)+'\n'
    return app
