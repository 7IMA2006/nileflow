"""Loopback-only demo API. Add authentication before exposing to a network."""
import os
import secrets
from fastapi import FastAPI,HTTPException,Depends,Header
from pydantic import BaseModel,Field
from fastapi.responses import PlainTextResponse
from nileflow.engine import Engine

def create_app(path=None):
    engine=Engine(path or os.environ.get('NILEFLOW_DB','nileflow.db'))
    app=FastAPI(title='NileFlow local scheduler',version='0.1.0')
    def authorize(x_api_key: str | None = Header(default=None)):
        expected=os.environ.get('NILEFLOW_API_KEY','')
        if not expected:raise HTTPException(503,'Set NILEFLOW_API_KEY to enable API access')
        if not x_api_key or not secrets.compare_digest(x_api_key,expected):raise HTTPException(401,'Invalid API key')
    app.router.dependencies.append(Depends(authorize))
    class Submission(BaseModel):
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
