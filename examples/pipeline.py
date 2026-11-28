"""A real three-stage fan-out/fan-in data job. No model or API key needed."""
import json,sys
from nileflow.engine import Engine
from nileflow.worker import run_once

def main(path='example.db'):
    engine=Engine(path)
    handlers={
      'extract':lambda payload,parents:payload['values'],
      'sum':lambda payload,parents:sum(parents['extract']),
      'count':lambda payload,parents:len(parents['extract']),
      'mean':lambda payload,parents:parents['sum']/parents['count'],
    }
    wid=engine.submit([
      {'name':'extract','handler':'extract','payload':{'values':[10,20,30,40]}},
      {'name':'sum','handler':'sum','depends_on':['extract']},
      {'name':'count','handler':'count','depends_on':['extract']},
      {'name':'mean','handler':'mean','depends_on':['sum','count']},
    ],'demo-pipeline-v1')
    while run_once(engine,handlers): pass
    print(json.dumps({'workflow':wid,'tasks':engine.snapshot(wid)},indent=2))
if __name__=='__main__': main(sys.argv[1] if len(sys.argv)>1 else 'example.db')
