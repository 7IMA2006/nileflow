"""Only locally registered handlers can execute. Payloads are JSON, never code."""
from nileflow.engine import LostLease

def run_once(engine,handlers,lease_seconds=30):
    task=engine.claim(lease_seconds)
    if task is None: return False
    try:
        handler=handlers[task['handler']]
        result=handler(task['payload'],task['parents'])
        import json
        json.dumps(result,allow_nan=False)
    except Exception as error:
        try: engine.fail(task['id'],task['lease_token'],str(error))
        except LostLease: pass
    else:
        try: engine.complete(task['id'],task['lease_token'],result)
        except LostLease: pass
    return True
