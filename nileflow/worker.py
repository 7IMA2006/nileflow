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


def run_with_heartbeat(engine,handlers,lease_seconds=30):
    """One synchronous handler plus a renewing thread. Cannot stop side effects."""
    import json
    import threading
    if lease_seconds<=0:raise ValueError('lease_seconds must be positive')
    task=engine.claim(lease_seconds)
    if task is None:return False
    stop=threading.Event();lost=threading.Event()
    def renew():
        while not stop.wait(lease_seconds/3):
            try:engine.heartbeat(task['id'],task['lease_token'],lease_seconds)
            except Exception:
                lost.set();return
    thread=threading.Thread(target=renew,daemon=True);thread.start()
    try:
        result=handlers[task['handler']](task['payload'],task['parents'])
        json.dumps(result,allow_nan=False)
        if not lost.is_set():
            try:engine.complete(task['id'],task['lease_token'],result)
            except LostLease:pass
    except Exception as error:
        if not lost.is_set():
            try:engine.fail(task['id'],task['lease_token'],str(error))
            except LostLease:pass
    finally:
        stop.set();thread.join()
    return True
