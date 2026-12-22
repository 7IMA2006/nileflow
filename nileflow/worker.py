"""Only locally registered handlers can execute. Payloads are JSON, never code."""
from nileflow.engine import LostLease, encode_result

def run_once(engine,handlers,lease_seconds=30):
    task=engine.claim(lease_seconds)
    if task is None: return False
    try:
        handler=handlers[task['handler']]
        result=handler(task['payload'],task['parents'])
        encode_result(result)
    except Exception as error:
        try: engine.fail(task['id'],task['lease_token'],str(error))
        except LostLease: pass
    else:
        try: engine.complete(task['id'],task['lease_token'],result)
        except LostLease: pass
    return True


def run_with_heartbeat(engine,handlers,lease_seconds=30):
    """One synchronous handler plus a renewing thread. Cannot stop side effects."""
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
        encode_result(result)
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


def main(argv=None) -> int:
    """Run a worker process: claim tasks from the shared database until stopped.

        python -m nileflow.worker --db nileflow.db --lease-seconds 30
        python -m nileflow.worker --db nileflow.db --once      # one task, then exit

    Each claimed task runs under a renewing lease, so a worker that is killed
    mid-task loses the lease and the task is retried by another worker.
    """
    import argparse
    import logging
    import os
    import sys
    import time

    from .engine import Engine
    from .handlers import all_handlers
    from .logging_setup import worker_logger

    parser = argparse.ArgumentParser(description="NileFlow worker process")
    parser.add_argument("--db", default=os.environ.get("NILEFLOW_DB", "nileflow.db"))
    parser.add_argument("--lease-seconds", type=float, default=30)
    parser.add_argument("--poll", type=float, default=1.0)
    parser.add_argument("--once", action="store_true", help="process at most one task, then exit")
    args = parser.parse_args(argv)

    log = worker_logger(os.getpid())
    engine = Engine(args.db)
    handlers = all_handlers()
    log.info("worker started", extra={"db": args.db, "handlers": sorted(handlers), "lease_seconds": args.lease_seconds})
    processed = 0
    try:
        while True:
            worked = run_with_heartbeat(engine, handlers, lease_seconds=args.lease_seconds)
            if worked:
                processed += 1
                if args.once:
                    break
            elif args.once:
                break
            else:
                time.sleep(args.poll)
    except KeyboardInterrupt:
        log.info("worker stopping", extra={"processed": processed})
        return 0
    log.info("worker exiting", extra={"processed": processed})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
