"""Local online SQLite backup, excluding overwrite-by-default."""
import os
import sqlite3
import time
import math
from contextlib import closing
from pathlib import Path


def backup(source,destination,*,max_seconds=30):
    if type(max_seconds) not in (int,float) or not math.isfinite(max_seconds) or max_seconds<=0:
        raise ValueError('max_seconds must be finite and positive')
    deadline=time.monotonic()+max_seconds
    source=Path(source).resolve();destination=Path(destination).resolve()
    if source==destination:raise ValueError('source and destination must differ')
    if not source.is_file():raise FileNotFoundError(source)
    destination.parent.mkdir(parents=True,exist_ok=True)
    # Exclusive creation prevents clobbering another backup; mode protects payload data.
    fd=os.open(destination,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
    try:
        with closing(sqlite3.connect(source.as_uri()+'?mode=ro',uri=True,timeout=min(.1,max_seconds))) as src:
            with closing(sqlite3.connect(destination,timeout=min(.1,max_seconds))) as dest:
                def progress(status,remaining,total):
                    if time.monotonic()>=deadline:raise TimeoutError('Backup deadline exceeded; no complete backup published')
                src.backup(dest,pages=128,progress=progress,sleep=.05)
                check=dest.execute('PRAGMA integrity_check').fetchall()
                if check!=[('ok',)]:raise RuntimeError('backup integrity check failed')
    except BaseException:
        destination.unlink(missing_ok=True);raise
    return destination


if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser();p.add_argument('--source',required=True);p.add_argument('--destination',required=True);p.add_argument('--max-seconds',type=float,default=30)
    a=p.parse_args();print(backup(a.source,a.destination,max_seconds=a.max_seconds))
