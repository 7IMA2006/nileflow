"""Local online SQLite backup, excluding overwrite-by-default."""
import os
import sqlite3
from contextlib import closing
from pathlib import Path


def backup(source,destination):
    source=Path(source).resolve();destination=Path(destination).resolve()
    if source==destination:raise ValueError('source and destination must differ')
    if not source.is_file():raise FileNotFoundError(source)
    destination.parent.mkdir(parents=True,exist_ok=True)
    # Exclusive creation prevents clobbering another backup; mode protects payload data.
    fd=os.open(destination,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
    try:
        with closing(sqlite3.connect(source.as_uri()+'?mode=ro',uri=True)) as src:
            with closing(sqlite3.connect(destination)) as dest:
                src.backup(dest)
                check=dest.execute('PRAGMA integrity_check').fetchall()
                if check!=[('ok',)]:raise RuntimeError('backup integrity check failed')
    except BaseException:
        destination.unlink(missing_ok=True);raise
    return destination


if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser();p.add_argument('--source',required=True);p.add_argument('--destination',required=True)
    a=p.parse_args();print(backup(a.source,a.destination))
