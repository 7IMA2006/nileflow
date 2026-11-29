from pathlib import Path
import sqlite3
import pytest
from nileflow.backup import backup
from nileflow.engine import Engine,LostLease


def test_online_backup_restores_committed_workflow(tmp_path):
    source=tmp_path/'live.db';e=Engine(source,clock=lambda:100)
    wid=e.submit([dict(name='a',handler='x')],'backup');old=e.claim(10)
    dest=backup(source,tmp_path/'snap.db')
    assert dest.stat().st_mode&0o777==0o600
    restored=Engine(dest,clock=lambda:111)
    fresh=restored.claim()
    assert fresh['attempt']==2
    with pytest.raises(LostLease):restored.complete(old['id'],old['lease_token'],1)
    restored.complete(fresh['id'],fresh['lease_token'],2)
    assert restored.snapshot(wid)[0]['state']=='succeeded'
    # Restored database is independent; live original did not change.
    assert e.snapshot(wid)[0]['state']=='running'


def test_backup_does_not_overwrite_or_create_missing_source(tmp_path):
    e=Engine(tmp_path/'source.db');dest=tmp_path/'existing';dest.write_text('keep')
    with pytest.raises(FileExistsError):backup(e.path,dest)
    assert dest.read_text()=='keep'
    missing=tmp_path/'missing.db'
    with pytest.raises(FileNotFoundError):backup(missing,tmp_path/'new.db')
    assert not missing.exists()
    with pytest.raises(ValueError):backup(e.path,e.path)


def test_busy_source_deadline_cleans_incomplete_copy(tmp_path):
    import time
    source=tmp_path/'locked.db';Engine(source)
    locker=sqlite3.connect(source)
    locker.execute('PRAGMA journal_mode=DELETE');locker.execute('BEGIN EXCLUSIVE')
    destination=tmp_path/'copy.db';start=time.monotonic()
    try:
        with pytest.raises(TimeoutError):backup(source,destination,max_seconds=.1)
        assert time.monotonic()-start<2
        assert not destination.exists()
    finally:
        locker.rollback();locker.close()
    # Cleanup allows an explicit fresh attempt, rather than treating partial as complete.
    assert backup(source,destination,max_seconds=5).is_file()


@pytest.mark.parametrize('value',[0,-1,float('nan'),float('inf'),True])
def test_invalid_backup_deadline_has_no_destination(tmp_path,value):
    destination=tmp_path/'copy.db'
    with pytest.raises(ValueError):backup(tmp_path/'missing',destination,max_seconds=value)
    assert not destination.exists()
