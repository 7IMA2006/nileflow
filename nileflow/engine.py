"""Durable SQLite DAG scheduler. At-least-once execution, fenced state writes."""
from __future__ import annotations
import hashlib
import math
import json
import sqlite3
import time
import uuid
from contextlib import contextmanager, closing
from pathlib import Path

SCHEMA = '''
CREATE TABLE IF NOT EXISTS workflows(
 id TEXT PRIMARY KEY, idempotency_key TEXT UNIQUE NOT NULL,
 digest TEXT NOT NULL, created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS tasks(
 id TEXT PRIMARY KEY, workflow_id TEXT NOT NULL REFERENCES workflows(id),
 name TEXT NOT NULL, handler TEXT NOT NULL, payload TEXT NOT NULL,
 state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','running','succeeded','failed','cancelled')),
 attempt INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
 available_at REAL NOT NULL, lease_until REAL, lease_token TEXT,
 result TEXT, error TEXT, UNIQUE(workflow_id,name));
CREATE TABLE IF NOT EXISTS dependencies(
 task_id TEXT NOT NULL REFERENCES tasks(id), parent_id TEXT NOT NULL REFERENCES tasks(id),
 PRIMARY KEY(task_id,parent_id));
CREATE TABLE IF NOT EXISTS events(
 seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT, type TEXT NOT NULL,
 at REAL NOT NULL, detail TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS task_ready ON tasks(state,available_at);
'''

def encode_result(result):
    encoded=json.dumps(result,allow_nan=False)
    if len(encoded.encode())>1_000_000:raise ValueError('result JSON exceeds 1 MB')
    return encoded


class LostLease(RuntimeError):
    """The owner no longer has permission to publish this attempt's result."""

class Engine:
    def __init__(self, path='nileflow.db', *, clock=time.time):
        self.path = str(path)
        self.clock = clock
        if self.path == ':memory:':
            raise ValueError('Use a file-backed database; connections are per operation')
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as c:
            c.execute('PRAGMA journal_mode=WAL')
            c.executescript(SCHEMA)

    def _connect(self):
        c = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        c.row_factory = sqlite3.Row
        c.execute('PRAGMA foreign_keys=ON')
        c.execute('PRAGMA busy_timeout=15000')
        return c

    @contextmanager
    def _transaction(self):
        c = self._connect()
        try:
            c.execute('BEGIN IMMEDIATE')
            yield c
            c.execute('COMMIT')
        except BaseException:
            if c.in_transaction: c.execute('ROLLBACK')
            raise
        finally:
            c.close()

    def _event(self, c, task_id, kind, detail=None):
        c.execute('INSERT INTO events(task_id,type,at,detail) VALUES(?,?,?,?)',
                  (task_id,kind,self.clock(),json.dumps(detail or {})))

    @staticmethod
    def validate(spec):
        if not isinstance(spec,list) or not spec or len(spec)>1000:
            raise ValueError('tasks must contain 1..1000 entries')
        if any(not isinstance(t,dict) or 'name' not in t for t in spec):
            raise ValueError('each task must be an object with a name')
        names=[t['name'] for t in spec]
        if any(not isinstance(n,str) or not n or len(n)>200 for n in names) or len(set(names))!=len(names):
            raise ValueError('task names must be nonempty and unique')
        graph={t['name']:t.get('depends_on',[]) for t in spec}
        for t in spec:
            if set(t)-{'name','handler','payload','max_attempts','depends_on'}:raise ValueError('unexpected task fields')
            deps=graph[t['name']]
            if not isinstance(deps,list) or any(not isinstance(p,str) for p in deps):
                raise ValueError('depends_on must be a list of names')
            if not isinstance(t.get('handler'),str) or not t['handler'] or len(t['handler'])>200:
                raise ValueError('handler is required')
            if type(t.get('max_attempts',3)) is not int or not 1<=t.get('max_attempts',3)<=100:
                raise ValueError('max_attempts must be 1..100')
            if any(p not in graph for p in graph[t['name']]):
                raise ValueError('unknown dependency')
        # Iterative topological traversal supports the full 1000-task limit.
        remaining={n:len(set(parents)) for n,parents in graph.items()}
        children={n:[] for n in graph}
        for n,parents in graph.items():
            for parent in set(parents): children[parent].append(n)
        ready=[n for n in graph if remaining[n]==0];count=0
        while ready:
            n=ready.pop();count+=1
            for child in children[n]:
                remaining[child]-=1
                if remaining[child]==0:ready.append(child)
        if count!=len(graph):raise ValueError('dependency cycle')

    def submit(self, tasks, idempotency_key):
        self.validate(tasks)
        if not isinstance(idempotency_key,str) or not idempotency_key.strip() or len(idempotency_key)>200:
            raise ValueError('nonempty idempotency key required')
        encoded=json.dumps(tasks,sort_keys=True,separators=(',',':'),allow_nan=False)
        if len(encoded.encode())>1_000_000:raise ValueError('workflow JSON exceeds 1 MB')
        digest=hashlib.sha256(encoded.encode()).hexdigest()
        with self._transaction() as c:
            old=c.execute('SELECT id,digest FROM workflows WHERE idempotency_key=?',(idempotency_key,)).fetchone()
            if old:
                if old['digest']!=digest: raise ValueError('idempotency key reused with different workflow')
                return old['id']
            wid=str(uuid.uuid4()); ids={t['name']:str(uuid.uuid4()) for t in tasks}
            c.execute('INSERT INTO workflows VALUES(?,?,?,?)',(wid,idempotency_key,digest,self.clock()))
            for t in tasks:
                c.execute('INSERT INTO tasks(id,workflow_id,name,handler,payload,max_attempts,available_at) VALUES(?,?,?,?,?,?,?)',
                          (ids[t['name']],wid,t['name'],t['handler'],json.dumps(t.get('payload',{})),t.get('max_attempts',3),self.clock()))
                self._event(c,ids[t['name']],'submitted')
            for t in tasks:
                for parent in set(t.get('depends_on',[])):
                    c.execute('INSERT INTO dependencies VALUES(?,?)',(ids[t['name']],ids[parent]))
            return wid

    def _reconcile(self,c):
        now=self.clock()
        expired=c.execute("SELECT * FROM tasks WHERE state='running' AND lease_until<=?",(now,)).fetchall()
        for t in expired:
            state='failed' if t['attempt']>=t['max_attempts'] else 'pending'
            c.execute('UPDATE tasks SET state=?,lease_token=NULL,lease_until=NULL,error=? WHERE id=?',
                      (state,'worker lease expired',t['id']))
            self._event(c,t['id'],'lease_expired',{'next_state':state})
        # Propagate blocked children transitively, including a chain of failures.
        while True:
            rows=c.execute("""SELECT DISTINCT t.id FROM tasks t JOIN dependencies d ON d.task_id=t.id
                JOIN tasks p ON p.id=d.parent_id WHERE t.state='pending' AND p.state IN ('failed','cancelled')""").fetchall()
            if not rows: break
            for t in rows:
                c.execute("UPDATE tasks SET state='cancelled',error='dependency did not succeed' WHERE id=?",(t['id'],))
                self._event(c,t['id'],'dependency_cancelled')

    def claim(self, lease_seconds=30):
        if type(lease_seconds) not in (int,float) or not 0<lease_seconds<=86400 or not math.isfinite(lease_seconds): raise ValueError('lease_seconds must be finite and positive')
        with self._transaction() as c:
            self._reconcile(c)
            t=c.execute("""SELECT * FROM tasks t WHERE state='pending' AND available_at<=?
                AND NOT EXISTS(SELECT 1 FROM dependencies d JOIN tasks p ON p.id=d.parent_id
                WHERE d.task_id=t.id AND p.state!='succeeded') ORDER BY available_at,t.rowid LIMIT 1""",(self.clock(),)).fetchone()
            if not t: return None
            token=str(uuid.uuid4()); deadline=self.clock()+lease_seconds
            c.execute("UPDATE tasks SET state='running',attempt=attempt+1,lease_token=?,lease_until=? WHERE id=?",(token,deadline,t['id']))
            self._event(c,t['id'],'claimed',{'attempt':t['attempt']+1})
            result=dict(t);result.update(state='running',attempt=t['attempt']+1,lease_token=token,lease_until=deadline)
            result['payload']=json.loads(t['payload'])
            result['parents']={p['name']:json.loads(p['result']) for p in c.execute('SELECT p.name,p.result FROM dependencies d JOIN tasks p ON p.id=d.parent_id WHERE d.task_id=?',(t['id'],))}
            return result

    def _owned(self,c,task_id,token):
        t=c.execute('SELECT * FROM tasks WHERE id=?',(task_id,)).fetchone()
        if not t or t['state']!='running' or t['lease_token']!=token or t['lease_until']<=self.clock():
            raise LostLease('lease expired or task is owned by another attempt')
        return t

    def heartbeat(self,task_id,token,lease_seconds=30):
        if type(lease_seconds) not in (int,float) or not 0<lease_seconds<=86400 or not math.isfinite(lease_seconds): raise ValueError('lease_seconds must be finite and positive')
        with self._transaction() as c:
            self._owned(c,task_id,token)
            c.execute('UPDATE tasks SET lease_until=? WHERE id=?',(self.clock()+lease_seconds,task_id))

    def complete(self,task_id,token,result):
        encoded=encode_result(result)
        with self._transaction() as c:
            self._owned(c,task_id,token)
            c.execute("UPDATE tasks SET state='succeeded',result=?,lease_until=NULL,lease_token=NULL,error=NULL WHERE id=?",(encoded,task_id))
            self._event(c,task_id,'succeeded')

    def fail(self,task_id,token,error,backoff_seconds=1):
        if type(backoff_seconds) not in (int,float) or not 0<=backoff_seconds<=3600 or not math.isfinite(backoff_seconds): raise ValueError('backoff must be finite and nonnegative')
        with self._transaction() as c:
            t=self._owned(c,task_id,token)
            final=t['attempt']>=t['max_attempts']
            delay=min(3600,backoff_seconds*2**(t['attempt']-1))
            c.execute('UPDATE tasks SET state=?,error=?,available_at=?,lease_until=NULL,lease_token=NULL WHERE id=?',
                      ('failed' if final else 'pending',str(error)[:2000],self.clock()+delay,task_id))
            self._event(c,task_id,'failed' if final else 'retry_scheduled',{'delay':delay})
            self._reconcile(c)

    def cancel(self,workflow_id):
        with self._transaction() as c:
            rows=c.execute("SELECT id FROM tasks WHERE workflow_id=? AND state IN ('pending','running')",(workflow_id,)).fetchall()
            for t in rows:
                c.execute("UPDATE tasks SET state='cancelled',lease_token=NULL,lease_until=NULL WHERE id=?",(t['id'],))
                self._event(c,t['id'],'cancelled')
            return len(rows)

    def snapshot(self,workflow_id):
        with self._transaction() as c:
            if not c.execute('SELECT 1 FROM workflows WHERE id=?',(workflow_id,)).fetchone(): raise KeyError(workflow_id)
            self._reconcile(c)
            rows=c.execute('SELECT id,name,handler,state,attempt,result,error FROM tasks WHERE workflow_id=? ORDER BY rowid',(workflow_id,)).fetchall()
            return [dict(t, result=json.loads(t['result']) if t['result'] else None) for t in rows]

    def events(self,workflow_id):
        with closing(self._connect()) as c:
            return [dict(t) for t in c.execute('SELECT e.* FROM events e JOIN tasks t ON t.id=e.task_id WHERE t.workflow_id=? ORDER BY seq',(workflow_id,))]

    def metrics(self):
        """Read-only consistent DB snapshot. Does not reconcile expired leases."""
        with closing(self._connect()) as c:
            c.execute('BEGIN')
            now=self.clock()
            states={s:0 for s in ['pending','running','succeeded','failed','cancelled']}
            states.update(dict(c.execute('SELECT state,count(*) FROM tasks GROUP BY state').fetchall()))
            ready=c.execute("""SELECT count(*) FROM tasks t WHERE state='pending' AND available_at<=?
                AND NOT EXISTS(SELECT 1 FROM dependencies d JOIN tasks p ON p.id=d.parent_id
                WHERE d.task_id=t.id AND p.state!='succeeded')""",(now,)).fetchone()[0]
            expired=c.execute("SELECT count(*) FROM tasks WHERE state='running' AND lease_until<=?",(now,)).fetchone()[0]
            retries=c.execute('SELECT coalesce(sum(case when attempt>1 then attempt-1 else 0 end),0) FROM tasks').fetchone()[0]
            events=dict(c.execute('SELECT type,count(*) FROM events GROUP BY type').fetchall())
            c.execute('COMMIT')
        return {'tasks':states,'ready':ready,'expired_leases':expired,'retry_attempts':retries,'events':events}
