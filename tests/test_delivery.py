import asyncio
import sqlite3
import time
import httpx
from app.main import Relay, TelegramError
from app.formatting import HTML_PREFIX

async def close(r):
    await r.client.aclose(); await r.delivery_client.aclose(); r.db.close()

def seed(r, users=2):
    with r.db:
        for uid in range(1,users+1):
            r.db.execute('INSERT INTO users(id) VALUES(?)',(uid,))
            for i in range(3): r.enqueue(uid,HTML_PREFIX+f'<b>{i}</b>')

async def until(predicate):
    async with asyncio.timeout(8):
        while not predicate(): await asyncio.sleep(.01)

async def stop(tasks):
    for t in tasks: t.cancel()
    await asyncio.gather(*tasks,return_exceptions=True)

def test_parallel_fifo_delay(tmp_path):
    async def run():
        r=Relay({'db_path':str(tmp_path/'db')},'fake','fake'); seed(r)
        with r.db: r.db.execute('UPDATE outbox SET created=created-600')
        active=set(); peak=0; delivered=[]
        async def api(method,data):
            nonlocal peak
            uid=data['chat_id']; assert uid not in active
            active.add(uid); peak=max(peak,len(active)); await asyncio.sleep(.15)
            active.remove(uid); delivered.append((uid,data['text']))
        r.api=api
        tasks=[asyncio.create_task(r.delivery()) for _ in range(3)]
        try:
            await until(lambda:len(delivered)==6)
            assert peak==2
            for uid in (1,2):
                assert [text.split('</b>')[0] for u,text in delivered if u==uid]==['<b>0','<b>1','<b>2']
            assert all('Delayed delivery' in text for _,text in delivered)
            assert r.db.execute('SELECT count(*) FROM outbox WHERE sent_at IS NOT NULL').fetchone()[0]==6
            assert 'Delayed delivery' not in r.db.execute('SELECT body FROM outbox LIMIT 1').fetchone()[0]
        finally: await stop(tasks); await close(r)
    asyncio.run(run())

def test_restart_pending(tmp_path):
    async def run():
        cfg={'db_path':str(tmp_path/'db')}; r=Relay(cfg,'fake','fake'); seed(r,1)
        entered=asyncio.Event()
        async def hang(*args): entered.set(); await asyncio.sleep(100)
        r.api=hang; tasks=[asyncio.create_task(r.delivery())]
        await entered.wait(); await stop(tasks)
        assert not r.inflight
        assert r.db.execute("SELECT count(*) FROM outbox WHERE status='pending'").fetchone()[0]==3
        await close(r); r=Relay(cfg,'fake','fake'); delivered=[]
        async def send(method,data): delivered.append(data['text'])
        r.api=send; tasks=[asyncio.create_task(r.delivery())]
        try: await until(lambda:len(delivered)==3)
        finally: await stop(tasks); await close(r)
        assert delivered==['<b>0</b>','<b>1</b>','<b>2</b>']
    asyncio.run(run())

def test_migration(tmp_path):
    path=tmp_path/'db'
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE outbox(id INTEGER PRIMARY KEY AUTOINCREMENT, uid INTEGER NOT NULL, body TEXT NOT NULL, created REAL NOT NULL, due REAL NOT NULL, attempts INTEGER DEFAULT 0, status TEXT DEFAULT 'pending')")
        db.execute("INSERT INTO outbox(uid,body,created,due,attempts) VALUES(1,'old',1,2,3)")
    r=Relay({'db_path':str(path)},'fake','fake')
    assert tuple(r.db.execute('SELECT body,attempts,sent_at FROM outbox').fetchone())==('old',3,None)
    asyncio.run(close(r))

def test_global_429(tmp_path):
    async def run():
        r=Relay({'db_path':str(tmp_path/'db')},'fake','fake'); seed(r)
        calls=[]
        async def api(method,data):
            calls.append(time.time())
            if len(calls)==1: raise TelegramError(429,1)
        r.api=api; tasks=[asyncio.create_task(r.delivery()) for _ in range(3)]
        try:
            await until(lambda:len(calls)>=2)
            assert calls[1]-calls[0]>=.99
        finally: await stop(tasks); await close(r)
    asyncio.run(run())

def test_actual_deadline(tmp_path,monkeypatch):
    from app import main
    async def run():
        r=Relay({'db_path':str(tmp_path/'db')},'fake','fake')
        async def handler(request): await asyncio.sleep(10)
        await r.delivery_client.aclose(); r.delivery_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))
        original=asyncio.wait_for
        async def shortened(coro,timeout):
            assert timeout==15
            return await original(coro,.02)
        monkeypatch.setattr(main.asyncio,'wait_for',shortened)
        try:
            try: await r.api('sendMessage',{})
            except TimeoutError: pass
            else: assert False,'deadline not enforced'
        finally: await close(r)
    asyncio.run(run())
