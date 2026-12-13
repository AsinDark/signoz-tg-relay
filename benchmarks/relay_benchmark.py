"""Run PYTHONPATH=. python benchmarks/relay_benchmark.py from either release.
Discrete-event clock; mock network, no real Telegram. Timeout failures injected explicitly.
"""
import asyncio, tempfile, random, json, math, heapq, itertools, logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import httpx
from app import main

async def run(name, users=2, count=119, probability=0, failure_time=.2, outage=0, rate=False):
    rng=random.Random(42); clock=1700000000.; start=clock
    delivered=[]; failures=0; calls=0; sleepers=[]; seq=itertools.count()
    async def sleep(seconds):
        f=asyncio.get_running_loop().create_future()
        heapq.heappush(sleepers,(clock+seconds,next(seq),f)); await f
    async def handler(request):
        nonlocal calls, failures
        calls+=1; data=json.loads(request.content)
        fail=clock-start<outage or rng.random()<probability
        if fail:
            failures+=1; await sleep(min(failure_time,15) if modern else failure_time)
            if rate: return httpx.Response(429,json={'ok':False,'error_code':429,'parameters':{'retry_after':5}})
            if failure_time>=45: raise httpx.ReadTimeout('simulated',request=request)
            raise httpx.ConnectError('simulated',request=request)
        await sleep(.5); delivered.append((data['chat_id'],data['text'],clock-start))
        return httpx.Response(200,json={'ok':True,'result':{}})
    with tempfile.TemporaryDirectory() as d:
        r=main.Relay({'db_path':str(Path(d)/'db')},'fake','fake')
        modern=hasattr(r,'delivery_client')
        client=r.delivery_client if modern else r.client
        await client.aclose(); mock=httpx.AsyncClient(transport=httpx.MockTransport(handler))
        if modern: r.delivery_client=mock
        else: r.client=mock
        with patch.object(main,'time',SimpleNamespace(time=lambda:clock)),patch.object(main,'asyncio',SimpleNamespace(sleep=sleep,wait_for=asyncio.wait_for)):
            if modern: main.random.seed(42)
            with r.db:
                for uid in range(1,users+1):
                    r.db.execute('INSERT INTO users(id) VALUES(?)',(uid,)); r.db.execute('INSERT INTO subscriptions VALUES(?,?)',(uid,'high'))
            alerts=[{'labels':{'severity':'high','alertname':f'Alert-{i:04d}'},'status':'firing'} for i in range(count)]
            assert r.ingest({'alerts':alerts})==users*count
            tasks=[asyncio.create_task(r.delivery()) for _ in range(3 if modern else 1)]
            try:
                while True:
                    for _ in range(12): await asyncio.sleep(0)
                    for t in tasks:
                        if t.done(): t.result()
                    if len(delivered)==users*count: break
                    if not sleepers or clock-start>86400*3: raise RuntimeError('virtual deadline or deadlock')
                    clock=sleepers[0][0]
                    while sleepers and sleepers[0][0]<=clock:
                        _,_,f=heapq.heappop(sleepers)
                        if not f.done(): f.set_result(None)
            finally:
                for t in tasks: t.cancel()
                await asyncio.gather(*tasks,return_exceptions=True)
            rows=r.db.execute('SELECT status,count(*) FROM outbox GROUP BY status').fetchall()
            assert [(x[0],x[1]) for x in rows]==[('sent',users*count)]
            for uid in range(1,users+1):
                texts=[x[1] for x in delivered if x[0]==uid]
                assert len(texts)==count and all(f'Alert-{i:04d}' in text for i,text in enumerate(texts))
            times=[x[2] for x in delivered]
            result=dict(scenario=name,messages=len(times),attempts=calls,failures=failures,elapsed_s=round(max(times),1),p95_s=round(sorted(times)[math.ceil(.95*len(times))-1],1),fifo=True)
        await r.client.aclose()
        if modern: await r.delivery_client.aclose()
        r.db.close()
    return result
async def main_run():
    for args in [('normal',),('connection',2,119,.63,.2),('timeout',2,119,.63,45),('outage',2,119,0,45,600),('429',2,119,.2,.2,0,True),('high_load',10,100)]:
        print(json.dumps(await run(*args)),flush=True)
if __name__=='__main__':
    logging.getLogger('relay').setLevel(logging.ERROR)
    asyncio.run(main_run())
