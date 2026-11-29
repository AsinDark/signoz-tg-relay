import asyncio
import pytest
from app.main import Relay

@pytest.fixture
def relay(tmp_path):
    r=Relay({'db_path':str(tmp_path/'test.db'),'access':{'admin_user_ids':[1]}},'test','secret')
    yield r
    asyncio.run(r.client.aclose()); r.db.close()

def command(r,uid,text):
    with r.db: r.command({'message':{'chat':{'type':'private','id':uid},'from':{'id':uid},'text':text}})

def test_unknown_and_dedup(relay):
    command(relay,1,'/subscribe warning')
    command(relay,2,'/subscribe critical')
    p={'alerts':[{'labels':{'severity':'major','alertname':'Test'},'status':'firing'}]}
    assert relay.ingest(p)==1
    assert relay.ingest(p)==0
    assert 'Unknown severity: major' in relay.db.execute('SELECT body FROM outbox ORDER BY id DESC').fetchone()[0]
    p['alerts'][0]['status']='resolved'
    assert relay.ingest(p)==1

def test_block(relay):
    command(relay,2,'/subscribe all')
    command(relay,1,'/block 2')
    assert relay.ingest({'alerts':[{'labels':{'severity':'critical'}}]})==0
    assert relay.db.execute("SELECT count(*) FROM outbox WHERE uid=2 AND status='pending'").fetchone()[0]==0

def test_persistence(relay):
    command(relay,2,'/subscribe critical')
    assert relay.ingest({'alerts':[{'labels':{'severity':'critical'}}]})==1
    import sqlite3
    path=relay.db.execute('PRAGMA database_list').fetchone()[2]
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT count(*) FROM outbox WHERE status='pending'").fetchone()[0]==2

def last(r):
    return r.db.execute('SELECT body FROM outbox ORDER BY id DESC').fetchone()[0]

def test_help_roles(relay):
    for cmd in ('/start','/help'):
        command(relay,1,cmd); assert '/users' in last(relay) and '/whoami' in last(relay)
        command(relay,2,cmd); assert '/users' not in last(relay) and '/whoami' in last(relay)
    command(relay,1,'/whoami'); assert 'Administrator' in last(relay)
    command(relay,2,'/whoami'); assert 'Role: User' in last(relay)

def test_config_validation(tmp_path):
    with pytest.raises(ValueError,match='list'):
        Relay({'db_path':str(tmp_path/'db'),'access':{'admin_user_ids':'123'}},'test','secret')

def test_format():
    from app.formatting import format_alert, HTML_PREFIX
    a={'labels':{'alertname':'A<&_TEST_ALERT','testalert':'true','ruleSource':'http://localhost:8080/alerts?x=1&y=2','ruleId':'abc'},'annotations':{'summary':'Value 21.280371','description':'Value 21.280371'}}
    b=format_alert(a,'high','resolved',False,'https://signoz.example')
    assert b.startswith(HTML_PREFIX) and 'RESOLVED' in b and 'A&lt;&amp;' in b and 'Test alert' in b
    assert b.count('21.28')==1 and 'https://signoz.example/alerts?tab=TriggeredAlerts&amp;limit=24' in b and 'localhost' not in b
    assert 'href=' not in format_alert(a,'high','firing',False,'')

def test_probe_filter():
    import logging
    from app.main import ProbeFilter
    for path,code,expected in [('/healthz',200,False),('/readyz',503,True),('/metrics',200,False),('/alerts',200,True)]:
        r=logging.LogRecord('uvicorn.access',20,'',0,'%s %s %s %s %s',('client','GET',path,'1.1',code),None)
        assert ProbeFilter().filter(r)==expected

def test_old_queue_and_html_delivery(relay):
    command(relay,1,'/subscribe high')
    relay.ingest({'alerts':[{'labels':{'severity':'high'}}]})
    calls=[]
    async def api(method,data):
        calls.append(data)
        return True
    relay.api=api
    async def run():
        task=asyncio.create_task(relay.delivery())
        for _ in range(100):
            if len(calls)==2: break
            await asyncio.sleep(.01)
        task.cancel()
        await asyncio.gather(task,return_exceptions=True)
    asyncio.run(run())
    assert len(calls)==2 and 'parse_mode' not in calls[0] and calls[1]['parse_mode']=='HTML'
    assert relay.db.execute("SELECT count(*) FROM outbox WHERE status='pending'").fetchone()[0]==0


def test_subscription_shortcuts_and_order(relay):
    command(relay,1,'/subscribe')
    assert '/subscribe_critical' in last(relay)
    command(relay,1,'/subscribe_all')
    for cmd in ('/subscriptions','/whoami','/users'):
        command(relay,1,cmd)
        assert 'critical, high, medium, low, warning' in last(relay)
    command(relay,1,'/unsubscribe_low')
    assert relay.levels(1)==['critical','high','medium','warning']
    command(relay,1,'/unsubscribe_all')
    assert relay.levels(1)==[]

def test_admin_invalid_id(relay):
    command(relay,1,'/block '+ '9'*100)
    assert '/users' in last(relay)

def test_real_rule_link_fallback():
    from app.formatting import format_alert
    for rid in ('TestResolveAlert','01a21d2e-bb23-7635-bfa2-51fb5c651f27'):
        body=format_alert({'labels':{'ruleId':rid,'ruleSource':'http://localhost:8080/alerts/overview?ruleId='+rid}},'high','firing',False,'https://signoz.example')
        assert 'https://signoz.example/alerts?tab=TriggeredAlerts&amp;limit=24' in body
        assert 'ruleId=' not in body
