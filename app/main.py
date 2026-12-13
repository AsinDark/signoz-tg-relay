import asyncio
import hashlib
import hmac
import json
import logging
import os
import sqlite3
import time
import random
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlsplit
from app.formatting import format_alert, HTML_PREFIX

import httpx
import yaml
from fastapi import FastAPI, Request, HTTPException, Response
from prometheus_client import Counter, Gauge, Histogram, generate_latest, CONTENT_TYPE_LATEST

logging.basicConfig(level=logging.INFO)
logging.getLogger('httpx').setLevel(logging.WARNING)  # URLs contain bot token
log = logging.getLogger('relay')
LEVELS = ('critical', 'high', 'medium', 'low', 'warning')
REQUESTS = Counter('relay_webhook_requests_total', 'Webhook requests', ['result'])
ALERTS = Counter('relay_alerts_received_total', 'Received alerts', ['severity','status'])
QUEUED = Counter('relay_notifications_queued_total', 'Queued messages')
PENDING = Gauge('relay_queue_pending', 'Outstanding messages including inflight')
INFLIGHT = Gauge('relay_queue_inflight', 'Active delivery attempts')
AGE = Gauge('relay_queue_oldest_age_seconds', 'Oldest pending message age')
SUBS = Gauge('relay_subscribers', 'Active subscribers')
API_UP = Gauge('relay_telegram_api_up', 'Last Telegram API request succeeded', ['method'])
API_REQUESTS = Counter('relay_telegram_requests_total', 'Telegram requests', ['method','result'])
ATTEMPTS = Counter('relay_delivery_attempts_total', 'Delivery attempts', ['result'])
DURATION = Histogram('relay_delivery_request_duration_seconds', 'Delivery request duration', buckets=(.1,.5,1,2,5,10,15,30,60))
DELAY = Histogram('relay_notification_delay_seconds', 'Queue to delivery delay', buckets=(1,5,15,30,60,120,300,600,1800,3600,14400,86400))
LAST = Gauge('relay_last_successful_delivery_timestamp_seconds', 'Last successful delivery')

def error_kind(exc):
    code = getattr(exc,'code',0)
    if code == 429: return 'rate_limited'
    if code in (400,403): return 'permanent_error'
    if isinstance(exc,(TimeoutError,httpx.TimeoutException)): return 'timeout'
    if isinstance(exc,httpx.TransportError): return 'connection_error'
    return 'temporary_error'

class ProbeFilter(logging.Filter):
    def filter(self, record):
        args = record.args
        return not (isinstance(args, tuple) and len(args) == 5 and
                    str(args[2]).split('?', 1)[0] in ('/healthz','/readyz','/metrics') and args[4] == 200)

logging.getLogger('uvicorn.access').addFilter(ProbeFilter())

COMMANDS = [('start','Register and show commands'),('help','Show commands'),
            ('subscribe','Subscribe to a severity'),('unsubscribe','Unsubscribe from a severity'),
            ('subscriptions','Show subscriptions'),('status','Check relay status'),('whoami','Show your ID and role')]
ADMIN_COMMANDS = [('users','List users'),('block','Block user by ID'),('unblock','Unblock user by ID')]

def ordered_levels(values):
    values = set(values)
    return [level for level in LEVELS if level in values]

def help_text(admin):
    text = ('Available commands\n\nSubscriptions\n'
            '/subscribe — Choose a severity\n/unsubscribe — Remove a severity\n'
            '/subscriptions — Show subscriptions\n\n'
            'Profile and service\n/start — Register\n/help — Show commands\n'
            '/whoami — Show your ID and role\n/status — Check relay status\n\n'
            'Examples\n/subscribe high\n/unsubscribe high\n\n'
            'Levels: '+', '.join(LEVELS)+', all')
    if admin:
        text += '\n\nAdministration\n/users — List users\n/block ID — Block user\n/unblock ID — Unblock user'
    return text

def ids(access, key):
    values = access.get(key, [])
    if not isinstance(values,list) or any(type(v) is not int or v <= 0 for v in values):
        raise ValueError(f'access.{key} must be a list of positive integer Telegram IDs')
    return set(values)

class TelegramError(Exception):
    def __init__(self, code, retry=0):
        self.code, self.retry = code, retry

class Relay:
    def __init__(self, config, token, bearer, proxy=None):
        self.config, self.token, self.bearer = config, token, bearer
        if not isinstance(config,dict): raise ValueError('config must be a mapping')
        access = config.get('access', {})
        if not isinstance(access,dict): raise ValueError('access must be a mapping')
        self.allowed = ids(access,'allowed_user_ids')
        self.admins = ids(access,'admin_user_ids')
        self.window = config.get('dedup_seconds',60)
        if type(self.window) is not int or self.window < 0: raise ValueError('dedup_seconds must be a nonnegative integer')
        receivers = config.get('receivers_without_resolved', [])
        if not isinstance(receivers, list) or any(not isinstance(x, str) or not x.strip() for x in receivers): raise ValueError('receivers_without_resolved must be a list of nonempty strings')
        self.receivers_without_resolved = set(receivers)
        self.signoz_url = config.get('signoz_url','')
        if not isinstance(self.signoz_url,str): raise ValueError('signoz_url must be a string')
        if self.signoz_url:
            u=urlsplit(self.signoz_url)
            if u.scheme not in ('http','https') or not u.hostname or u.username or u.password or u.query or u.fragment: raise ValueError('Invalid signoz_url')
        log.info('Configured administrators: %d',len(self.admins))
        path = config.get('db_path', '/data/relay.db')
        if not isinstance(path,str) or not path: raise ValueError('db_path must be a nonempty string')
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        # All DB operations are short, synchronous and contain no await; one event loop owns the connection.
        self.db = sqlite3.connect(path, timeout=5)
        self.db.row_factory = sqlite3.Row
        self.db.executescript('''PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, username TEXT, blocked INTEGER DEFAULT 0, unreachable INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS subscriptions(uid INTEGER REFERENCES users(id), severity TEXT, PRIMARY KEY(uid,severity));
        CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY AUTOINCREMENT, uid INTEGER NOT NULL, body TEXT NOT NULL, created REAL NOT NULL, due REAL NOT NULL, attempts INTEGER DEFAULT 0, status TEXT DEFAULT 'pending');
        CREATE INDEX IF NOT EXISTS queue_idx ON outbox(status,due,id);
        CREATE TABLE IF NOT EXISTS dedup(key TEXT PRIMARY KEY, seen REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY, value INTEGER NOT NULL);''')
        if 'sent_at' not in {r[1] for r in self.db.execute('PRAGMA table_info(outbox)')}:
            with self.db: self.db.execute('ALTER TABLE outbox ADD COLUMN sent_at REAL')
        self.db.execute('CREATE INDEX IF NOT EXISTS queue_uid_idx ON outbox(uid,status,id)')
        self.client = httpx.AsyncClient(proxy=proxy or None, trust_env=False, timeout=45)
        self.delivery_client = httpx.AsyncClient(proxy=proxy or None, trust_env=False, timeout=15)
        self.inflight = set()
        self.pause_until = self.next_send = 0
        self.last_warning = -1e20
        self.had_error = False
        self.delay_threshold = config.get('delayed_delivery_threshold_seconds',300)
        if type(self.delay_threshold) is not int or self.delay_threshold < 0: raise ValueError('invalid delayed_delivery_threshold_seconds')
        LAST.set(self.db.execute('SELECT coalesce(max(sent_at),0) FROM outbox').fetchone()[0])
        self.tasks = []

    def permitted(self, uid):
        return (not self.allowed or uid in self.allowed or uid in self.admins)

    def enqueue(self, uid, body):
        now = time.time()
        self.db.execute('INSERT INTO outbox(uid,body,created,due) VALUES(?,?,?,?)', (uid,body if body.startswith(HTML_PREFIX) else body[:3900],now,now))
        QUEUED.inc()

    def ingest(self, payload):
        now = time.time()
        count = 0
        with self.db:
            self.db.execute('DELETE FROM dedup WHERE seen < ?', (now-self.window,))
            for alert in payload['alerts']:
                labels = alert.get('labels', {})
                annotations = alert.get('annotations', {})
                status = alert.get('status', payload.get('status','firing'))
                raw = labels.get('severity')
                severity = str(raw or '').lower()
                unknown = severity not in LEVELS
                if unknown:
                    severity = 'warning'
                ALERTS.labels(severity,status).inc()
                key = hashlib.sha256(json.dumps([status,alert.get('fingerprint'),labels,alert.get('startsAt'),alert.get('endsAt') if status=='resolved' else None],sort_keys=True).encode()).hexdigest()
                if self.db.execute('SELECT 1 FROM dedup WHERE key=?',(key,)).fetchone():
                    continue
                self.db.execute('INSERT INTO dedup VALUES(?,?)',(key,now))
                if unknown:
                    log.warning('Unknown alert severity')
                body = format_alert(alert,severity,status,unknown,self.signoz_url, payload.get('receiver') in self.receivers_without_resolved, payload.get('commonAnnotations') if isinstance(payload.get('commonAnnotations'), dict) else None)
                for row in self.db.execute('SELECT u.id FROM users u JOIN subscriptions s ON u.id=s.uid WHERE u.blocked=0 AND u.unreachable=0 AND s.severity=?',(severity,)):
                    if self.permitted(row['id']):
                        self.enqueue(row['id'],body)
                        count += 1
        log.info("Webhook accepted alerts=%d queued=%d pending=%d",len(payload["alerts"]),count,self.db.execute("SELECT count(*) FROM outbox WHERE status='pending'").fetchone()[0])
        return count

    def levels(self, uid):
        return ordered_levels(r[0] for r in self.db.execute('SELECT severity FROM subscriptions WHERE uid=?',(uid,)))

    def command(self, update):
        msg = update.get('message', {})
        chat = msg.get('chat', {})
        uid = msg.get('from', {}).get('id')
        if chat.get('type') != 'private' or uid != chat.get('id') or not isinstance(uid,int) or not self.permitted(uid): return
        parts = (msg.get('text') or '').split()
        if not parts or not parts[0].startswith('/'): return
        cmd = parts[0].split('@')[0].lower()
        self.db.execute('INSERT INTO users(id,username) VALUES(?,?) ON CONFLICT(id) DO UPDATE SET username=excluded.username, unreachable=0',(uid,msg.get('from',{}).get('username','')))
        if self.db.execute('SELECT blocked FROM users WHERE id=?',(uid,)).fetchone()[0]: return
        arg = parts[1].lower() if len(parts)>1 else ''
        for action in ('/subscribe','/unsubscribe'):
            if cmd.startswith(action+'_'):
                cmd, arg = action, cmd[len(action)+1:]
                break
        if cmd in ('/subscribe','/unsubscribe') and arg in (*LEVELS,'all'):
            for level in LEVELS if arg=='all' else (arg,):
                if cmd=='/subscribe': self.db.execute('INSERT OR IGNORE INTO subscriptions VALUES(?,?)',(uid,level))
                else: self.db.execute('DELETE FROM subscriptions WHERE uid=? AND severity=?',(uid,level))
            reply = 'Subscriptions updated.\n\nSubscriptions: '+(', '.join(self.levels(uid)) or 'none')
        elif cmd in ('/subscribe','/unsubscribe'):
            action = 'Subscribe to' if cmd == '/subscribe' else 'Unsubscribe from'
            reply = action+' a severity:\n\n'+'\n'.join(f'{cmd}_{level}' for level in (*LEVELS,'all'))+'\n\nOr type '+cmd+' high.'
        elif cmd=='/subscriptions':
            reply = 'Subscriptions: '+(', '.join(self.levels(uid)) or 'none')
        elif cmd=='/whoami':
            levels=', '.join(self.levels(uid)) or 'none'
            reply=f'Telegram ID: {uid}\nRole: {"Administrator" if uid in self.admins else "User"}\nStatus: Active\nSubscriptions: {levels}'
        elif cmd=='/status': reply='Relay is running.'
        elif cmd=='/users' and uid in self.admins:
            lines=[]
            for r in self.db.execute('SELECT u.id,u.username,u.blocked,u.unreachable,group_concat(s.severity) AS levels FROM users u LEFT JOIN subscriptions s ON u.id=s.uid GROUP BY u.id'):
                levels = ", ".join(ordered_levels((r["levels"] or "").split(","))) or "none"
                lines.append(f'{r["id"]} @{r["username"]}: {levels}; blocked={r["blocked"]}; unreachable={r["unreachable"]}')
            reply='Users:\n'+'\n'.join(lines)
        elif cmd in ('/block','/unblock') and uid in self.admins and arg.isascii() and arg.isdigit() and len(arg)<=19 and 0<int(arg)<=9223372036854775807:
            target=int(arg)
            if target in self.admins and cmd=='/block': reply='Cannot block an administrator.'
            else:
                self.db.execute('INSERT OR IGNORE INTO users(id) VALUES(?)',(target,))
                self.db.execute('UPDATE users SET blocked=? WHERE id=?',(int(cmd=='/block'),target))
                if cmd=='/block': self.db.execute("UPDATE outbox SET status='cancelled' WHERE uid=? AND status='pending'",(target,))
                reply='User updated.'
        else: reply=help_text(uid in self.admins)
        while len(reply)>3900:
            cut=reply.rfind('\n',0,3900)
            if cut<=0: cut=3900
            self.enqueue(uid,reply[:cut]); reply=reply[cut:].lstrip('\n')
        self.enqueue(uid,reply)

    async def api(self, method, data):
        client = self.delivery_client if method == 'sendMessage' else self.client
        async def request():
            r=await client.post(f'https://api.telegram.org/bot{self.token}/{method}',json=data)
            if r.status_code == 429:
                try: retry = max(1,int(r.json().get('parameters',{}).get('retry_after',1)))
                except (ValueError,TypeError,AttributeError): retry=1
                raise TelegramError(429,retry)
            if r.status_code >= 500: raise TelegramError(r.status_code)
            obj=r.json()
            if not obj.get('ok'): raise TelegramError(obj.get('error_code',r.status_code),obj.get('parameters',{}).get('retry_after',0))
            return obj['result']
        try:
            result = await asyncio.wait_for(request(),15) if method == 'sendMessage' else await request()
        except Exception as exc:
            API_UP.labels(method).set(0); API_REQUESTS.labels(method,error_kind(exc)).inc()
            raise
        API_UP.labels(method).set(1); API_REQUESTS.labels(method,'success').inc()
        return result

    async def sync_commands(self):
        def commands(admin):
            return [{'command':k,'description':v} for k,v in COMMANDS+(ADMIN_COMMANDS if admin else [])]
        while True:
            try:
                await self.api('setMyCommands',{'commands':commands(False),'scope':{'type':'all_private_chats'}})
                # Remove old administrator menus on configuration changes.
                previous={int(r[0].split(':')[1]) for r in self.db.execute("SELECT key FROM state WHERE key LIKE 'admin_menu:%'")}
                for uid in previous-self.admins:
                    await self.api('deleteMyCommands',{'scope':{'type':'chat','chat_id':uid}})
                    with self.db: self.db.execute('DELETE FROM state WHERE key=?',(f'admin_menu:{uid}',))
                for uid in self.admins:
                    if not self.db.execute('SELECT 1 FROM users WHERE id=?',(uid,)).fetchone(): continue
                    await self.api('setMyCommands',{'commands':commands(True),'scope':{'type':'chat','chat_id':uid}})
                    with self.db: self.db.execute('INSERT OR REPLACE INTO state VALUES(?,1)',(f'admin_menu:{uid}',))
            except Exception:
                log.warning('Telegram command menu sync failed')
            else:
                await asyncio.sleep(3600); continue
            await asyncio.sleep(60)

    async def polling(self):
        while True:
            row=self.db.execute("SELECT value FROM state WHERE key='offset'").fetchone()
            try: updates=await self.api('getUpdates',{'offset':row[0] if row else 0,'timeout':30,'allowed_updates':['message']})
            except Exception:
                log.warning('Telegram polling failed'); await asyncio.sleep(5); continue
            for update in updates:
                with self.db:
                    self.command(update)
                    self.db.execute("INSERT OR REPLACE INTO state VALUES('offset',?)",(update['update_id']+1,))

    async def delivery(self):
        while True:
            now=time.time()
            if now < max(self.pause_until,self.next_send):
                await asyncio.sleep(min(.5,max(self.pause_until,self.next_send)-now)); continue
            rows=self.db.execute("SELECT o.* FROM outbox o WHERE o.status='pending' AND o.due<=? AND NOT EXISTS(SELECT 1 FROM outbox p WHERE p.uid=o.uid AND p.status='pending' AND p.id<o.id) ORDER BY o.id",(now,))
            row=next((r for r in rows if r['uid'] not in self.inflight),None)
            if not row: await asyncio.sleep(.5); continue
            uid=row['uid']; user=self.db.execute('SELECT blocked,unreachable FROM users WHERE id=?',(uid,)).fetchone()
            if not self.permitted(uid) or not user or user['blocked'] or user['unreachable']:
                with self.db: self.db.execute("UPDATE outbox SET status='cancelled' WHERE id=?",(row['id'],))
                continue
            self.inflight.add(uid); INFLIGHT.set(len(self.inflight))
            self.next_send=now+.05
            started=time.time()
            try:
                body=row['body']; html=body.startswith(HTML_PREFIX)
                text=body[len(HTML_PREFIX):] if html else body
                age=max(0,int(now-row['created']))
                if html and age>=self.delay_threshold:
                    stamp=datetime.fromtimestamp(row['created'],timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
                    text+=f'\n\n⚠️ Delayed delivery: {age//3600}h {age%3600//60}m\nQueued at: {stamp}'
                data={'chat_id':uid,'text':text}
                if html: data.update(parse_mode='HTML',link_preview_options={'is_disabled':True})
                await self.api('sendMessage',data)
            except Exception as exc:
                kind=error_kind(exc); ATTEMPTS.labels(kind).inc()
                code=getattr(exc,'code',0)
                with self.db:
                    if code in (400,403):
                        log.warning('Permanent delivery failure id=%s code=%s',row['id'],code)
                        self.db.execute("UPDATE outbox SET status='failed',attempts=attempts+1 WHERE id=? AND status='pending'",(row['id'],))
                        if code==403: self.db.execute('UPDATE users SET unreachable=1 WHERE id=?',(uid,))
                    else:
                        retry=max(0,getattr(exc,'retry',0) or 0)
                        delay=max(retry,min(60,2*2**min(row['attempts'],5))*random.uniform(.8,1))
                        self.db.execute("UPDATE outbox SET attempts=attempts+1,due=? WHERE id=? AND status='pending'",(time.time()+delay,row['id']))
                        if code==429: self.pause_until=max(self.pause_until,time.time()+max(1,retry))
                        self.had_error=True
                        if time.time()-self.last_warning>=30:
                            log.warning('Delivery retry id=%s attempt=%s error=%s retry_in=%.1fs',row['id'],row['attempts']+1,kind,delay)
                            self.last_warning=time.time()
            else:
                sent=time.time()
                with self.db: self.db.execute("UPDATE outbox SET status='sent',sent_at=? WHERE id=?",(sent,row['id']))
                ATTEMPTS.labels('success').inc(); LAST.set(sent); DELAY.observe(max(0,sent-row['created']))
                if self.had_error:
                    log.info('Delivery succeeded after errors'); self.had_error=False
            finally:
                DURATION.observe(max(0,time.time()-started)); self.inflight.discard(uid); INFLIGHT.set(len(self.inflight))

    async def queue_monitor(self):
        previous=0
        while True:
            now=time.time()
            with self.db:
                self.db.execute("DELETE FROM outbox WHERE status!='pending' AND coalesce(sent_at,created)<?",(now-7*86400,))
            n,old=self.db.execute("SELECT count(*),min(created) FROM outbox WHERE status='pending'").fetchone()
            if n: log.info('Queue pending=%d inflight=%d oldest_age=%.0fs',n,len(self.inflight),now-old)
            elif previous: log.info('Queue drained')
            previous=n
            await asyncio.sleep(30)

    def metrics(self):
        r=self.db.execute("SELECT count(*),min(created) FROM outbox WHERE status='pending'").fetchone()
        PENDING.set(r[0]); AGE.set(time.time()-r[1] if r[1] else 0)
        SUBS.set(sum(self.permitted(r[0]) for r in self.db.execute('SELECT DISTINCT u.id FROM users u JOIN subscriptions s ON u.id=s.uid WHERE u.blocked=0 AND u.unreachable=0')))


def create_app(relay=None):
    @asynccontextmanager
    async def lifespan(app):
        r=relay
        if r is None:
            with open(os.environ.get('CONFIG_PATH','/config/config.yaml')) as f: config=yaml.safe_load(f) or {}
            token=os.environ['TELEGRAM_BOT_TOKEN']; bearer=os.environ['WEBHOOK_BEARER_TOKEN']
            if not token or not bearer: raise ValueError('Empty secret')
            r=Relay(config,token,bearer,os.environ.get('TELEGRAM_PROXY_URL'))
        app.state.relay=r
        r.tasks=[asyncio.create_task(r.polling()),asyncio.create_task(r.sync_commands()),asyncio.create_task(r.queue_monitor())]+[asyncio.create_task(r.delivery()) for _ in range(3)]
        try: yield
        finally:
            for t in r.tasks: t.cancel()
            await asyncio.gather(*r.tasks,return_exceptions=True)
            await r.client.aclose(); await r.delivery_client.aclose(); r.db.close()
    app=FastAPI(lifespan=lifespan,docs_url=None,redoc_url=None,openapi_url=None)
    @app.post('/alerts')
    async def alerts(request:Request):
        r=request.app.state.relay
        if not hmac.compare_digest(request.headers.get('authorization','').encode(),('Bearer '+r.bearer).encode()):
            REQUESTS.labels('unauthorized').inc(); raise HTTPException(401)
        body=bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body)>2*1024*1024: raise HTTPException(413)
        try:
            p=json.loads(body)
            if not isinstance(p,dict) or not isinstance(p.get('alerts'),list): raise ValueError('alerts')
            for a in p['alerts']:
                if not isinstance(a,dict) or not isinstance(a.get('labels',{}),dict) or not isinstance(a.get('annotations',{}),dict): raise ValueError('alert')
                if a.get('status',p.get('status','firing')) not in ('firing','resolved'): raise ValueError('status')
        except (ValueError,KeyError,AssertionError,TypeError):
            REQUESTS.labels('invalid').inc(); raise HTTPException(400,'Invalid alert payload')
        try: n=r.ingest(p)
        except sqlite3.Error:
            REQUESTS.labels('storage_error').inc(); raise HTTPException(503,'Storage unavailable')
        REQUESTS.labels('accepted').inc(); return {'queued':n}
    @app.get('/healthz')
    async def health(request:Request):
        if any(t.done() for t in request.app.state.relay.tasks): raise HTTPException(503,'Background task stopped')
        return {'ok':True}
    @app.get('/readyz')
    async def ready(request:Request):
        await health(request)
        try: request.app.state.relay.db.execute('SELECT 1').fetchone()
        except sqlite3.Error: raise HTTPException(503)
        return {'ok':True}
    @app.get('/metrics')
    async def metrics(request:Request):
        request.app.state.relay.metrics(); return Response(generate_latest(),media_type=CONTENT_TYPE_LATEST)
    return app

app=create_app()
