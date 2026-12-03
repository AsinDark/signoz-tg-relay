import asyncio
import hashlib
import hmac
import json
import logging
import os
import sqlite3
import time
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlsplit
from app.formatting import format_alert, HTML_PREFIX

import httpx
import yaml
from fastapi import FastAPI, Request, HTTPException, Response
from prometheus_client import Counter, Gauge, generate_latest, CONTENT_TYPE_LATEST

logging.basicConfig(level=logging.INFO)
logging.getLogger('httpx').setLevel(logging.WARNING)  # URLs contain bot token
log = logging.getLogger('relay')
LEVELS = ('critical', 'high', 'medium', 'low', 'warning')
UNKNOWN = Counter('relay_alerts_unknown_severity_total', 'Unknown severity alerts')
SENT = Counter('relay_notifications_sent_total', 'Delivered notifications')
FAILED = Counter('relay_notifications_failed_total', 'Failed delivery attempts')
REQUESTS = Counter('relay_webhook_requests_total', 'Webhook requests', ['result'])
PENDING = Gauge('relay_queue_pending', 'Pending messages')
AGE = Gauge('relay_queue_oldest_age_seconds', 'Oldest pending message age')
SUBS = Gauge('relay_subscribers', 'Active subscribers')
API_UP = Gauge('relay_telegram_api_up', 'Last Telegram API request succeeded')
LAST = Gauge('relay_last_successful_send_timestamp_seconds', 'Last successful delivery')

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
        self.client = httpx.AsyncClient(proxy=proxy or None, trust_env=False, timeout=45)
        self.tasks = []

    def permitted(self, uid):
        return (not self.allowed or uid in self.allowed or uid in self.admins)

    def enqueue(self, uid, body):
        now = time.time()
        self.db.execute('INSERT INTO outbox(uid,body,created,due) VALUES(?,?,?,?)', (uid,body if body.startswith(HTML_PREFIX) else body[:4000],now,now))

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
                key = hashlib.sha256(json.dumps([status,alert.get('fingerprint'),labels,alert.get('startsAt'),alert.get('endsAt') if status=='resolved' else None],sort_keys=True).encode()).hexdigest()
                if self.db.execute('SELECT 1 FROM dedup WHERE key=?',(key,)).fetchone():
                    continue
                self.db.execute('INSERT INTO dedup VALUES(?,?)',(key,now))
                if unknown:
                    UNKNOWN.inc()
                    log.warning('Unknown alert severity: %r',raw)
                body = format_alert(alert,severity,status,unknown,self.signoz_url, payload.get('receiver') in self.receivers_without_resolved, payload.get('commonAnnotations') if isinstance(payload.get('commonAnnotations'), dict) else None)
                for row in self.db.execute('SELECT u.id FROM users u JOIN subscriptions s ON u.id=s.uid WHERE u.blocked=0 AND u.unreachable=0 AND s.severity=?',(severity,)):
                    if self.permitted(row['id']):
                        self.enqueue(row['id'],body)
                        count += 1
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
        try:
            r=await self.client.post(f'https://api.telegram.org/bot{self.token}/{method}',json=data)
            obj=r.json()
            if not obj.get('ok'):
                raise TelegramError(obj.get('error_code',r.status_code),obj.get('parameters',{}).get('retry_after',0))
            API_UP.set(1)
            return obj['result']
        except Exception:
            API_UP.set(0)
            raise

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
            with self.db:
                self.db.execute("DELETE FROM outbox WHERE status!='pending' AND created<?",(now-7*86400,))
            row=self.db.execute("SELECT o.* FROM outbox o WHERE o.status='pending' AND o.due<=? AND NOT EXISTS(SELECT 1 FROM outbox p WHERE p.uid=o.uid AND p.status='pending' AND p.id<o.id) ORDER BY o.id LIMIT 1",(now,)).fetchone()
            if not row: await asyncio.sleep(.5); continue
            uid=row['uid']; user=self.db.execute('SELECT blocked,unreachable FROM users WHERE id=?',(uid,)).fetchone()
            if not self.permitted(uid) or not user or user['blocked'] or user['unreachable']:
                with self.db: self.db.execute("UPDATE outbox SET status='cancelled' WHERE id=?",(row['id'],))
                continue
            try:
                body=row['body']
                data={'chat_id':uid,'text':body}
                if body.startswith(HTML_PREFIX):
                    data.update(text=body[len(HTML_PREFIX):],parse_mode='HTML',link_preview_options={'is_disabled':True})
                await self.api('sendMessage',data)
            except Exception as exc:
                FAILED.inc()
                code=getattr(exc,'code',0)
                with self.db:
                    if code in (400,403):
                        log.warning('Permanent Telegram delivery failure: outbox_id=%s code=%s',row['id'],code)
                        self.db.execute("UPDATE outbox SET status='failed' WHERE id=?",(row['id'],))
                        if code==403: self.db.execute('UPDATE users SET unreachable=1 WHERE id=?',(uid,))
                    else:
                        delay=max(getattr(exc,'retry',0),min(300,5*2**min(row['attempts'],6)))
                        self.db.execute('UPDATE outbox SET attempts=attempts+1,due=? WHERE id=?',(time.time()+delay,row['id']))
                if code==429: await asyncio.sleep(max(1,getattr(exc,'retry',1)))
            else:
                with self.db: self.db.execute("UPDATE outbox SET status='sent' WHERE id=?",(row['id'],))
                SENT.inc(); LAST.set(time.time())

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
        r.tasks=[asyncio.create_task(r.polling()),asyncio.create_task(r.delivery()),asyncio.create_task(r.sync_commands())]
        try: yield
        finally:
            for t in r.tasks: t.cancel()
            await asyncio.gather(*r.tasks,return_exceptions=True)
            await r.client.aclose(); r.db.close()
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
        except (ValueError,KeyError,AssertionError,TypeError): raise HTTPException(400,'Invalid alert payload')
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
