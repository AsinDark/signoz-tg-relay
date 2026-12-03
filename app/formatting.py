import html
import re
from urllib.parse import urlsplit, urlunsplit

ICONS = dict(critical='🔴', high='🟠', medium='🟡', low='🔵', warning='⚠️')
HTML_PREFIX = '\x01HTML\x01'

def esc(value):
    return html.escape(str(value), quote=True)

def rounded(value):
    return re.sub(r'(?<![\w.])(-?\d+\.\d{3,})(?![\w.])', lambda m: f'{float(m[0]):.2f}', str(value))

def related_url(value, signoz_url):
    if not isinstance(value, str): return ''
    value = value.strip()
    match = re.fullmatch(r'\[[^\]]*\]\((.*)\)', value)
    if match: value = match[1]
    if any(c.isspace() or ord(c) < 32 for c in value): return ''
    try:
        u = urlsplit(value)
        if u.scheme not in ('http', 'https') or not u.hostname or u.username or u.password: return ''
        if u.hostname in ('localhost', '127.0.0.1', '::1'):
            base = urlsplit(signoz_url)
            if base.scheme not in ('http', 'https') or not base.hostname: return ''
            return urlunsplit((base.scheme, base.netloc, base.path.rstrip('/') + u.path, u.query, u.fragment))
        return value
    except ValueError: return ''


def format_alert(alert, severity, status, unknown, signoz_url, no_resolved=False, common_annotations=None):
    labels = alert.get('labels', {})
    annotations = alert.get('annotations', {})
    test = str(labels.get('testalert', '')).lower() == 'true'
    name = str(labels.get('alertname', 'Alert'))
    if test: name = name.removesuffix('_TEST_ALERT')
    lines = [f'<b>{"🟢" if status == "resolved" else ICONS[severity]} {severity.upper()} | {status.upper()}</b>']
    if test: lines.append('🧪 Test alert')
    lines.append(f'<b>{esc(name[:250])}</b>')
    if unknown: lines.append('⚠️ Unknown severity: '+esc(str(labels.get('severity') or 'missing')[:150]))
    aliases = {'k8s.cluster.name':'Cluster','k8s.node.name':'Node','k8s.namespace.name':'Namespace','k8s.pod.name':'Pod'}
    skip = {'severity','alertname','ruleId','ruleSource','testalert','threshold.name','related_logs'}
    for k,v in labels.items():
        if k not in skip: lines.append(f'<b>{esc(str(aliases.get(k,k))[:100])}:</b> {esc(str(v)[:300])}')
    seen = set()
    for k,v in sorted(annotations.items(), key=lambda kv: kv[0] != 'description'):
        if k in ('ruleSource','ruleId','related_logs') or str(v).strip() in seen: continue
        seen.add(str(v).strip())
        lines.append(f'<b>{esc(k[:100])}:</b> {esc(rounded(v)[:1000])}')
    related = related_url(annotations.get('related_logs') or labels.get('related_logs') or (common_annotations or {}).get('related_logs'), signoz_url)
    source = labels.get('ruleSource') or annotations.get('ruleSource')
    link = ''
    try:
        u = urlsplit(source if isinstance(source,str) else '')
        base = urlsplit(signoz_url) if signoz_url else u
        if base.scheme in ('http','https') and base.hostname not in (None,'localhost','127.0.0.1','::1') and not base.username and not base.password:
            root = base.path.rstrip('/') if signoz_url else base.path.split('/alerts',1)[0].rstrip('/')
            # Use the alerts list until the short UUID deep link is verified on the target SigNoz version.
            target = urlunsplit((base.scheme,base.netloc,root+'/alerts','tab=TriggeredAlerts&limit=24',''))
            link = f'<a href="{esc(target)}">View alerts in SigNoz</a>'
    except ValueError: pass
    # Telegram counts visible text, not HTML attributes. Keep links intact.
    links = ([f'<a href="{esc(related)}">🔍 View related logs</a>'] if related else [])
    if link: links.append(link)
    if no_resolved and status == 'firing': links.insert(0, 'ℹ️ No resolved notification expected.')
    result = []
    budget = 3700 - sum(len(re.sub(r'<[^>]*>', '', x)) for x in links)
    for line in lines:
        if len('\n'.join(result+[line])) > budget:
            result.append('…'); break
        result.append(line)
    return HTML_PREFIX+'\n'.join(result+links)
