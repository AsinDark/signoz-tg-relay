import html
import re
from urllib.parse import urlsplit, urlunsplit

ICONS = dict(critical='🔴', high='🟠', medium='🟡', low='🔵', warning='⚠️')
HTML_PREFIX = '\x01HTML\x01'

def esc(value):
    return html.escape(str(value), quote=True)

def rounded(value):
    return re.sub(r'(?<![\w.])(-?\d+\.\d{3,})(?![\w.])', lambda m: f'{float(m[0]):.2f}', str(value))

def format_alert(alert, severity, status, unknown, signoz_url):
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
    skip = {'severity','alertname','ruleId','ruleSource','testalert','threshold.name'}
    for k,v in labels.items():
        if k not in skip: lines.append(f'<b>{esc(str(aliases.get(k,k))[:100])}:</b> {esc(str(v)[:300])}')
    seen = set()
    for k,v in sorted(annotations.items(), key=lambda kv: kv[0] != 'description'):
        if k in ('ruleSource','ruleId') or str(v) in seen: continue
        seen.add(str(v))
        lines.append(f'<b>{esc(k[:100])}:</b> {esc(rounded(v)[:1000])}')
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
    # Keep complete HTML fragments; never truncate inside an entity or tag.
    result = []
    budget = 3800 - (len(link) if len(link)<1000 else 0)
    for line in lines:
        if len('\n'.join(result+[line])) > budget:
            result.append('…'); break
        result.append(line)
    if link and len(link)<1000: result.append(link)
    return HTML_PREFIX+'\n'.join(result)
