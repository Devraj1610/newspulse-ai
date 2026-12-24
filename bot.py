#Start of bot code

#NewsSystemTemplate
#NewsSystemTemplate

import time
import json
import hashlib
import requests
import base64
from datetime import datetime
import calendar
import uuid
import threading
from threading import Thread
import queue as Queue
import sys
from sys import platform
import os
import re
from dotenv import load_dotenv
load_dotenv()

Sessionid = ''
username = ''
MobileNumber = ''
forumID = os.environ.get('COSMITUDE_FORUM_ID', '86dbeafd-0acb-463c-8079-78da13974e74')
SERVER_ID = os.environ.get('COSMITUDE_SERVER_ID', 'c9b6722d-5dbf-4b4f-a28e-692b4d26c1cf-7870eb8e-2f45-458a-9a70-d6b2d71ee871')

# ── Dedup set for bridge messages: only send each story once ──────
_bridge_sent_ids = set()
_bridge_sent_lock = threading.Lock()
# Stores the latest live news message for status reporting
_last_live_news = {'title': '', 'url': '', 'source': ''}

GATEWAY = os.environ.get('GATEWAY_URL', 'http://localhost:8080')
DB_PATH = os.environ.get('DB_PATH', 'news.db')

# ── Smart Notification Keywords ──────────────────────────────────
NOTIFICATION_KEYWORDS = {
    'AI': ['ai', 'llm', 'gpt', 'openai', 'claude', 'gemini', 'deepmind', 'machine learning', 'model', 'anthropic', 'neural'],
    'Startups': ['startup', 'startups', 'founder', 'founders', 'incubator', 'accelerator', 'y combinator', 'yc', 'bootstrapped', 'launch', 'stealth'],
    'Venture': ['venture', 'funding', 'raises', 'raised', 'fundraise', 'valuation', 'series a', 'series b', 'seed round', 'investor', 'sequoia', 'a16z', 'ipo', 'acquisition', 'acquires'],
    'Security': ['security', 'vulnerability', 'cve', 'hack', 'breach', 'exploit', 'quantum', 'auth', 'cipher', 'malware', 'ransomware', 'patch', 'zero-day'],
    'Bitcoin': ['bitcoin', 'btc', 'crypto', 'blockchain', 'ethereum', 'solana', 'xrp'],
    'OpenAI': ['openai', 'altman', 'chatgpt', 'o1', 'o3', 'sora']
}
# ──────────────────────────────────────────────────────────────────

def match_notification_topics(title: str, source: str = '') -> list:
    """Accurately classify headline into smart notification topics using source feeds and regex word boundaries."""
    source_lower = (source or '').lower()
    title_lower = (title or '').lower()
    combined = f"{source_lower} {title_lower}"
    matched = []

    # Category feed direct matches
    if 'startups' in source_lower:
        matched.append('Startups')
    if 'venture' in source_lower:
        matched.append('Venture')
    if 'security' in source_lower:
        matched.append('Security')
    if 'techcrunch ai' in source_lower or 'artificial intelligence' in source_lower:
        matched.append('AI')

    for category, keywords in NOTIFICATION_KEYWORDS.items():
        if category in matched:
            continue
        for kw in keywords:
            if ' ' in kw or '-' in kw:
                if kw in combined:
                    matched.append(category)
                    break
            else:
                if re.search(r'\b' + re.escape(kw) + r'\b', combined):
                    matched.append(category)
                    break
    return matched

def reportToGateway(flow, reply, mobile='', event_key='', title='', url='', source=''):
    """Report bot events to local gateway so they appear on http://localhost:8080"""
    try:
        payload = {'flow': flow, 'reply': str(reply), 'mobile': mobile}
        if event_key:
            payload['event_key'] = event_key
        if title:
            payload['title'] = title
        if url:
            payload['url'] = url
        if source:
            payload['source'] = source
        requests.post(GATEWAY + '/api/bot-event', json=payload, timeout=5)
    except Exception as e:
        print('[gateway-report] error:', e)

def saveHitsToDb(hits):
    """Save fetched news hits to SQLite/Turso database so the website is updated."""
    try:
        import db_adapter
        conn = db_adapter.connect(DB_PATH, timeout=30, check_same_thread=False, wal=True)
        conn.execute("""CREATE TABLE IF NOT EXISTS headlines (
            id INTEGER PRIMARY KEY, title TEXT, url TEXT, time INTEGER, score INTEGER, author TEXT, source TEXT)""")
        for hit in hits:
            if not hit.get("title") or not hit.get("objectID"):
                continue
            row = (int(hit["objectID"]), hit.get("title"), hit.get("url"),
                   hit.get("created_at_i"), hit.get("points"), hit.get("author"), "HN")
            conn.execute("INSERT OR IGNORE INTO headlines (id, title, url, time, score, author, source) VALUES (?,?,?,?,?,?,?)", row)
        conn.commit()
        # Enforce max 100 stories in DB
        conn.execute("""
            DELETE FROM headlines WHERE id NOT IN (
                SELECT id FROM headlines ORDER BY time DESC LIMIT 100
            )
        """)
        conn.commit()
        conn.close()
    except Exception as e:
        print('[saveHitsToDb error]:', e)

def _format_flow_data(target_flow, flow_store, reply_data, alert_label='Headline Update', alert_url=''):
    """Format reply_data into a type-safe dictionary matching the Cosmitude flow's exact controls.
    Supports both AdminFlow (e.g. RealTimeUpdates) and UserFlow (e.g. FrontendDevelopment)."""
    if isinstance(reply_data, dict):
        return reply_data

    flow_obj = flow_store.get(target_flow, {})
    formats = flow_obj.get('Formats', [])
    if not formats:
        return str(reply_data)

    fmt_name = formats[0]
    fmt_obj = flow_store.get(fmt_name, {})
    data_dict = {}

    msg_str = str(reply_data)
    def b64(val):
        return base64.b64encode(str(val).encode('utf-8')).decode('utf-8')

    # Exact 8-field schema for AdminFlow RealTimeUpdates
    if 'RealTimeUpdates' in target_flow:
        data_dict[f"{fmt_name}_2"] = b64('WebSockets')
        data_dict[f"{fmt_name}_4"] = b64('30')
        data_dict[f"{fmt_name}_6"] = b64(alert_url if alert_url and alert_url.startswith('http') else 'http://localhost:8080/api/headlines/stream')
        data_dict[f"{fmt_name}_8"] = b64('30')
        data_dict[f"{fmt_name}_10"] = b64(alert_label)
        data_dict[f"{fmt_name}_12"] = b64('Server-Sent Events')
        data_dict[f"{fmt_name}_14"] = b64('Active SSE Client Subscription (http://localhost:8080/api/headlines/stream)')
        data_dict[f"{fmt_name}_16"] = b64(msg_str)
        return data_dict

    # Exact 8-field schema for UserFlow FrontendDevelopment (Headline Display = _6)
    if 'FrontendDevelopment' in target_flow:
        ts_str = datetime.now().strftime('%d/%m/%Y %H:%M')
        data_dict[f"{fmt_name}_2"] = b64('React')
        data_dict[f"{fmt_name}_4"] = b64(f"News Pulse Live Feed — {alert_label}")
        data_dict[f"{fmt_name}_6"] = b64(msg_str)
        data_dict[f"{fmt_name}_8"] = b64('1')
        data_dict[f"{fmt_name}_10"] = b64('1')
        data_dict[f"{fmt_name}_12"] = b64(alert_url if alert_url and alert_url.startswith('http') else 'http://localhost:8080')
        data_dict[f"{fmt_name}_14"] = b64(f"{alert_label} | Sent: {ts_str}")
        data_dict[f"{fmt_name}_16"] = b64('Local')
        return data_dict

    controls = []
    for r_k, r_v in fmt_obj.items():
        if isinstance(r_v, dict):
            for c_k, c_v in r_v.items():
                if isinstance(c_v, dict) and c_v.get('type') == 'LABEL':
                    assoc = c_v.get('Associated', [])
                    if assoc and 'ID' in assoc[0]:
                        assoc_id = assoc[0]['ID']
                        col_idx = assoc_id.split('_')[-1]
                        ctrl = r_v.get(col_idx, {})
                        controls.append({
                            'id': assoc_id,
                            'name': c_v.get('Name', ''),
                            'type': assoc[0].get('Type', ''),
                            'options': ctrl.get('Options', [])
                        })

    target_text_field = controls[-1]['id'] if controls else None
    for c in reversed(controls):
        if c['type'] in ('TEXTAREA', 'INPUT'):
            target_text_field = c['id']
            break

    for c in controls:
        fid = c['id']
        ftype = c['type']
        fopts = c['options']
        fname = c['name']

        if fid == target_text_field:
            data_dict[fid] = b64(msg_str)
        elif ftype == 'DDM':
            val = fopts[0] if fopts else 'Default'
            data_dict[fid] = b64(val)
        elif ftype == 'NUMBERBOX':
            data_dict[fid] = b64('30')
        elif ftype == 'URL':
            data_dict[fid] = b64(alert_url if alert_url and alert_url.startswith('http') else 'http://localhost:8080')
        elif ftype == 'CALENDAR':
            data_dict[fid] = b64(datetime.utcnow().strftime('%d/%m/%Y'))
        elif ftype == 'CHECKBOX':
            data_dict[fid] = b64('1')
        else:
            data_dict[fid] = b64(f"{fname}: active")

    return data_dict if data_dict else str(reply_data)

def _load_template_json():
    template_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'NewsSystemTemplate_NewsSystemTemplate_Admin.txt')
    if not os.path.exists(template_path):
        template_path = os.path.join(os.getcwd(), 'NewsSystemTemplate_NewsSystemTemplate_Admin.txt')
    with open(template_path, 'r', encoding='utf-8') as f:
        return json.load(f)

def sendBridge(bridgeData, replyFlow, replyData, is_user_flow=False, alert_label='Headline Update', alert_url='', sent_to='0'):
    """Send formatted response or live update to Cosmitude Bridge cloud platform."""
    try:
        global Sessionid
        global forumID
        if not Sessionid:
            return None

        jsonData = _load_template_json()
        adminFlows = jsonData.get('AdminFlow', {})
        userFlows = jsonData.get('UserFlow', {})

        tpl_name = jsonData.get("Template") or "NewsSystemTemplate"
        tpl_uuid = jsonData.get("TemplateID") or ""
        raw_tid = bridgeData.get("TemplateID") if (bridgeData and isinstance(bridgeData, dict)) else ""
        # Cosmitude's viewer compares message.TemplateID strictly against NewForumJsonData.TemplateID (a UUID).
        # Passing the template name instead of its UUID makes the viewer fetch ForumTemplateJsonObject -> undefined.
        TemplateID = raw_tid if (raw_tid and '-' in str(raw_tid)) else (tpl_uuid or raw_tid or tpl_name)
        ForumID = bridgeData.get('ForumID', forumID) if (bridgeData and isinstance(bridgeData, dict)) else forumID

        if is_user_flow:
            flowStore = userFlows if (replyFlow in userFlows or f"{tpl_name}_{replyFlow}" in userFlows) else adminFlows
        else:
            flowStore = adminFlows if (replyFlow in adminFlows or f"{tpl_name}_{replyFlow}" in adminFlows) else userFlows

        targetFlow = replyFlow
        if targetFlow not in flowStore and f"{tpl_name}_{replyFlow}" in flowStore:
            targetFlow = f"{tpl_name}_{replyFlow}"

        if targetFlow in flowStore:
            FID = flowStore[targetFlow]["FID"]
        else:
            firstKey = list(flowStore.keys())[0] if flowStore else targetFlow
            FID = flowStore.get(firstKey, {}).get("FID", "")

        flow_payload = _format_flow_data(targetFlow, flowStore, replyData, alert_label=alert_label, alert_url=alert_url)

        tempJson = {
            "ForumID": ForumID,
            "SessionID": Sessionid,
            "MACAddress": 'Bridge-Web',
            "Time": str(int(time.time() * 1000)),
            "ScheduledDateTime": "now",
            "ScheduledBoolean": 0,
            "FlowID": targetFlow,
            "EnableChat": 1,
            "FlowType": "Custom",
            "BridgeForward": 0,
            "TemplateID": TemplateID,
            "TextCount": 1,
            "ImageCount": 1,
            "InvoiceID": "",
            "DocumentCount": 0,
            "User": bool(is_user_flow),
            "VideoCount": 0,
            "ReplyBridgeID": "",
            "HiddenFlow": False,
            "TempBridgeId": str(uuid.uuid4()),
            "FID": FID,
            "ServerID": 'c9b6722d-5dbf-4b4f-a28e-692b4d26c1cf-7870eb8e-2f45-458a-9a70-d6b2d71ee871',
            "SentTo": str(sent_to),
            targetFlow: flow_payload,
        }
        # Also include flat field IDs at top level for compatibility with Cosmitude parsers
        if isinstance(flow_payload, dict):
            tempJson.update(flow_payload)
        variab = {"Data": json.dumps(tempJson)}
        response = requests.post('https://ca.cosmitude.com/' + 'bridgeSendingToForum', files={}, data=variab, timeout=25)
        print(f"[sendBridge] Sent to {targetFlow} (User={bool(is_user_flow)}): {response.status_code} -> {response.text[:120]}")
        return response.status_code
    except Exception as e:
        print("[sendBridge error]:", e)
        return None

def push_update_to_users(category_label, message, link=''):
    """Broadcast a Headline Update or Crypto Alert to BOTH Admin RealTimeUpdates and User FrontendDevelopment."""
    sendBridge(None, 'NewsSystemTemplate_RealTimeUpdates', message, is_user_flow=False, alert_label=category_label, alert_url=link, sent_to='0')
    sendBridge(None, 'NewsSystemTemplate_FrontendDevelopment', message, is_user_flow=True, alert_label=category_label, alert_url=link, sent_to='0')

def _process_headline_item(item):
    """Deduplicate by (id, title, url) so both new and updated headlines are pushed once."""
    story_id = item.get('id') or item.get('url') or item.get('title', '')
    title = (item.get('title') or '').strip()
    if not title:
        return
    url = (item.get('url') or '').strip()
    source = (item.get('source') or 'HN').strip()
    sig = hashlib.sha256(f"{story_id}|{title}|{url}".encode('utf-8')).hexdigest()[:16]
    event_key = f"headline:{story_id}:{sig}"

    with _bridge_sent_lock:
        if event_key in _bridge_sent_ids:
            return
        _bridge_sent_ids.add(event_key)
        _last_live_news['title'] = title
        _last_live_news['url'] = url
        _last_live_news['source'] = source

    matched_topics = match_notification_topics(title, source)
    link_str = url or 'no link'
    gateway_msg = f"[{source}] Headline: {title}" + (f"\nLink: {url}" if url else "")
    if matched_topics:
        topic_str = ", ".join(matched_topics)
        msg = f"HEADLINE UPDATE [{topic_str}] ({source})\nHeadline: {title}\nLink: {link_str}"
        print(f"[headline-update] Matched {topic_str} ({source}): {title}")
        reportToGateway(f"SmartNotify:{topic_str}", gateway_msg, event_key=event_key, title=title, url=url, source=source)
        push_update_to_users(f"Headline Update ({topic_str})", msg, link=url)
    else:
        msg = f"HEADLINE UPDATE ({source})\nHeadline: {title}\nLink: {link_str}"
        print(f"[headline-update] ({source}): {title}")
        reportToGateway('Headline Update', gateway_msg, event_key=event_key, title=title, url=url, source=source)
        push_update_to_users('Headline Update', msg, link=url)

def _sync_recent_headlines_once(limit=5):
    """Catch headlines fetched before bot SSE connected or during brief reconnects."""
    try:
        r = requests.get(f"{GATEWAY}/api/headlines?limit={limit}", timeout=10)
        if r.status_code == 200:
            rows = r.json()
            if isinstance(rows, list):
                for item in reversed(rows):
                    _process_headline_item(item)
    except Exception as e:
        print('[headline-sync] error:', e)

def listen_for_live_news():
    """Background listener: pushes every fetched or updated headline as a Headline Update."""
    time.sleep(3)
    print('[live-listener] Started listening for headline updates to push to users & Cosmitude Bridge...')
    _sync_recent_headlines_once(limit=5)
    while True:
        try:
            r = requests.get(GATEWAY + '/api/headlines/stream', stream=True, timeout=(5, 90))
            for line in r.iter_lines():
                if not line:
                    continue
                line_str = line.decode('utf-8', errors='ignore')
                if line_str.startswith('data: '):
                    raw_json = line_str[6:].strip()
                    try:
                        item = json.loads(raw_json)
                        _process_headline_item(item)
                    except Exception as parse_err:
                        print('[live-listener] Error parsing SSE json:', parse_err)
        except Exception:
            time.sleep(5)
            _sync_recent_headlines_once(limit=5)

def monitor_crypto_alerts():
    """Poll /api/crypto every 60s and alert users when a coin moves >3% in 24h (with cooldown)."""
    time.sleep(10)
    print('[crypto-monitor] Started crypto alert monitoring (>3% 24h move)...')
    last_sent = {}  # coin_id -> (ts, change_24h)
    cooldown_seconds = 1800  # 30 minutes unless % moves by >= 1.5% more
    while True:
        try:
            r = requests.get(GATEWAY + '/api/crypto', timeout=10)
            if r.status_code == 200:
                coins = r.json()
                now = time.time()
                for coin in coins:
                    change = float(coin.get('change_24h', 0) or 0)
                    coin_id = str(coin.get('id', ''))
                    if not coin_id or abs(change) <= 3:
                        continue
                    prev = last_sent.get(coin_id)
                    if prev is not None:
                        prev_ts, prev_chg = prev
                        if (now - prev_ts) < cooldown_seconds and abs(change - prev_chg) < 1.5:
                            continue
                    direction = 'UP' if change > 0 else 'DOWN'
                    msg = (
                        f"CRYPTO ALERT: {coin['name']} ({coin['symbol']}) "
                        f"is {direction} {change:+.2f}% in 24h. "
                        f"Current price: ${coin['price']:,.2f}"
                    )
                    ev_key = f"crypto:{coin_id}:{int(now // cooldown_seconds)}:{round(change)}"
                    print(f"[crypto-monitor] {msg}")
                    reportToGateway('CryptoAlert', msg, event_key=ev_key, title=f"{coin['name']} ({coin['symbol']}) {direction} {change:+.2f}%")
                    push_update_to_users('Crypto Alert', msg)
                    last_sent[coin_id] = (now, change)
        except Exception as e:
            print('[crypto-monitor] error:', e)
        time.sleep(60)

# ── Bot 2 operations (GitHub trending / VSCode release) ───────────────────────
def openApi2_github(bridgeData):
    """Fetch GitHub trending repositories and send to Cosmitude."""
    try:
        url = 'https://api.github.com/search/repositories?q=stars:>1000&sort=stars&order=desc&per_page=5'
        response = requests.get(url, timeout=15, headers={'Accept': 'application/vnd.github.v3+json'})
        if response.status_code == 200:
            data = response.json()
            repos = data.get('items', [])
            repo_lines = [f"{i+1}. {r['full_name']} ({r['stargazers_count']} stars): {r['description'] or 'No description'}" for i, r in enumerate(repos[:5])]
            result = "GitHub Trending Repos:\n" + "\n".join(repo_lines)
            reportToGateway('GithubTrending', result)
            sendBridge(bridgeData, 'RealTimeUpdates', result)
            return result
    except Exception as e:
        print('[openApi2_github error]:', e)
    return 'GitHub trending data unavailable.'

def openApi2_vscode(bridgeData):
    """Fetch VSCode latest release info."""
    try:
        url = 'https://api.github.com/repos/microsoft/vscode/releases/latest'
        response = requests.get(url, timeout=15, headers={'Accept': 'application/vnd.github.v3+json'})
        if response.status_code == 200:
            data = response.json()
            result = f"VSCode Latest Release: {data.get('tag_name','N/A')} - {data.get('name','')}"
            reportToGateway('VSCodeRelease', result)
            sendBridge(bridgeData, 'RealTimeUpdates', result)
            return result
    except Exception as e:
        print('[openApi2_vscode error]:', e)
    return 'VSCode release data unavailable.'

# ── Bot 3 operations (Hacker News by date) ───────────────────────────────────
def openApi2_hn_bydate(bridgeData):
    """Fetch Hacker News stories by date and send to Cosmitude."""
    try:
        today = datetime.utcnow().strftime('%Y-%m-%d')
        url = f'https://hn.algolia.com/api/v1/search_by_date?tags=story&query=&numericFilters=created_at_i>{int(time.time())-86400}&hitsPerPage=5'
        response = requests.get(url, timeout=15)
        if response.status_code == 200:
            hits = response.json().get('hits', [])
            titles = [h.get('title','') for h in hits[:5] if h.get('title')]
            result = f"HN Stories (Last 24h):\n" + "\n".join(f"- {t}" for t in titles)
            reportToGateway('HNByDate', result)
            sendBridge(bridgeData, 'RealTimeUpdates', result)
            return result
    except Exception as e:
        print('[openApi2_hn_bydate error]:', e)
    return 'HN by-date data unavailable.'

# ---- Flow handlers ----

def handle_NewsAPIs():
    try:
        url = 'https://hn.algolia.com/api/v1/search?tags=front_page&hitsPerPage=30'
        r = requests.get(url, timeout=15)
        if r.status_code == 200:
            hits = r.json().get('hits', [])
            if hits:
                saveHitsToDb(hits)
                top = hits[0].get('title', '')
                return f"Fetched {len(hits)} top stories. #1: {top}"
        return "Fetched news stories."
    except Exception as e:
        return 'News service error: ' + str(e)

def handle_BackendSetup():
    return 'Backend setup: news_backend.py (port 8000), gateway.py (port 8080), crypto_backend.py (poller).'

def handle_DatabaseSelection():
    return 'Database: SQLite (news.db) — tables: headlines, crypto_prices.'

def handle_DatabaseSchema():
    return 'Schema: headlines (id, title, url, time, score, author), crypto_prices (coin_id, symbol, name, price, change_1h, change_24h, change_7d, market_cap, volume, ts).'

def handle_RealTimeUpdates():
    """Returns status of last live news pushed; used only when a user explicitly requests this flow."""
    with _bridge_sent_lock:
        t = _last_live_news.get('title', '')
        u = _last_live_news.get('url', '')
        s = _last_live_news.get('source', 'HN')
    if t:
        return f"[{s}] Latest: {t}\nLink: {u}"
    return 'Real-Time Updates active. Waiting for live news from sources...'

def handle_WebSockets():
    return 'WebSockets / Live streaming: Server-Sent Events (SSE) active on /headlines/stream and /api/crypto/stream.'

def handle_PollingMechanism():
    return 'Polling: Algolia HN + RSS feeds polled every 30s-300s. Sliding window maintains 100 stories.'

def handle_RESTfulAPIs():
    return 'REST APIs: GET /headlines, GET /api/crypto, GET /api/bot-events, POST /api/summarize, POST /api/explain.'

def handle_GithubTrending():
    return openApi2_github(None)

def handle_HNByDate():
    return openApi2_hn_bydate(None)

FLOW_HANDLERS = {
    'NewsAPIs':          handle_NewsAPIs,
    'BackendSetup':      handle_BackendSetup,
    'DatabaseSelection': handle_DatabaseSelection,
    'DatabaseSchema':    handle_DatabaseSchema,
    'RealTimeUpdates':   handle_RealTimeUpdates,
    'WebSockets':        handle_WebSockets,
    'PollingMechanism':  handle_PollingMechanism,
    'RESTfulAPIs':       handle_RESTfulAPIs,
    'GithubTrending':    handle_GithubTrending,
    'HNByDate':          handle_HNByDate,
}

def go():
    try:
        login()
        time.sleep(2)

        threading.Thread(target=listen_for_live_news, daemon=True).start()
        threading.Thread(target=monitor_crypto_alerts, daemon=True).start()
        
        while True:
            clienntSync()
            time.sleep(10)
    except Exception as e:
        print (e)
        return e

def login():
    try:
        global Sessionid
        global username
        global MobileNumber
        global forumID
        uname = os.environ.get("COSMITUDE_USERNAME", "").strip()
        pword = os.environ.get("COSMITUDE_PASSWORD", "").strip()
        if not uname or not pword:
            print("[Cosmitude Login] COSMITUDE_USERNAME / COSMITUDE_PASSWORD not set — running local gateway alerts only.")
            return None
        tempJson = {
            "MACAddress": 'Bridge-Web',
            "UserName": uname,
            "Password": pword,
            "ServerID": SERVER_ID
        }
        headers = {'Content-Type': 'application/json'}
        variab = json.dumps(tempJson)
        response = requests.post('https://ca.cosmitude.com/' + 'loginForDevice', data=variab, headers=headers, timeout=25)
        strData = str(response.text)
        respJson = json.loads(strData)
        if 'ErrorMessage' in respJson and isinstance(respJson['ErrorMessage'], dict):
            Sessionid = respJson['ErrorMessage']['SessionID']
            countryCode = respJson['ErrorMessage'].get('CountryCode', '')
            mob = respJson['ErrorMessage'].get('MobileNumber', '')
            MobileNumber = countryCode + mob
            print(f"[Cosmitude Login] Success! SessionID: {Sessionid}")
            getForumDetails()
        else:
            print(f"[Cosmitude Login] Response: {respJson}")
    except Exception as e:
        print("[Cosmitude Login error]:", e)
        return e

def getForumDetails():
    try:
        tempJson = {
        "MACAddress": 'Bridge-Web',
        "ForumID":forumID,
        "SessionID":Sessionid,
        "ServerID":'c9b6722d-5dbf-4b4f-a28e-692b4d26c1cf-7870eb8e-2f45-458a-9a70-d6b2d71ee871'
        }
        headers = {'Content-Type': 'application/json'}
        variab =json.dumps(tempJson)
        response = requests.post('https://ca.cosmitude.com/' + 'getRequestedForumDetails', data=variab,headers=headers, timeout=25)
        if response.status_code == 200:
            responseStr = str(response.text)
            respJson = json.loads(responseStr)
            errorCode = respJson['ErrorCode']
            if errorCode == 1172:
                errorMsg = respJson['ErrorMessage']
                forumDetails = errorMsg['ForumDataArray']
                for singleForum in forumDetails:
                    singleForumDetails = singleForum[forumID]
                    saveForumDetails = singleForumDetails['NewForumJsonData']
                    with open('NewsSystemTemplate_NewsSystemTemplate_Admin.txt', 'w') as f:
                        json.dump(saveForumDetails, f)
                    print("[Cosmitude] Updated NewsSystemTemplate_NewsSystemTemplate_Admin.txt")
    except Exception as e:
        print (e)
        return e

def get_handler_for_flow(flow_name):
    if flow_name in FLOW_HANDLERS:
        return FLOW_HANDLERS[flow_name]
    clean_name = flow_name.split('_')[-1] if '_' in flow_name else flow_name
    if clean_name in FLOW_HANDLERS:
        return FLOW_HANDLERS[clean_name]
    return None

def clienntSync():
    if not Sessionid:
        return
    try:
        clientSyncJson = {
        "SessionID":Sessionid,
        "MACAddress":'Bridge-Web',
        "ServerID":'c9b6722d-5dbf-4b4f-a28e-692b4d26c1cf-7870eb8e-2f45-458a-9a70-d6b2d71ee871',
        "ServerName":'Bridge'
        }
        headers = {'Content-Type': 'application/json'}
        variab =json.dumps(clientSyncJson)
        response = requests.post('https://ca.cosmitude.com/' + 'syncUserData', data=variab,headers=headers, timeout=25)
        strData = str(response.text)
        dataRead = json.loads(strData)
        
        syncData = dataRead.get('ErrorMessage', {}).get('Admin', []) if isinstance(dataRead.get('ErrorMessage'), dict) else []
        if syncData:
            for data in syncData:
                if 'Bridge' in data:
                    bridgeData = data['Bridge']
                    flowName = bridgeData.get('FlowID', '')
                    mNumber  = bridgeData.get('MobileNumber', '')
                    print(f"[sync] Received FlowID={flowName!r} MobileNumber={mNumber!r}")

                    if ("NewsAPIs" in flowName or "NewsSystemTemplate_NewsAPIs" in flowName) and MobileNumber != mNumber:
                        reportToGateway(flowName, "Fetching Open API news data...", mNumber)
                        que1 = Queue.Queue()
                        t1 = Thread(target=lambda q, arg1: q.put(openApi1(arg1)), args=(que1, bridgeData))
                        t1.start()
                        t1.join()
                    elif 'GithubTrending' in flowName:
                        que1 = Queue.Queue()
                        t1 = Thread(target=lambda q, arg1: q.put(openApi2_github(arg1)), args=(que1, bridgeData))
                        t1.start()
                    elif 'VSCodeRelease' in flowName:
                        que1 = Queue.Queue()
                        t1 = Thread(target=lambda q, arg1: q.put(openApi2_vscode(arg1)), args=(que1, bridgeData))
                        t1.start()
                    elif 'HNByDate' in flowName:
                        que1 = Queue.Queue()
                        t1 = Thread(target=lambda q, arg1: q.put(openApi2_hn_bydate(arg1)), args=(que1, bridgeData))
                        t1.start()
                    else:
                        # RealTimeUpdates is driven by listen_for_live_news only.
                        # Don't auto-send bridge messages from sync — only respond to
                        # explicit user-triggered requests for other flows.
                        if 'RealTimeUpdates' in flowName:
                            print(f"[sync] Skipping auto-bridge for {flowName!r} — handled by live-listener")
                            continue
                        handler = get_handler_for_flow(flowName)
                        replyText = handler() if handler else f"Processed operation for {flowName}"
                        reportToGateway(flowName, replyText, mNumber)
                        que = Queue.Queue()
                        t = Thread(target=lambda q, arg1, arg2, arg3: q.put(sendBridge(arg1, arg2, arg3)), args=(que, bridgeData, flowName, replyText))
                        t.start()

                elif 'UpdatedTemplateJson' in data:
                    templateForAdmin = data['UpdatedTemplateJson']
                    forumIDCheck = templateForAdmin.get('ForumID')
                    if forumIDCheck == forumID:
                        with open('NewsSystemTemplate_NewsSystemTemplate_Admin.txt', 'w') as f:
                            json.dump(templateForAdmin, f)
    except Exception as e:
        print ("[clienntSync error]:", e)

def openApi1(bridgeData):
    try:
        url = 'https://hn.algolia.com/api/v1/search?tags=front_page&hitsPerPage=30'
        response = requests.get(url, timeout=15)
        responseData = response.text if response.status_code == 200 else json.loads(response.text)
        json_object = json.loads(responseData)
        hits = json_object.get('hits', [])
        
        saveHitsToDb(hits)
        
        if hits:
            top_title = hits[0].get('title', '')
            reportToGateway('NewsAPIs', f"Fetched {len(hits)} hits. Top: {top_title}")
        
        # DatabaseSchema fields (top-level, not nested under flow name):
        # _2  = INPUT    = Headline Field
        # _4  = CALENDAR = Publication Date Field
        # _6  = INPUT    = Source Field
        # _8  = TEXTAREA = Metadata Fields
        # _10 = NUMBERBOX= Schema Version
        # _12 = URL      = Schema Documentation
        # _14 = CHECKBOX = Normalization
        # _16 = TEXTAREA = Schema Updates Log (main content visible to users)
        from datetime import datetime as _dt
        _pfx = 'NewsSystemTemplate_DatabaseSchema_Main-dc03e037-1831-4e97-9ef3-428424bf6b70'
        top_titles = '; '.join([h.get('title', '') for h in hits[:5] if h.get('title')])
        sendData = {
            _pfx + '_2':  base64.b64encode(top_titles.encode('utf-8')).decode('utf-8'),
            _pfx + '_4':  base64.b64encode(_dt.utcnow().strftime('%d/%m/%Y').encode('utf-8')).decode('utf-8'),
            _pfx + '_6':  base64.b64encode('HN / TechCrunch / Verge / Ars'.encode('utf-8')).decode('utf-8'),
            _pfx + '_8':  base64.b64encode(f"{len(hits)} stories fetched".encode('utf-8')).decode('utf-8'),
            _pfx + '_10': base64.b64encode('1'.encode('utf-8')).decode('utf-8'),
            _pfx + '_12': base64.b64encode('http://localhost:8080'.encode('utf-8')).decode('utf-8'),
            _pfx + '_14': base64.b64encode('1'.encode('utf-8')).decode('utf-8'),
            _pfx + '_16': base64.b64encode(top_titles.encode('utf-8')).decode('utf-8'),
        }
            
        que = Queue.Queue()
        t = Thread(target=lambda q, arg1, arg2, arg3: q.put(sendBridge(arg1, arg2, arg3)), args=(que, bridgeData, 'NewsSystemTemplate_DatabaseSchema', sendData))
        t.start()
        print(f"[openApi1] Processed {len(hits)} hits and queued sendBridge")
    except Exception as e:
        print("[openApi1 error]:", e)

if __name__ == '__main__':
    go()

#End of bot code
