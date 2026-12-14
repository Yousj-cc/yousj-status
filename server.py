#!/usr/bin/env python3
"""Yousj Status - global outage early-warning aggregator.

Design rules (from owner):
- Backend polls upstream on its own schedule and caches to disk/SQLite.
  Frontend/API only ever reads the cache; a user refresh never triggers
  an upstream fetch (avoids rate limits / IP bans).
- Probe false-positive filter: 1-2 consecutive failures = degraded (yellow),
  >=3 consecutive failures = down (red). Recovery needs 2 consecutive
  successes before turning green again.
- Every probe has a hard timeout; one stuck target never blocks the page.
- Only real measured data. Unreachable sources are labelled as such.
"""
import json, os, re, sqlite3, threading, time, html, socket, ssl, ipaddress
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import urllib.request, urllib.error, urllib.parse

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE, "status.db")
CACHE = os.path.join(BASE, "cache.json")
PORT = int(os.environ.get("YOUSJ_STATUS_PORT", "18744"))
PROBE_INTERVAL = 90          # seconds between probe rounds
OFFICIAL_INTERVAL = 180      # official status APIs
AGG_INTERVAL = 300           # outage.report aggregator pages
DD_INTERVAL = 900            # downdetector attempt (currently 403-blocked)
HARD_TIMEOUT = 8             # per-probe hard timeout, seconds
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36",
      "Accept": "application/json,text/html;q=0.9,*/*;q=0.8",
      "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"}

# id, name, english, category, probe_url, official(kind,url)|None, outage_slug, dd_slug, meta_flag
# categories: social messaging ai cloud entertainment china ours
S = []
def add(*a): S.append(a)
# --- Meta family first (owner focus) ---
add("muse","Muse","Muse","ai","https://muse.ai/",None,"muse","muse",1)
add("facebook","Facebook","Facebook","social","https://www.facebook.com/",None,"facebook","facebook",1)
add("instagram","Instagram","Instagram","social","https://www.instagram.com/",None,"instagram","instagram",1)
add("whatsapp","WhatsApp","WhatsApp","messaging","https://www.whatsapp.com/",None,"whatsapp","whatsapp",1)
add("threads","Threads","Threads","social","https://www.threads.net/",None,"threads","threads",1)
add("messenger","Messenger","Messenger","messaging","https://www.messenger.com/",None,"facebook-messenger","messenger",1)
# --- social / messaging ---
add("tiktok","TikTok","TikTok","social","https://www.tiktok.com/",None,"tiktok","tiktok",0)
add("x","X (Twitter)","X","social","https://x.com/",None,"twitter","twitter",0)
add("telegram","Telegram","Telegram","messaging","https://telegram.org/",None,"telegram","telegram",0)
add("discord","Discord","Discord","messaging","https://discord.com/",("statuspage","https://discordstatus.com/api/v2/status.json"),"discord","discord",0)
add("reddit","Reddit","Reddit","social","https://www.reddit.com/",("statuspage","https://www.redditstatus.com/api/v2/status.json"),"reddit","reddit",0)
add("pinterest","Pinterest","Pinterest","social","https://www.pinterest.com/",None,"pinterest","pinterest",0)
add("snapchat","Snapchat","Snapchat","social","https://www.snapchat.com/",None,"snapchat","snapchat",0)
add("linkedin","LinkedIn","LinkedIn","social","https://www.linkedin.com/",None,"linkedin","linkedin",0)
add("zoom","Zoom","Zoom","messaging","https://zoom.us/",("statuspage","https://status.zoom.us/api/v2/status.json"),"zoom","zoom",0)
add("slack","Slack","Slack","messaging","https://slack.com/",("slack","https://slack-status.com/api/v2.0.0/current"),"slack","slack",0)
# --- AI ---
add("chatgpt","ChatGPT / OpenAI","ChatGPT","ai","https://chatgpt.com/",("statuspage","https://status.openai.com/api/v2/status.json"),"chatgpt","openai",0)
add("claude","Claude","Claude","ai","https://claude.ai/",("statuspage","https://status.claude.com/api/v2/status.json"),"claude","anthropic",0)
add("gemini","Gemini","Gemini","ai","https://gemini.google.com/",None,"google-gemini","google-gemini",0)
add("perplexity","Perplexity","Perplexity","ai","https://www.perplexity.ai/",None,"perplexity","perplexity",0)
add("huggingface","Hugging Face","Hugging Face","ai","https://huggingface.co/",None,"hugging-face","hugging-face",0)
# --- cloud / dev / big tech ---
add("google","Google","Google","cloud","https://www.google.com/",("google","https://www.google.com/appsstatus/dashboard/incidents.json"),"google","google",0)
add("youtube","YouTube","YouTube","entertainment","https://www.youtube.com/",None,"youtube","youtube",0)
add("gmail","Gmail","Gmail","cloud","https://mail.google.com/",None,"gmail","gmail",0)
add("gcp","Google Cloud","Google Cloud","cloud","https://cloud.google.com/",("google","https://status.cloud.google.com/incidents.json"),"google-cloud","google-cloud",0)
add("aws","AWS","AWS","cloud","https://aws.amazon.com/",("aws","https://health.aws.amazon.com/public/currentevents"),"amazon-web-services","amazon-web-services",0)
add("azure","Microsoft Azure","Azure","cloud","https://azure.status.microsoft/en-us/status",None,"microsoft-azure","microsoft-azure",0)
add("microsoft365","Microsoft 365","Microsoft 365","cloud","https://www.microsoft.com/en-us/microsoft-365",None,"microsoft-365","microsoft-365",0)
add("outlook","Outlook","Outlook","cloud","https://outlook.live.com/",None,"outlook","outlook",0)
add("apple","Apple 服务","Apple","cloud","https://www.apple.com/",("apple","https://www.apple.com/support/systemstatus/data/system_status_en_US.js"),"apple","apple",0)
add("cloudflare","Cloudflare","Cloudflare","cloud","https://www.cloudflare.com/",("statuspage","https://www.cloudflarestatus.com/api/v2/status.json"),"cloudflare","cloudflare",0)
add("github","GitHub","GitHub","cloud","https://github.com/",("statuspage","https://www.githubstatus.com/api/v2/status.json"),"github","github",0)
add("gitlab","GitLab","GitLab","cloud","https://gitlab.com/",None,"gitlab","gitlab",0)
add("digitalocean","DigitalOcean","DigitalOcean","cloud","https://www.digitalocean.com/",("statuspage","https://status.digitalocean.com/api/v2/status.json"),"digitalocean","digitalocean",0)
add("vercel","Vercel","Vercel","cloud","https://vercel.com/",("statuspage","https://www.vercel-status.com/api/v2/status.json"),"vercel","vercel",0)
add("oracle","Oracle Cloud","Oracle Cloud","cloud","https://www.oracle.com/cloud/",("statuspage","https://ocistatus.oraclecloud.com/api/v2/status.json"),"oracle-cloud","oracle",0)
add("docker","Docker","Docker","cloud","https://www.docker.com/",("statuspage","https://www.dockerstatus.com/api/v2/status.json"),"docker","docker",0)
add("npm","npm","npm","cloud","https://www.npmjs.com/",("statuspage","https://status.npmjs.org/api/v2/status.json"),"npm","npm",0)
add("pypi","PyPI","PyPI","cloud","https://pypi.org/",("statuspage","https://status.python.org/api/v2/status.json"),"pypi","pypi",0)
add("atlassian","Atlassian","Atlassian","cloud","https://www.atlassian.com/",("statuspage","https://status.atlassian.com/api/v2/status.json"),"atlassian","atlassian",0)
add("figma","Figma","Figma","cloud","https://www.figma.com/",("statuspage","https://status.figma.com/api/v2/status.json"),"figma","figma",0)
add("dropbox","Dropbox","Dropbox","cloud","https://www.dropbox.com/",("statuspage","https://status.dropbox.com/api/v2/status.json"),"dropbox","dropbox",0)
add("notion","Notion","Notion","cloud","https://www.notion.so/",None,"notion","notion",0)
add("shopify","Shopify","Shopify","cloud","https://www.shopify.com/",("statuspage","https://www.shopifystatus.com/api/v2/status.json"),"shopify","shopify",0)
add("coinbase","Coinbase","Coinbase","cloud","https://www.coinbase.com/",("statuspage","https://status.coinbase.com/api/v2/status.json"),"coinbase","coinbase",0)
add("twilio","Twilio","Twilio","cloud","https://www.twilio.com/",("statuspage","https://status.twilio.com/api/v2/status.json"),"twilio","twilio",0)
add("binance","Binance","Binance","cloud","https://www.binance.com/",None,"binance","binance",0)
add("paypal","PayPal","PayPal","cloud","https://www.paypal.com/",None,"paypal","paypal",0)
add("amazon","Amazon","Amazon","cloud","https://www.amazon.com/",None,"amazon","amazon",0)
add("wikipedia","Wikipedia","Wikipedia","cloud","https://www.wikipedia.org/",None,"wikipedia","wikipedia",0)
add("bing","Bing","Bing","cloud","https://www.bing.com/",None,"bing","bing",0)
# --- entertainment ---
add("netflix","Netflix","Netflix","entertainment","https://www.netflix.com/",None,"netflix","netflix",0)
add("spotify","Spotify","Spotify","entertainment","https://open.spotify.com/",None,"spotify","spotify",0)
add("steam","Steam","Steam","entertainment","https://store.steampowered.com/",("steam","https://api.steampowered.com/ISteamWebAPIUtil/GetServerInfo/v1/"),"steam","steam",0)
add("epic","Epic Games","Epic Games","entertainment","https://www.epicgames.com/",("statuspage","https://status.epicgames.com/api/v2/status.json"),"epic-games","epic-games",0)
add("playstation","PlayStation","PlayStation","entertainment","https://www.playstation.com/",None,"playstation-network","playstation-network",0)
add("twitch","Twitch","Twitch","entertainment","https://www.twitch.tv/",None,"twitch","twitch",0)
add("disneyplus","Disney+","Disney+","entertainment","https://www.disneyplus.com/",None,"disney-plus","disney-plus",0)
# --- China (domestic) ---
add("wechat","微信","WeChat","china","https://weixin.qq.com/",None,None,None,0)
add("qq","QQ","QQ","china","https://im.qq.com/",None,None,None,0)
add("tencent-cloud","腾讯云","Tencent Cloud","china","https://cloud.tencent.com/",("tencent","https://status.cloud.tencent.com/"),None,None,0)
add("tencent-meeting","腾讯会议","Tencent Meeting","china","https://meeting.tencent.com/",None,None,None,0)
add("alipay","支付宝","Alipay","china","https://www.alipay.com/",None,None,None,0)
add("taobao","淘宝","Taobao","china","https://www.taobao.com/",None,None,None,0)
add("tmall","天猫","Tmall","china","https://www.tmall.com/",None,None,None,0)
add("aliyun","阿里云","Alibaba Cloud","china","https://www.aliyun.com/",None,None,None,0)
add("dingtalk","钉钉","DingTalk","china","https://www.dingtalk.com/",None,None,None,0)
add("xianyu","闲鱼","Xianyu","china","https://www.goofish.com/",None,None,None,0)
add("douyin","抖音","Douyin","china","https://www.douyin.com/",None,None,None,0)
add("toutiao","今日头条","Toutiao","china","https://www.toutiao.com/",None,None,None,0)
add("feishu","飞书","Feishu","china","https://www.feishu.cn/",None,None,None,0)
add("volcengine","火山引擎","Volcengine","china","https://www.volcengine.com/",None,None,None,0)
add("doubao","豆包","Doubao","china","https://www.doubao.com/",None,None,None,0)
add("baidu","百度搜索","Baidu","china","https://www.baidu.com/",None,None,None,0)
add("baidu-pan","百度网盘","Baidu Netdisk","china","https://pan.baidu.com/",None,None,None,0)
add("wenxin","文心一言","ERNIE Bot","china","https://yiyan.baidu.com/",None,None,None,0)
add("baidu-cloud","百度智能云","Baidu AI Cloud","china","https://cloud.baidu.com/",None,None,None,0)
add("kuaishou","快手","Kuaishou","china","https://live.kuaishou.com/",None,None,None,0)
add("bilibili","哔哩哔哩","Bilibili","china","https://www.bilibili.com/",None,None,None,0)
add("weibo","微博","Weibo","china","https://weibo.com/",None,None,None,0)
add("jd","京东","JD.com","china","https://www.jd.com/",None,None,None,0)
add("pinduoduo","拼多多","Pinduoduo","china","https://mobile.yangkeduo.com/",None,None,None,0)
add("meituan","美团","Meituan","china","https://www.meituan.com/",None,None,None,0)
add("eleme","淘宝闪购","Taobao Shangou","china","https://shangou.taobao.com/",None,None,None,0)
add("netease-music","网易云音乐","NetEase Music","china","https://music.163.com/",None,None,None,0)
add("netease-mail","网易邮箱","NetEase Mail","china","https://mail.163.com/",None,None,None,0)
add("xiaomi-shop","小米商城","Xiaomi Shop","china","https://www.mi.com/",None,None,None,0)
add("mijia","米家","Mi Home","china","https://home.mi.com/",None,None,None,0)
add("xiaomi-cloud","小米云","Mi Cloud","china","https://i.mi.com/",None,None,None,0)
add("huawei-cloud","华为云","Huawei Cloud","china","https://www.huaweicloud.com/",None,None,None,0)
add("deepseek","DeepSeek","DeepSeek","china","https://chat.deepseek.com/",None,None,None,0)
add("kimi","Kimi","Kimi","china","https://www.kimi.com/",None,None,None,0)
add("qianwen","千问","Qianwen","china","https://www.qianwen.com/",None,None,None,0)
add("zhipu","智谱清言","ChatGLM","china","https://chatglm.cn/",None,None,None,0)
add("minimax","MiniMax","MiniMax","china","https://www.minimaxi.com/",None,None,None,0)
add("12306","12306","12306","china","https://www.12306.cn/",None,None,None,0)
add("china-mobile","中国移动","China Mobile","china","https://wap.10086.cn/",None,None,None,0)
add("china-telecom","中国电信","China Telecom","china","https://www.189.cn/",None,None,None,0)
add("china-unicom","中国联通","China Unicom","china","https://www.10010.com/",None,None,None,0)
# --- ours ---
add("yousj","Yousj 主站","Yousj","ours","https://yousj.cc/",None,None,None,0)
add("yousj-api","Yousj API","Yousj API","ours","https://api.yousj.cc/health",None,None,None,0)
add("yousj-share","Yousj 传文件","Yousj Share","ours","https://share.yousj.cc/",None,None,None,0)
add("yousj-ipcheck","Yousj IP检测","Yousj IPCheck","ours","https://ipcheck.yousj.cc/",None,None,None,0)
add("yousj-chat","Yousj 聊天","Yousj Chat","ours","https://chat.yousj.cc/",None,None,None,0)

SERVICES = {s[0]: s for s in S}
LOCK = threading.Lock()
STATE = {}          # id -> dict (merged view, served from cache)
META = {"updated_at": 0, "probe_round_at": 0, "official_at": 0, "agg_at": 0,
        "downdetector": {"reachable": False, "checked_at": 0, "note": "尚未检测"},
        "aggregator": {"reachable": False, "checked_at": 0, "note": "尚未检测"},
        "started_at": int(time.time())}

def db():
    c = sqlite3.connect(DB, timeout=10)
    c.execute("CREATE TABLE IF NOT EXISTS probes(ts INT, sid TEXT, ok INT, latency INT, code INT)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_p ON probes(sid, ts)")
    c.execute("CREATE TABLE IF NOT EXISTS events(ts INT, sid TEXT, frm TEXT, dst TEXT, note TEXT)")
    c.execute("CREATE TABLE IF NOT EXISTS svc_state(sid TEXT PRIMARY KEY, state TEXT, cfail INT, cok INT, since INT)")
    c.execute("CREATE TABLE IF NOT EXISTS reports(ts INT, sid TEXT, who TEXT)")
    c.execute("CREATE TABLE IF NOT EXISTS hidden_services(sid TEXT PRIMARY KEY, ts INT, by_email TEXT)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_r ON reports(sid, ts)")
    return c

def fetch(url, timeout=HARD_TIMEOUT, limit=262144):
    """Return (code, body_bytes, latency_ms). HTTPError still returns its code."""
    t = time.time()
    req = urllib.request.Request(url, headers=UA)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read(limit)
            return r.status, body, int((time.time() - t) * 1000)
    except urllib.error.HTTPError as e:
        try: body = e.read(8192)
        except Exception: body = b""
        return e.code, body, int((time.time() - t) * 1000)

def probe_one(svc):
    sid, url = svc[0], svc[4]
    try:
        code, _body, lat = fetch(url)
        # Any HTTP response < 500 proves the service edge is alive
        # (400/403/412 etc. are bot walls, not outages). 5xx = failure.
        ok = code < 500
        return sid, ok, lat, code, "" if ok else f"HTTP {code}"
    except Exception as e:
        return sid, False, None, 0, type(e).__name__

def official_one(svc):
    sid, off = svc[0], svc[5]
    if not off: return sid, None
    kind, url = off
    try:
        code, body, _lat = fetch(url, timeout=10, limit=1048576)
        if code >= 400: return sid, {"state": "unknown", "desc": f"官方源 HTTP {code}", "at": int(time.time())}
        now = int(time.time())
        if kind == "statuspage":
            d = json.loads(body); ind = d.get("status", {}).get("indicator", "none")
            desc = d.get("status", {}).get("description", "")
            st = {"none": "ok", "minor": "degraded", "maintenance": "degraded",
                  "major": "down", "critical": "down"}.get(ind, "unknown")
            return sid, {"state": st, "desc": desc, "at": now}
        if kind == "google":
            d = json.loads(body)
            active = [i for i in d if not i.get("end")]
            if active:
                sev = str(active[0].get("severity", "")).lower()
                return sid, {"state": "down" if sev == "high" else "degraded",
                             "desc": f"{len(active)} 个进行中事件", "at": now}
            return sid, {"state": "ok", "desc": "无进行中事件", "at": now}
        if kind == "aws":
            d = json.loads(body)
            active = []
            for ev in d:
                try: age = now - int(ev.get("date", 0))
                except Exception: age = 10**9
                if age < 7 * 86400 and str(ev.get("status")) in ("1", "2"):
                    active.append(ev)
            if active:
                return sid, {"state": "degraded", "desc": f"{len(active)} 个区域事件", "at": now}
            return sid, {"state": "ok", "desc": "无进行中区域事件", "at": now}
        if kind == "apple":
            d = json.loads(body)
            bad = [s for s in d.get("services", []) if s.get("events")]
            if bad:
                return sid, {"state": "degraded", "desc": f"{len(bad)} 个服务有事件", "at": now}
            return sid, {"state": "ok", "desc": "全部服务正常", "at": now}
        if kind == "slack":
            d = json.loads(body)
            inc = [i for i in d.get("active_incidents", []) if i.get("type") == "incident"]
            if inc:
                return sid, {"state": "degraded", "desc": inc[0].get("title", "")[:80], "at": now}
            return sid, {"state": "ok", "desc": "无进行中故障", "at": now}
        if kind == "steam":
            d = json.loads(body)
            return sid, {"state": "ok" if d.get("servertime") else "unknown",
                         "desc": "Steam API 响应正常", "at": now}
        if kind == "tencent":
            txt = body.decode("utf-8", "ignore")
            m = re.search(r"正常:\s*(\d+).*?提示:\s*(\d+).*?异常:\s*(\d+)", txt, re.S)
            if m:
                warn, bad = int(m.group(2)), int(m.group(3))
                st = "down" if bad else ("degraded" if warn else "ok")
                return sid, {"state": st, "desc": f"健康看板 提示{warn} 异常{bad}", "at": now}
            return sid, {"state": "unknown", "desc": "健康看板解析失败", "at": now}
    except Exception as e:
        return sid, {"state": "unknown", "desc": f"官方源不可达({type(e).__name__})", "at": int(time.time())}
    return sid, None

def agg_one(svc):
    """outage.report per-service page: user-report signal (Downdetector alternative)."""
    sid, slug = svc[0], svc[6]
    if not slug: return sid, None
    try:
        code, body, _ = fetch(f"https://outage.report/{slug}", timeout=10, limit=524288)
        if code >= 400: return sid, {"state": "unknown", "desc": f"聚合源 HTTP {code}", "at": int(time.time())}
        txt = body.decode("utf-8", "ignore")
        txt = re.sub(r"<script.*?</script>", "", txt, flags=re.S)
        txt = re.sub(r"<style.*?</style>", "", txt, flags=re.S)
        txt = html.unescape(re.sub(r"<[^>]+>", "\n", txt))
        lines = [l.strip() for l in txt.splitlines() if l.strip()]
        status_line = ""
        for i, l in enumerate(lines):
            if l.lower().startswith("is ") and l.endswith("down?") and i + 1 < len(lines):
                status_line = lines[i + 1]; break
        low = status_line.lower()
        if "possible problems" in low or "early indications" in low:
            st, desc = "degraded", "用户报告出现异常迹象"
        elif "outage" in low or "down" in low or "problems" in low:
            st, desc = "down", status_line[:80]
        elif "no problems" in low or "all quiet" in low or "operational" in low or "no outage" in low:
            st, desc = "ok", "用户报告无异常"
        else:
            st, desc = "unknown", status_line[:80] or "聚合源无结论"
        # signal counts if present
        sig = None
        for i, l in enumerate(lines):
            if l == "Signals" and i + 2 < len(lines):
                m = re.match(r"^(\d+)$", lines[i + 2])
                if m: sig = int(m.group(1))
                break
        return sid, {"state": st, "desc": desc, "reports_1h": sig, "at": int(time.time())}
    except Exception as e:
        return sid, {"state": "unknown", "desc": f"聚合源不可达({type(e).__name__})", "at": int(time.time())}

RANK = {"ok": 0, "unknown": 1, "degraded": 2, "down": 3}
def worst(*states):
    known = [s for s in states if s and s != "unknown"]
    if not known: return "unknown"
    return max(known, key=lambda s: RANK[s])

def load_persisted():
    c = db()
    rows = {r[0]: r[1:] for r in c.execute("SELECT sid,state,cfail,cok,since FROM svc_state")}
    c.close(); return rows

def save_cache():
    data = {"meta": META, "services": [STATE[s[0]] for s in S if s[0] in STATE]}
    tmp = CACHE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f: json.dump(data, f, ensure_ascii=False)
    os.replace(tmp, CACHE)
    return data

def uptime_and_trend(c, sid, now):
    since = now - 86400
    rows = c.execute("SELECT ok,latency FROM probes WHERE sid=? AND ts>=? ORDER BY ts", (sid, since)).fetchall()
    if not rows: return None, [], 0
    up = round(100.0 * sum(r[0] for r in rows) / len(rows), 2)
    trend = [r[1] if r[1] is not None else -1 for r in rows[-30:]]
    # down seconds estimate: failed probes * interval
    down_s = sum(1 for r in rows if not r[0]) * PROBE_INTERVAL
    return up, trend, down_s

def probe_round(persisted):
    now = int(time.time())
    with ThreadPoolExecutor(max_workers=16) as ex:
        results = list(ex.map(probe_one, S))
    c = db()
    for sid, ok, lat, code, err in results:
        c.execute("INSERT INTO probes VALUES(?,?,?,?,?)", (now, sid, 1 if ok else 0, lat, code))
        prev_state, cfail, cok, since = persisted.get(sid, ("unknown", 0, 0, now))
        if ok:
            cok, cfail = cok + 1, 0
            # recovery hysteresis: need 2 consecutive successes to go green
            if prev_state in ("down", "degraded") and cok < 2:
                state = "degraded"
            else:
                state = "degraded" if (lat and lat > 5000) else "ok"
        else:
            cfail, cok = cfail + 1, 0
            state = "down" if cfail >= 3 else "degraded"
        if state != prev_state:
            c.execute("INSERT INTO events VALUES(?,?,?,?,?)",
                      (now, sid, prev_state, state, err or (f"{lat}ms" if lat else "")))
            since = now
        persisted[sid] = (state, cfail, cok, since)
        c.execute("INSERT OR REPLACE INTO svc_state VALUES(?,?,?,?,?)", (sid, state, cfail, cok, since))
        with LOCK:
            e = STATE.setdefault(sid, {})
            e.update({"probe_state": state, "latency_ms": lat, "http_code": code,
                      "consec_fail": cfail, "consec_ok": cok, "probe_at": now,
                      "probe_err": err, "since": since})
    c.execute("DELETE FROM probes WHERE ts < ?", (now - 30 * 86400,))
    c.execute("DELETE FROM events WHERE ts < ?", (now - 30 * 86400,))
    c.commit()
    with LOCK:
        for sid in STATE:
            up, trend, down_s = uptime_and_trend(c, sid, now)
            STATE[sid].update({"uptime24": up, "trend": trend, "down_seconds24": down_s})
        META["probe_round_at"] = now; META["updated_at"] = now
        refresh_merged(); save_cache()
    c.close()

REPORT_WINDOW = 1800  # 30 minutes, then decays to zero

def hidden_ids():
    c = db()
    rows = c.execute("SELECT sid,ts,by_email FROM hidden_services").fetchall()
    c.close()
    return {r[0]: {"id": r[0], "hidden_at": r[1], "by": r[2],
                   "name": SERVICES.get(r[0], (r[0], r[0]))[1]} for r in rows}

def auth_user(cookie_header):
    """Validate the SSO cookie against the auth service (server-side)."""
    if not cookie_header or "yousj_session=" not in cookie_header:
        return None
    try:
        req = urllib.request.Request("http://127.0.0.1:18743/auth/me",
                                     headers={"Cookie": cookie_header})
        with urllib.request.urlopen(req, timeout=4) as r:
            return json.loads(r.read(4096))
    except Exception:
        return None
def refresh_report_counts():
    now = int(time.time())
    c = db()
    c.execute("DELETE FROM reports WHERE ts < ?", (now - REPORT_WINDOW,))
    rows = c.execute("SELECT sid, COUNT(DISTINCT who) FROM reports WHERE ts>=? GROUP BY sid",
                     (now - REPORT_WINDOW,)).fetchall()
    c.commit(); c.close()
    counts = dict(rows)
    for s in S:
        STATE.setdefault(s[0], {})["user_reports"] = counts.get(s[0], 0)
    return counts

def refresh_merged():
    refresh_report_counts()
    for s in S:
        e = STATE.setdefault(s[0], {})
        e.update({"id": s[0], "name": s[1], "en": s[2], "cat": s[3], "url": s[4],
                  "meta_family": bool(s[8]),
                  "dd_url": f"https://downdetector.com/status/{s[7]}/" if s[7] else None})
        off = (e.get("official") or {}).get("state")
        agg = (e.get("aggregator") or {}).get("state")
        probe = e.get("probe_state")
        # Official down/degraded is authoritative. Aggregator "possible
        # problems" alone only yellows when probe also unhappy, to avoid
        # stale user-report noise painting everything yellow.
        if off in ("down", "degraded"):
            final = worst(off, probe)
        elif agg == "down":
            final = worst("degraded", probe) if probe == "ok" else worst(agg, probe)
        elif agg == "degraded" and probe in ("degraded", "down"):
            final = probe
        else:
            final = probe or worst(off, agg)
        # user feedback signal: >=3 distinct people in 30min = red, 1-2 = yellow
        n = e.get("user_reports", 0)
        ustate = "down" if n >= 3 else ("degraded" if n >= 1 else "ok")
        e["user_state"] = ustate
        final = worst(final, ustate) if n else final
        e["state"] = final or "unknown"
        e["severity"] = {"down": 3, "degraded": 2, "unknown": 1, "ok": 0}[e["state"]]
        triggers = []
        if probe in ("down", "degraded"): triggers.append("自测" + ("故障" if probe == "down" else "异常"))
        if off in ("down", "degraded"): triggers.append("官方" + ("故障" if off == "down" else "异常"))
        if agg == "down" or (agg == "degraded" and probe in ("degraded", "down")):
            triggers.append("用户报告聚合" + ("故障" if agg == "down" else "异常"))
        if n: triggers.append(f"本站反馈{n}人")
        e["triggers"] = triggers
        srcs = ["自测"]
        if s[5]: srcs.append("官方")
        if s[6]: srcs.append("用户报告聚合")
        srcs.append("本站反馈")
        e["sources"] = srcs

def official_round():
    targets = [s for s in S if s[5]]
    with ThreadPoolExecutor(max_workers=12) as ex:
        for sid, res in ex.map(official_one, targets):
            if res:
                with LOCK: STATE.setdefault(sid, {})["official"] = res
    with LOCK:
        META["official_at"] = int(time.time()); META["updated_at"] = int(time.time())
        refresh_merged(); save_cache()

def agg_round():
    targets = [s for s in S if s[6]]
    ok_any = False
    with ThreadPoolExecutor(max_workers=6) as ex:
        for sid, res in ex.map(agg_one, targets):
            if res:
                if res["state"] != "unknown": ok_any = True
                with LOCK: STATE.setdefault(sid, {})["aggregator"] = res
    with LOCK:
        META["agg_at"] = int(time.time()); META["updated_at"] = int(time.time())
        META["aggregator"] = {"reachable": ok_any, "checked_at": int(time.time()),
                              "note": "outage.report 用户报告聚合" if ok_any else "聚合源暂不可达"}
        refresh_merged(); save_cache()

def dd_round():
    try:
        code, _b, _l = fetch("https://downdetector.com/", timeout=10)
        reachable = code < 400
        note = "Downdetector 可达" if reachable else f"Downdetector 返回 HTTP {code}（机器人墙），已降级为外链+用户报告聚合源"
    except Exception as e:
        reachable, note = False, f"Downdetector 不可达({type(e).__name__})，已降级为外链+用户报告聚合源"
    with LOCK:
        META["downdetector"] = {"reachable": reachable, "checked_at": int(time.time()), "note": note}
        save_cache()

def worker():
    persisted = load_persisted()
    with LOCK:
        for s in S:
            st, cf, co, since = persisted.get(s[0], ("unknown", 0, 0, int(time.time())))
            STATE[s[0]] = {"probe_state": st, "consec_fail": cf, "consec_ok": co, "since": since}
        refresh_merged()
    # first rounds immediately, then on schedule; each source isolated
    schedule = [(0, probe_round, (persisted,)), (0, official_round, ()), (5, agg_round, ()), (10, dd_round, ())]
    next_at = {id(fn): t for t, fn, _ in schedule}
    intervals = {id(probe_round): PROBE_INTERVAL, id(official_round): OFFICIAL_INTERVAL,
                 id(agg_round): AGG_INTERVAL, id(dd_round): DD_INTERVAL}
    start = time.time()
    while True:
        now = time.time() - start
        for _t, fn, args in schedule:
            if now >= next_at[id(fn)]:
                next_at[id(fn)] = now + intervals[id(fn)]
                try: fn(*args)
                except Exception as e: print("round error", fn.__name__, e, flush=True)
        time.sleep(2)

def events_list(limit=60):
    c = db()
    rows = c.execute("SELECT ts,sid,frm,dst,note FROM events ORDER BY ts DESC LIMIT ?", (limit,)).fetchall()
    c.close()
    return [{"ts": r[0], "id": r[1], "name": SERVICES.get(r[1], (r[1], r[1]))[1],
             "from": r[2], "to": r[3], "note": r[4]} for r in rows]

def badge_svg(sid):
    with LOCK: e = STATE.get(sid, {})
    st = e.get("state", "unknown")
    label = {"ok": "正常", "degraded": "异常", "down": "故障", "unknown": "未知"}[st]
    color = {"ok": "#3f9e4d", "degraded": "#d9a514", "down": "#d64545", "unknown": "#777"}[st]
    name = html.escape(e.get("name", sid))
    return (f'<svg xmlns="http://www.w3.org/2000/svg" width="170" height="20">'
            f'<rect width="170" height="20" rx="4" fill="#1c1a12"/>'
            f'<circle cx="12" cy="10" r="5" fill="{color}"/>'
            f'<text x="24" y="14" font-family="sans-serif" font-size="11" fill="#f5efe0">{name} · {label}</text></svg>')

def rss():
    items = ""
    for ev in events_list(40):
        when = time.strftime("%a, %d %b %Y %H:%M:%S +0800", time.localtime(ev["ts"]))
        items += (f"<item><title>{html.escape(ev['name'])}: {ev['from']} → {ev['to']}</title>"
                  f"<pubDate>{when}</pubDate><guid>{ev['ts']}-{ev['id']}</guid>"
                  f"<description>{html.escape(ev['note'] or '')}</description></item>")
    return ('<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel>'
            "<title>Yousj 全球故障预警</title><link>https://yousj.cc/status/</link>"
            "<description>服务状态变化事件</description>" + items + "</channel></rss>")

# ---------- check any service / website (owner search) ----------
CHECK_CACHE = {}
CHECK_RATE = {}
CHECK_SEM = threading.Semaphore(4)

def public_host(host):
    """Resolve and ensure every address is public (SSRF guard)."""
    if host in ("localhost",) or host.endswith((".local", ".internal", ".lan", ".home")):
        return None, "内网域名不允许查询"
    try:
        infos = socket.getaddrinfo(host, 443, proto=socket.IPPROTO_TCP)
    except Exception as e:
        return None, f"DNS 解析失败({type(e).__name__})"
    ips = sorted({i[4][0] for i in infos})
    for ip in ips:
        a = ipaddress.ip_address(ip)
        if a.is_private or a.is_loopback or a.is_link_local or a.is_multicast or a.is_reserved or a.is_unspecified:
            return None, "目标解析到内网/保留地址，已拦截"
    return ips, ""

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k): return None

def http_probe(url, timeout=6):
    """One probe hop; returns dict, follows nothing itself."""
    t = time.time()
    opener = urllib.request.build_opener(NoRedirect)
    req = urllib.request.Request(url, headers=UA)
    try:
        with opener.open(req, timeout=timeout) as r:
            r.read(4096)
            return {"code": r.status, "latency_ms": int((time.time()-t)*1000),
                    "location": r.headers.get("Location", "")}
    except urllib.error.HTTPError as e:
        return {"code": e.code, "latency_ms": int((time.time()-t)*1000),
                "location": e.headers.get("Location", "") if e.headers else ""}
    except Exception as e:
        return {"code": 0, "latency_ms": int((time.time()-t)*1000), "error": type(e).__name__}

def tls_info(host):
    try:
        ctx = ssl.create_default_context()
        with socket.create_connection((host, 443), timeout=6) as sock:
            with ctx.wrap_socket(sock, server_hostname=host) as ss:
                cert = ss.getpeercert()
        exp = ssl.cert_time_to_seconds(cert["notAfter"])
        issuer = dict(x[0] for x in cert.get("issuer", []))
        return {"expires_at": int(exp), "days_left": int((exp - time.time()) // 86400),
                "issuer": issuer.get("organizationName") or issuer.get("commonName", "")}
    except Exception as e:
        return {"error": type(e).__name__}

def web_reports(query):
    """Recent outage reports/news via public search (cached by caller)."""
    q = urllib.parse.quote(f"{query} down outage 故障")
    try:
        code, body, _ = fetch(f"https://html.duckduckgo.com/html/?q={q}", timeout=10, limit=262144)
        if code >= 400: return [], f"公开搜索返回 HTTP {code}"
        txt = body.decode("utf-8", "ignore")
        out = []
        for m in re.finditer(r'class="result__a"[^>]*href="([^"]+)"[^>]*>(.*?)</a>', txt):
            href = html.unescape(m.group(1))
            mm = re.search(r"uddg=([^&]+)", href)
            if mm: href = urllib.parse.unquote(mm.group(1))
            title = html.unescape(re.sub(r"<[^>]+>", "", m.group(2))).strip()
            if title and href.startswith("http"):
                out.append({"title": title[:120], "url": href})
            if len(out) >= 6: break
        return out, "" if out else "暂无近期故障报告"
    except Exception as e:
        return [], f"公开搜索不可达({type(e).__name__})"

def check_target(raw):
    raw = (raw or "").strip()[:200]
    if not raw: return {"error": "请输入服务名或域名"}, 400
    now = int(time.time())
    cache_key = raw.lower()
    hit = CHECK_CACHE.get(cache_key)
    if hit and now - hit[0] < 600:
        return hit[1], 200
    # known service by name/id?
    known = None
    for s in S:
        if raw.lower() in (s[0], s[1].lower(), s[2].lower()):
            known = s; break
    if raw.lower() in ("localhost",) or raw.lower().endswith((".local", ".internal", ".lan")):
        return {"query": raw, "verdict": "blocked", "verdict_text": "内网地址不允许查询", "checked_at": now}, 200
    host = None
    if known:
        host = urllib.parse.urlparse(known[4]).hostname
    else:
        cand = re.sub(r"^https?://", "", raw, flags=re.I).split("/")[0].split("?")[0].split(":")[0].strip().lower()
        cand = cand.rstrip(".")
        if re.fullmatch(r"[a-z0-9\-\.]+", cand) and "." in cand and not cand.startswith((".", "-")):
            try: host = cand.encode("idna").decode()
            except Exception: host = None
        if not host:
            # treat as a name search only
            reports, note = web_reports(raw)
            res = {"query": raw, "known": None, "host": None, "verdict": "unknown",
                   "verdict_text": "没识别出域名，已按服务名搜索近期故障报告",
                   "reports": reports, "reports_note": note, "checked_at": now}
            CHECK_CACHE[cache_key] = (now, res)
            return res, 200
    t0 = time.time()
    ips, err = public_host(host)
    dns_ms = int((time.time() - t0) * 1000)
    if ips is None:
        res = {"query": raw, "host": host, "verdict": "blocked", "verdict_text": err,
               "dns": {"ok": False, "ms": dns_ms, "ips": []}, "checked_at": now}
        return res, 200
    # probe with redirect chain re-validated per hop, retry once on failure
    attempts = []
    for attempt in range(2):
        chain, url, final = [], f"https://{host}/", None
        for hop in range(4):
            r = http_probe(url)
            chain.append({"url": url, **r})
            final = r
            loc = r.get("location") or ""
            if r["code"] in (301, 302, 303, 307, 308) and loc:
                nxt = urllib.parse.urljoin(url, loc)
                nh = urllib.parse.urlparse(nxt).hostname or ""
                if urllib.parse.urlparse(nxt).scheme not in ("http", "https"):
                    break
                nips, nerr = public_host(nh)
                if nips is None:
                    chain.append({"url": nxt, "code": 0, "error": "跳转到内网地址已拦截"})
                    final = chain[-1]; break
                url = nxt; continue
            break
        attempts.append({"chain": chain, "final_code": final["code"],
                         "latency_ms": sum(c.get("latency_ms", 0) for c in chain)})
        if final["code"] and final["code"] < 500:
            break
        if attempt == 0: time.sleep(1)
    last = attempts[-1]
    code = last["final_code"]
    if code and code < 500 and last["latency_ms"] <= 5000:
        verdict, vtext = "ok", "从我们这边能打开，服务大概率没挂，可能是你本地网络/线路问题"
    elif code and code < 500:
        verdict, vtext = "degraded", "能打开但很慢，服务可能异常或跨境线路抖动"
    elif len(attempts) >= 2:
        verdict, vtext = "down", "连续两次探测都打不开/返回服务器错误，它可能真挂了（单点探测，仅供参考）"
    else:
        verdict, vtext = "degraded", "探测异常，建议稍后再查"
    tls = tls_info(host)
    if tls.get("days_left") is not None and tls["days_left"] < 0 and verdict == "ok":
        verdict, vtext = "degraded", "能打开但 TLS 证书已过期"
    reports, note = web_reports(known[2] if known else host)
    with LOCK:
        known_state = STATE.get(known[0]) if known else None
    res = {"query": raw, "host": host,
           "known": ({"id": known[0], "name": known[1], "state": (known_state or {}).get("state"),
                      "official": (known_state or {}).get("official"),
                      "aggregator": (known_state or {}).get("aggregator")} if known else None),
           "dns": {"ok": True, "ms": dns_ms, "ips": ips[:6]},
           "attempts": attempts, "tls": tls,
           "verdict": verdict, "verdict_text": vtext,
           "reports": reports, "reports_note": note, "checked_at": now,
           "share_url": f"https://yousj.cc/status/?q={urllib.parse.quote(raw)}"}
    CHECK_CACHE[cache_key] = (now, res)
    if len(CHECK_CACHE) > 300: CHECK_CACHE.clear()
    return res, 200

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def send_body(self, body, ctype, code=200, cache="public, max-age=15"):
        if isinstance(body, str): body = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", cache)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers(); self.wfile.write(body)
    def do_POST(self):
        p = self.path.split("?")[0]
        try:
            if p in ("/status/api/admin/hide", "/status/api/admin/restore"):
                user = auth_user(self.headers.get("Cookie") or "")
                if not user:
                    self.send_body('{"error":"未登录"}', "application/json; charset=utf-8", 401, cache="no-store"); return
                if not user.get("admin"):
                    self.send_body('{"error":"只有管理员能下架/恢复"}', "application/json; charset=utf-8", 403, cache="no-store"); return
                length = min(int(self.headers.get("Content-Length", 0)), 4096)
                data = json.loads(self.rfile.read(length) or b"{}")
                sid = str(data.get("id", ""))
                if sid not in SERVICES:
                    self.send_body('{"error":"服务不存在"}', "application/json; charset=utf-8", 400, cache="no-store"); return
                c = db()
                if p.endswith("/hide"):
                    c.execute("INSERT OR REPLACE INTO hidden_services VALUES(?,?,?)",
                              (sid, int(time.time()), user.get("email", "")))
                else:
                    c.execute("DELETE FROM hidden_services WHERE sid=?", (sid,))
                c.commit(); c.close()
                with LOCK:
                    refresh_merged(); save_cache()
                self.send_body(json.dumps({"ok": True, "id": sid,
                                           "hidden": p.endswith("/hide")}, ensure_ascii=False),
                               "application/json; charset=utf-8", cache="no-store")
                return
            if p != "/status/api/report":
                self.send_body("not found", "text/plain", 404); return
            length = min(int(self.headers.get("Content-Length", 0)), 4096)
            data = json.loads(self.rfile.read(length) or b"{}")
            sid = str(data.get("id", ""))
            fp = re.sub(r"[^a-zA-Z0-9]", "", str(data.get("fp", "")))[:64]
            if sid not in SERVICES or len(fp) < 8:
                self.send_body('{"error":"参数不对"}', "application/json; charset=utf-8", 400, cache="no-store"); return
            ip = self.headers.get("X-Real-IP", self.client_address[0])
            now = int(time.time())
            hist = [t for t in CHECK_RATE.get("r:" + ip, []) if now - t < 60]
            if len(hist) >= 20:
                self.send_body('{"error":"反馈太频繁"}', "application/json; charset=utf-8", 429, cache="no-store"); return
            hist.append(now); CHECK_RATE["r:" + ip] = hist
            import hashlib
            # dedupe identity = hash(ip + browser fingerprint); raw values never stored
            who = hashlib.sha256(f"{ip}|{fp}".encode()).hexdigest()
            c = db()
            dup = c.execute("SELECT 1 FROM reports WHERE sid=? AND who=? AND ts>=?",
                            (sid, who, now - REPORT_WINDOW)).fetchone()
            if not dup:
                c.execute("INSERT INTO reports VALUES(?,?,?)", (now, sid, who)); c.commit()
            c.close()
            with LOCK:
                refresh_merged(); save_cache()
                e = STATE.get(sid, {})
                out = {"ok": True, "duplicate": bool(dup), "user_reports": e.get("user_reports", 0),
                       "user_state": e.get("user_state"), "state": e.get("state")}
            self.send_body(json.dumps(out, ensure_ascii=False), "application/json; charset=utf-8", cache="no-store")
        except Exception as e:
            try: self.send_body(json.dumps({"error": str(e)}), "application/json", 500, cache="no-store")
            except Exception: pass
    def do_GET(self):
        p = self.path.split("?")[0]
        try:
            if p in ("/status/", "/status"):
                with open(os.path.join(BASE, "index.html"), "rb") as f: page = f.read()
                self.send_body(page, "text/html; charset=utf-8", cache="public, max-age=60")
            elif p == "/status/api.json":
                user = auth_user(self.headers.get("Cookie") or "")
                hidden = hidden_ids()
                with LOCK:
                    refresh_merged()
                    visible = [s for s in S if s[0] in STATE and s[0] not in hidden]
                    data = {"meta": META, "services": [STATE[s[0]] for s in visible],
                            "events": [e for e in events_list(60) if e["id"] not in hidden],
                            "admin": bool(user and user.get("admin")),
                            "counts": {k: sum(1 for s in visible if STATE.get(s[0], {}).get("state") == k)
                                       for k in ("ok", "degraded", "down", "unknown")}}
                    if user and user.get("admin"):
                        data["hidden_services"] = sorted(hidden.values(), key=lambda x: x["hidden_at"])
                self.send_body(json.dumps(data, ensure_ascii=False), "application/json; charset=utf-8", cache="no-store")
            elif p.startswith("/status/badge/") and p.endswith(".svg"):
                self.send_body(badge_svg(p[14:-4]), "image/svg+xml; charset=utf-8")
            elif p == "/status/feed.xml":
                self.send_body(rss(), "application/rss+xml; charset=utf-8")
            elif p == "/status/api/check":
                qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                ip = self.headers.get("X-Real-IP", self.client_address[0])
                now = int(time.time())
                hist = [t for t in CHECK_RATE.get(ip, []) if now - t < 60]
                if len(hist) >= 10:
                    self.send_body('{"error":"查询太频繁，请稍后再试"}', "application/json; charset=utf-8", 429, cache="no-store")
                elif not CHECK_SEM.acquire(timeout=3):
                    self.send_body('{"error":"检测队列忙，请稍后再试"}', "application/json; charset=utf-8", 503, cache="no-store")
                else:
                    try:
                        hist.append(now); CHECK_RATE[ip] = hist
                        res, code = check_target((qs.get("q") or [""])[0])
                        self.send_body(json.dumps(res, ensure_ascii=False), "application/json; charset=utf-8", code, cache="no-store")
                    finally:
                        CHECK_SEM.release()
            elif p == "/status/health":
                self.send_body('{"ok":true}', "application/json", cache="no-store")
            else:
                self.send_body("not found", "text/plain", 404)
        except BrokenPipeError:
            pass
        except Exception as e:
            try: self.send_body(json.dumps({"error": str(e)}), "application/json", 500)
            except Exception: pass

if __name__ == "__main__":
    threading.Thread(target=worker, daemon=True).start()
    print(f"yousj-status on 127.0.0.1:{PORT}, {len(S)} services", flush=True)
    ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
