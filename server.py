"""주가 레이더 로컬 서버 (표준 라이브러리만 사용)

실행:  python server.py   →  http://localhost:8765
- 시세(일봉): Yahoo Finance 차트 API
- 국내 시가총액 상위·투자자별(외국인/기관/개인) 순매매: 네이버 증권 모바일 API
- 미국 거래 상위·급등·급락: Yahoo Finance 스크리너
"""
import hashlib
import hmac
import json
import secrets
import socket
import os
import re
import sys
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", 8765))
ROOT = os.path.dirname(os.path.abspath(__file__))
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126 Safari/537.36"
SYMBOL_RE = re.compile(r"^[A-Za-z0-9.\-^=]{1,20}$")
CODE_RE = re.compile(r"^[0-9A-Z]{6}$")

_cache = {}
_lock = threading.Lock()
_pool = ThreadPoolExecutor(max_workers=10)


def cached(key, ttl, fn):
    now = time.time()
    with _lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    val = fn()
    if val is not None and not (isinstance(val, dict) and val.get("error")):
        with _lock:
            _cache[key] = (now, val)
    return val


def get_json(url, referer=None):
    headers = {"User-Agent": UA}
    if referer:
        headers["Referer"] = referer
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=12) as r:
        return json.loads(r.read())


def num(s):
    """'+1,234' / '-5,678' / '46.35%' → float"""
    if s is None:
        return 0.0
    m = re.search(r"-?\d+(?:\.\d+)?", str(s).replace(",", ""))
    return float(m.group()) if m else 0.0


# ───────── Yahoo 일봉 ─────────
def _fetch_chart(symbol, rng, interval="1d"):
    url = (
        "https://query1.finance.yahoo.com/v8/finance/chart/"
        + urllib.parse.quote(symbol)
        + f"?range={rng}&interval={interval}&includePrePost=false&events=div"
    )
    try:
        raw = get_json(url)
    except Exception as e:  # noqa: BLE001
        return {"symbol": symbol, "error": f"데이터를 가져오지 못했습니다 ({e.__class__.__name__})"}
    res = (raw.get("chart") or {}).get("result")
    if not res:
        return {"symbol": symbol, "error": "종목을 찾을 수 없습니다"}
    res = res[0]
    meta = res.get("meta", {})
    ts = res.get("timestamp") or []
    q = ((res.get("indicators") or {}).get("quote") or [{}])[0]
    cl, op, hi, lo, vo = (q.get(k) or [] for k in ("close", "open", "high", "low", "volume"))
    bars = []
    for i, t in enumerate(ts):
        c = cl[i] if i < len(cl) else None
        if c is None:
            continue
        pick = lambda arr: arr[i] if i < len(arr) and arr[i] is not None else c  # noqa: E731
        bars.append([t, pick(op), pick(hi), pick(lo), c, (vo[i] if i < len(vo) and vo[i] else 0)])
    out = {
        "symbol": symbol,
        "name": meta.get("shortName") or meta.get("longName") or symbol,
        "currency": meta.get("currency"),
        "exchange": meta.get("fullExchangeName") or meta.get("exchangeName"),
        "price": meta.get("regularMarketPrice"),
        "marketTime": meta.get("regularMarketTime"),
        "bars": bars,
        "divs": sorted([int(v["date"]), v["amount"]] for v in ((res.get("events") or {}).get("dividends") or {}).values() if v.get("amount")),
    }
    if not bars:
        out["error"] = "가격 데이터가 없습니다"
    return out


def fetch_chart(symbol, rng="2y", interval="1d"):
    return cached(("chart", symbol, rng, interval), 120, lambda: _fetch_chart(symbol, rng, interval))


# 기간별 차트: (범위, 봉 간격)
PERIODS = {"1d": ("1d", "5m"), "5d": ("5d", "30m"), "5y": ("5y", "1wk"), "10y": ("10y", "1mo")}


# ───────── 네이버: 국내 유니버스 / 투자자 동향 ─────────
def _kr_universe():
    out = []
    for market, want in (("KOSPI", 60), ("KOSDAQ", 40)):
        d = get_json(
            f"https://m.stock.naver.com/api/stocks/marketValue/{market}?page=1&pageSize={want + 30}",
            "https://m.stock.naver.com/",
        )
        rows = [s for s in d.get("stocks", []) if s.get("stockEndType") == "stock"][:want]
        for s in rows:
            out.append({
                "code": s["itemCode"],
                "name": s["stockName"],
                "market": market,
                "symbol": s["itemCode"] + (".KS" if market == "KOSPI" else ".KQ"),
                "price": num(s.get("closePrice")),
                "chgPct": num(s.get("fluctuationsRatio")),
                "mcap": num(s.get("marketValue")),  # 억원
                "tradeValue": num(s.get("accumulatedTradingValue")),  # 백만원
            })
    return out


def kr_universe():
    return cached(("kr_universe",), 600, _kr_universe)


def _kr_flow(code):
    try:
        rows = get_json(f"https://m.stock.naver.com/api/stock/{code}/trend?pageSize=20", "https://m.stock.naver.com/")
    except Exception:  # noqa: BLE001
        return None
    out = []
    for r in rows:
        out.append({
            "date": r.get("bizdate"),
            "frgn": num(r.get("foreignerPureBuyQuant")),
            "organ": num(r.get("organPureBuyQuant")),
            "indiv": num(r.get("individualPureBuyQuant")),
            "hold": num(r.get("foreignerHoldRatio")),
            "close": num(r.get("closePrice")),
            "volume": num(r.get("accumulatedTradingVolume")),
        })
    return out  # 최신순


def kr_flow(code):
    return cached(("kr_flow", code), 600, lambda: _kr_flow(code))


def summarize_flow(code, flow):
    """일자별 순매매 → 당일/5일 금액(억원), 연속 순매수·순매도 일수"""
    if not flow:
        return None
    eok = lambda q, p: q * p / 1e8  # noqa: E731
    d0 = flow[0]
    f5 = sum(eok(r["frgn"], r["close"]) for r in flow[:5])
    o5 = sum(eok(r["organ"], r["close"]) for r in flow[:5])
    f20 = sum(eok(r["frgn"], r["close"]) for r in flow[:20])
    streak = 0
    sign = 1 if d0["frgn"] > 0 else -1 if d0["frgn"] < 0 else 0
    if sign:
        for r in flow:
            if (r["frgn"] > 0 and sign > 0) or (r["frgn"] < 0 and sign < 0):
                streak += 1
            else:
                break
    return {
        "code": code,
        "date": d0["date"],
        "frgnQty": d0["frgn"],
        "frgnAmt": eok(d0["frgn"], d0["close"]),
        "organQty": d0["organ"],
        "organAmt": eok(d0["organ"], d0["close"]),
        "indivAmt": eok(d0["indiv"], d0["close"]),
        "frgn5": f5,
        "organ5": o5,
        "frgn20": f20,
        "streak": streak * sign,
        "hold": d0["hold"],
        "holdChg": d0["hold"] - flow[min(19, len(flow) - 1)]["hold"],
        "close": d0["close"],
    }


def _kr_foreign_rank():
    uni = kr_universe()
    flows = list(_pool.map(lambda u: kr_flow(u["code"]), uni))
    rows = []
    for u, f in zip(uni, flows):
        s = summarize_flow(u["code"], f)
        if s:
            rows.append({**u, **s})
    date = max((r["date"] for r in rows), default=None)
    idx = {}
    for m in ("KOSPI", "KOSDAQ"):
        try:
            idx[m] = get_json(f"https://m.stock.naver.com/api/index/{m}/trend", "https://m.stock.naver.com/")
        except Exception:  # noqa: BLE001
            idx[m] = None
    return {"date": date, "rows": rows, "index": idx, "fetchedAt": int(time.time())}


def kr_foreign_rank():
    return cached(("kr_rank",), 600, _kr_foreign_rank)


# ───────── 가치 지표 (PER·PBR·배당·애널리스트 목표가) ─────────
def _infos(lst):
    out = {}
    for x in lst or []:
        out[x.get("code")] = x.get("value")
    return out


def _fund_kr(code):
    j = get_json(f"https://m.stock.naver.com/api/stock/{code}/integration", "https://m.stock.naver.com/")
    i = _infos(j.get("totalInfos"))
    etf = j.get("etfKeyIndicator") or {}
    c = j.get("consensusInfo") or {}
    return {
        "per": num(i.get("per")) or None, "pbr": num(i.get("pbr")) or None,
        "div": num(i.get("dividendYieldRatio")) if i.get("dividendYieldRatio") else (etf.get("dividendYieldTtm")),
        "fee": etf.get("totalFee"), "etf": j.get("stockEndType") == "etf",
        "target": num(c.get("priceTargetMean")) or None, "recomm": num(c.get("recommMean")) or None,
    }


def _us_code(sym):
    def find():
        for suf in (".O", "", ".K", ".N"):
            try:
                get_json(f"https://api.stock.naver.com/stock/{sym}{suf}/basic")
                return sym + suf
            except Exception:  # noqa: BLE001
                continue
        return None
    return cached(("us_code", sym), 86400 * 7, find)


def _fund_us(sym):
    rc = _us_code(sym)
    if not rc:
        return None
    b = get_json(f"https://api.stock.naver.com/stock/{rc}/basic")
    i = _infos(b.get("stockItemTotalInfos"))
    try:
        c = get_json(f"https://api.stock.naver.com/stock/{rc}/integration").get("consensusInfo") or {}
    except Exception:  # noqa: BLE001
        c = {}
    return {
        "per": num(i.get("per")) or None, "pbr": num(i.get("pbr")) or None,
        "div": num(i.get("dividendYieldRatio")) if i.get("dividendYieldRatio") else None,
        "etf": bool(b.get("isEtf")), "fee": None,
        "target": num(c.get("priceTargetMean")) or None, "recomm": num(c.get("recommMean")) or None,
        "exDiv": _ymd(i.get("exDividendAt")), "payDate": _ymd(i.get("dividendAt")),
    }


def _ymd(s):
    """'2026.08.13.' → '2026-08-13'"""
    m = re.match(r"(\d{4})\.(\d{2})\.(\d{2})", str(s or ""))
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else None


def fund(symbol):
    def run():
        try:
            if symbol.endswith((".KS", ".KQ")):
                return _fund_kr(symbol[:6])
            return _fund_us(symbol.replace("-", "."))
        except Exception:  # noqa: BLE001
            return None
    return cached(("fund", symbol), 3600 * 6, run)


# ───────── Yahoo: 미국 거래 상위 / 급등 / 급락 ─────────
def _us_movers():
    out = {}
    for key in ("most_actives", "day_gainers", "day_losers"):
        try:
            d = get_json(f"https://query1.finance.yahoo.com/v1/finance/screener/predefined/saved?scrIds={key}&count=25")
            quotes = d["finance"]["result"][0]["quotes"]
        except Exception:  # noqa: BLE001
            quotes = []
        out[key] = [{
            "symbol": q.get("symbol"),
            "name": q.get("shortName") or q.get("longName") or q.get("symbol"),
            "price": q.get("regularMarketPrice"),
            "chgPct": q.get("regularMarketChangePercent"),
            "volume": q.get("regularMarketVolume"),
            "avgVolume": q.get("averageDailyVolume3Month"),
            "mcap": q.get("marketCap"),
        } for q in quotes]
    out["fetchedAt"] = int(time.time())
    return out


def us_movers():
    return cached(("us_movers",), 300, _us_movers)


# ───────── Claude AI 챗봇 (선택 기능) ─────────
# 1) pip install anthropic   2) server.py 옆에 api_key.txt 파일을 만들고 API 키 한 줄 저장
#    (또는 ANTHROPIC_API_KEY 환경변수). 둘 다 없으면 화면의 내장 분석 엔진이 답합니다.
AI_MODEL = "claude-opus-5-5"
AI_SYSTEM = """당신은 개인용 주식 분석 사이트 '주가 레이더'의 AI 도우미입니다.
사용자의 질문에 한국어로 답하세요. 답의 근거는 함께 제공되는 <data>의 분석 데이터(기술 점수, 수급 점수, 신호, 매수·매도 가격, 외국인·기관 순매매)만 사용하고, 데이터에 없는 수치나 뉴스를 지어내지 마세요.
종목을 추천할 때는 종목마다 (1) 추천 이유 (2) 1차·2차 매수가와 1차·2차 매도가, 손절가 (3) 주의할 점을 짧게 적으세요.
데이터로 답할 수 없는 질문이면 그렇다고 말하고, 사이트에서 확인할 수 있는 방법을 알려주세요.
마지막 줄에는 "참고용 정보이며 투자 판단은 본인 책임입니다."를 붙이세요. 마크다운 표 대신 짧은 문단과 글머리표를 쓰세요."""


def _ai_key():
    key = os.environ.get("ANTHROPIC_API_KEY")
    kf = os.path.join(ROOT, "api_key.txt")
    if not key and os.path.exists(kf):
        key = open(kf, encoding="utf-8").read().strip()
    return key or None


def ai_status():
    try:
        import anthropic  # noqa: F401
    except ImportError:
        return {"available": False, "reason": "anthropic 패키지가 설치되지 않았습니다 (pip install anthropic)"}
    if not _ai_key():
        return {"available": False, "reason": "api_key.txt 파일이나 ANTHROPIC_API_KEY 환경변수가 없습니다"}
    return {"available": True, "model": AI_MODEL}


def ai_chat(question, history, context):
    import anthropic
    client = anthropic.Anthropic(api_key=_ai_key())
    msgs = []
    for h in (history or [])[-6:]:
        if h.get("role") in ("user", "assistant") and h.get("content"):
            msgs.append({"role": h["role"], "content": str(h["content"])[:4000]})
    data = json.dumps(context, ensure_ascii=False)[:150000]
    msgs.append({"role": "user", "content": f"<data>\n{data}\n</data>\n\n질문: {question}"})
    try:
        resp = client.beta.messages.create(
            model=AI_MODEL,
            max_tokens=4000,
            system=AI_SYSTEM,
            output_config={"effort": "low"},
            betas=["server-side-fallback-2026-07-01"],
            fallbacks="default",
            messages=msgs,
        )
    except anthropic.AuthenticationError:
        return {"error": "API 키가 올바르지 않습니다. api_key.txt를 확인하세요."}
    except anthropic.RateLimitError:
        return {"error": "요청이 너무 많습니다. 잠시 후 다시 물어보세요."}
    except anthropic.APIStatusError as e:
        return {"error": f"AI 서버 오류 ({e.status_code})"}
    except anthropic.APIConnectionError:
        return {"error": "AI 서버에 연결하지 못했습니다. 인터넷 연결을 확인하세요."}
    if resp.stop_reason == "refusal":
        return {"error": "AI가 이 질문에는 답하지 않았습니다. 질문을 바꿔 보세요."}
    text = "".join(b.text for b in resp.content if b.type == "text")
    return {"answer": text, "model": resp.model}


# ───────── 휴대폰 접속(같은 와이파이) · PIN 잠금 ─────────
LAN = "--lan" in sys.argv
PIN_FILE = os.path.join(ROOT, "pin.txt")
STATIC = {"/": "index.html", "/index.html": "index.html"}  # 이 파일 외에는 절대 내보내지 않음
_fails = {}


def get_pin():
    if os.path.exists(PIN_FILE):
        pin = open(PIN_FILE, encoding="utf-8").read().strip()
        if pin:
            return pin
    pin = f"{secrets.randbelow(1_000_000):06d}"
    with open(PIN_FILE, "w", encoding="utf-8") as f:
        f.write(pin)
    return pin


def auth_token():
    return hashlib.sha256(("radar:" + get_pin() + ":" + ROOT).encode()).hexdigest()


def lan_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except OSError:
        return None


LOGIN_HTML = """<!doctype html><html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>주가 레이더 · 잠금</title>
<style>:root{--bg:#f3f5f7;--card:#fff;--ink:#1b2430;--ink3:#8b95a1;--line:#e6e9ee;--teal:#20a891;--up:#e5293b}
@media (prefers-color-scheme:dark){:root{--bg:#11161d;--card:#19202a;--ink:#e9edf2;--ink3:#7e8896;--line:#2a3340;--teal:#2fc3a9;--up:#ff5a69;color-scheme:dark}}
body{margin:0;min-height:100vh;display:grid;place-items:center;background:var(--bg);color:var(--ink);font:15px/1.5 -apple-system,"Malgun Gothic","Apple SD Gothic Neo",system-ui,sans-serif;padding:16px;box-sizing:border-box}
form{background:var(--card);border:1px solid var(--line);border-radius:16px;padding:28px 24px;width:min(340px,100%);display:grid;gap:14px;text-align:center}
h1{margin:0;font-size:20px}h1 b{color:var(--teal)}p{margin:0;color:var(--ink3);font-size:13px}
input{font:inherit;font-size:24px;letter-spacing:.4em;text-align:center;padding:12px;border:1px solid var(--line);border-radius:10px;background:var(--bg);color:var(--ink)}
button{font:inherit;font-weight:700;border:0;border-radius:10px;padding:13px;background:var(--teal);color:#fff}.err{color:var(--up)}</style></head>
<body><form method="post" action="/login"><h1>주가 <b>레이더</b></h1><p>PC 화면의 「📱 휴대폰」 창에 나온 PIN 6자리를 입력하세요.</p>
<input name="pin" inputmode="numeric" pattern="[0-9]*" maxlength="6" autocomplete="one-time-code" autofocus required aria-label="PIN">__ERR__<button>들어가기</button></form></body></html>"""


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=ROOT, **kw)

    def log_message(self, fmt, *args):
        if "/api/" in str(args[0] if args else ""):
            return
        super().log_message(fmt, *args)

    def _json(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _is_local(self):
        return self.client_address[0] in ("127.0.0.1", "::1")

    def _authed(self):
        if self._is_local():
            return True
        for part in (self.headers.get("Cookie") or "").split(";"):
            k, _, v = part.strip().partition("=")
            if k == "radar_auth" and hmac.compare_digest(v, auth_token()):
                return True
        return False

    def _html(self, html, code=200, headers=None):
        body = html.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _redirect(self, to, headers=None):
        self.send_response(303)
        self.send_header("Location", to)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _login(self):
        ip = self.client_address[0]
        n, until = _fails.get(ip, (0, 0))
        if time.time() < until:
            return self._html(LOGIN_HTML.replace("__ERR__", '<p class="err">여러 번 틀려서 5분간 잠겼습니다.</p>'), 429)
        length = min(int(self.headers.get("Content-Length") or 0), 1000)
        pin = urllib.parse.parse_qs(self.rfile.read(length).decode("utf-8", "replace")).get("pin", [""])[0].strip()
        if hmac.compare_digest(pin, get_pin()):
            _fails.pop(ip, None)
            return self._redirect("/", {"Set-Cookie": f"radar_auth={auth_token()}; Max-Age=2592000; Path=/; HttpOnly; SameSite=Strict"})
        n += 1
        _fails[ip] = (0, time.time() + 300) if n >= 5 else (n, 0)
        return self._html(LOGIN_HTML.replace("__ERR__", '<p class="err">PIN이 맞지 않습니다.</p>'), 401)

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(u.query)
        if not self._authed():
            if u.path.startswith("/api/"):
                return self._json({"error": "PIN 로그인이 필요합니다"}, 401)
            if u.path == "/login":
                return self._html(LOGIN_HTML.replace("__ERR__", ""))
            return self._redirect("/login")
        if u.path == "/api/lan-info":
            if not self._is_local():
                return self._json({"error": "PC에서만 볼 수 있습니다"}, 403)
            ip = lan_ip()
            return self._json({"lan": LAN, "url": f"http://{ip}:{PORT}" if ip else None, "pin": get_pin() if LAN else None})
        try:
            if u.path == "/api/batch":
                syms = [s.strip() for s in (qs.get("symbols", [""])[0]).split(",") if s.strip()]
                syms = [s for s in syms if SYMBOL_RE.match(s)][:80]
                per = qs.get("period", [""])[0]
                fn = (lambda s: fetch_chart(s, *PERIODS[per])) if per in PERIODS else fetch_chart
                return self._json({"results": list(_pool.map(fn, syms)), "fetchedAt": int(time.time())})
            if u.path == "/api/fund":
                syms = [s.strip() for s in (qs.get("symbols", [""])[0]).split(",") if SYMBOL_RE.match(s.strip())][:80]
                return self._json({"rows": dict(zip(syms, _pool.map(fund, syms)))})
            if u.path == "/api/chart":
                s = qs.get("symbol", [""])[0].strip()
                if not SYMBOL_RE.match(s):
                    return self._json({"error": "잘못된 종목 코드"}, 400)
                per = qs.get("period", [""])[0]
                if per in PERIODS:
                    return self._json(fetch_chart(s, *PERIODS[per]))
                return self._json(fetch_chart(s))
            if u.path == "/api/kr/universe":
                return self._json({"rows": kr_universe()})
            if u.path == "/api/kr/flow":
                code = qs.get("code", [""])[0].strip()
                if not CODE_RE.match(code):
                    return self._json({"error": "잘못된 종목 코드"}, 400)
                f = kr_flow(code)
                return self._json({"code": code, "days": f or [], "summary": summarize_flow(code, f)})
            if u.path == "/api/kr/flow-summary":
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:100]
                flows = list(_pool.map(kr_flow, codes))
                return self._json({"rows": [s for s in (summarize_flow(c, f) for c, f in zip(codes, flows)) if s]})
            if u.path == "/api/kr/resolve":
                code = qs.get("code", [""])[0].strip()
                if not CODE_RE.match(code):
                    return self._json({"error": "잘못된 종목 코드"}, 400)
                b = cached(("kr_basic", code), 86400, lambda: get_json(
                    f"https://m.stock.naver.com/api/stock/{code}/basic", "https://m.stock.naver.com/"))
                if not b or not b.get("stockName"):
                    return self._json({"error": "종목을 찾을 수 없습니다"}, 404)
                return self._json({"symbol": code + (".KS" if b.get("sosok") == "0" else ".KQ"), "name": b["stockName"]})
            if u.path == "/api/kr/foreign-rank":
                return self._json(kr_foreign_rank())
            if u.path == "/api/ai-status":
                return self._json(ai_status())
            if u.path == "/api/us/movers":
                return self._json(us_movers())
        except Exception as e:  # noqa: BLE001
            return self._json({"error": f"외부 데이터 요청 실패 ({e.__class__.__name__})"}, 502)
        if u.path in STATIC:
            self.path = "/" + STATIC[u.path]
            return super().do_GET()
        if u.path == "/login":
            return self._redirect("/")
        return self._json({"error": "없는 주소입니다"}, 404)

    def do_POST(self):
        u = urllib.parse.urlparse(self.path)
        if u.path == "/login":
            return self._login()
        if not self._authed():
            return self._json({"error": "PIN 로그인이 필요합니다"}, 401)
        if u.path != "/api/chat":
            return self._json({"error": "없는 주소입니다"}, 404)
        n = int(self.headers.get("Content-Length") or 0)
        if n > 2_000_000:
            return self._json({"error": "요청이 너무 큽니다"}, 413)
        try:
            body = json.loads(self.rfile.read(n) or b"{}")
        except ValueError:
            return self._json({"error": "잘못된 요청"}, 400)
        st = ai_status()
        if not st["available"]:
            return self._json({"error": st["reason"]}, 503)
        q = str(body.get("question", "")).strip()[:1000]
        if not q:
            return self._json({"error": "질문을 입력하세요"}, 400)
        return self._json(ai_chat(q, body.get("history"), body.get("context")))


def main():
    try:
        sys.stdout.reconfigure(errors="replace")
    except (AttributeError, ValueError):
        pass
    srv = ThreadingHTTPServer(("0.0.0.0" if LAN else "127.0.0.1", PORT), Handler)
    url = f"http://localhost:{PORT}"
    print(f"주가 레이더 실행 중 → {url}  (종료: Ctrl+C)")
    if LAN:
        ip = lan_ip()
        print("")
        print("  [휴대폰 접속] PC와 같은 와이파이에서")
        print(f"     주소: http://{ip}:{PORT}")
        print(f"     PIN : {get_pin()}   (pin.txt 파일에서 바꿀 수 있습니다)")
        print("     PC 화면 상단의 [휴대폰] 버튼을 누르면 QR코드가 나옵니다.")
        print("     Windows 방화벽 창이 뜨면 '개인 네트워크'만 허용하세요.")
        print("")
    if "--open" in sys.argv:
        import webbrowser
        webbrowser.open(url)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
