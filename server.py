"""주가 레이더 로컬 서버 (표준 라이브러리만 사용)

실행:  python server.py   →  http://localhost:8765
- 시세(일봉): Yahoo Finance 차트 API
- 국내 시가총액 상위·투자자별(외국인/기관/개인) 순매매: 네이버 증권 모바일 API
- 미국 거래 상위·급등·급락: Yahoo Finance 스크리너
"""
import datetime as dt
import email.utils
import hashlib
import hmac
import html
import json
import math
import secrets
import socket
import os
import re
import sys
import threading
import time
import urllib.error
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


# ───────── 마지막으로 받은 정상 값 (외부 서버 연결이 끊기거나 이 서버를 다시 켜도 유지) ─────────
_KEEP_FILE = os.path.join(ROOT, "last_good.json")
_keep_lock = threading.Lock()
try:
    with open(_KEEP_FILE, encoding="utf-8") as _f:
        _keep = json.load(_f)
except (OSError, ValueError):
    _keep = {}


def keep(key, val):
    with _keep_lock:
        _keep[key] = val
        tmp = _KEEP_FILE + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(_keep, f, ensure_ascii=False)
            os.replace(tmp, _KEEP_FILE)
        except OSError:
            pass
    return val


def get_yahoo(path):
    """야후 차트 API. 한쪽 주소가 끊기면 다른 주소로 한 번 더"""
    try:
        return get_json("https://query1.finance.yahoo.com" + path)
    except urllib.error.HTTPError:
        raise
    except Exception:  # noqa: BLE001
        return get_json("https://query2.finance.yahoo.com" + path)


def _fut_live(sym):
    """미국 지수 선물(NQ=F 나스닥 · YM=F 다우) 실시간: 현재가·전일 정산가 대비·오늘 5분봉 흐름"""
    path = "/v8/finance/chart/" + urllib.parse.quote(sym)
    raw = get_yahoo(path + "?range=1d&interval=5m")["chart"]["result"][0]
    m = raw["meta"]
    q = (raw.get("indicators", {}).get("quote") or [{}])[0]
    pts = [round(c, 2) for c in (q.get("close") or []) if c]
    price, prev = m.get("regularMarketPrice"), m.get("chartPreviousClose") or m.get("previousClose")
    if not price or not prev:
        return None
    return {"price": price, "prev": prev, "chg": price / prev - 1, "time": m.get("regularMarketTime"),
            "pts": pts[-80:], "fetchedAt": int(time.time())}


def _fut(sym, key):
    try:
        d = cached((key,), 20, lambda: _fut_live(sym))
    except Exception:  # noqa: BLE001
        d = None
    if d:
        if d["fetchedAt"] - (_keep.get(key) or {}).get("fetchedAt", 0) > 300:
            keep(key, d)
        return d
    old = _keep.get(key)
    return {**old, "stale": True} if old else None


def nq_live():
    """상단 바: 나스닥 선물 + 다우 선물(dow)"""
    dow = _pool.submit(_fut, "YM=F", "ym_live")
    d = _fut("NQ=F", "nq_live") or {"error": "나스닥 선물 시세를 불러오지 못했습니다"}
    return {**d, "dow": dow.result()}


def get_text(url, timeout=15):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def num(s):
    """'+1,234' / '-5,678' / '46.35%' → float"""
    if s is None:
        return 0.0
    m = re.search(r"-?\d+(?:\.\d+)?", str(s).replace(",", ""))
    return float(m.group()) if m else 0.0


# ───────── Yahoo 일봉 ─────────
def _fetch_chart(symbol, rng, interval="1d"):
    url = (
        "/v8/finance/chart/"
        + urllib.parse.quote(symbol)
        + f"?range={rng}&interval={interval}&includePrePost=false&events=div"
    )
    try:
        raw = get_yahoo(url)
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
PERIODS = {"1d": ("1d", "5m"), "5d": ("5d", "30m"), "6mo": ("6mo", "1d"), "1mi": ("2d", "1m"), "5y": ("5y", "1wk"), "10y": ("10y", "1mo")}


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


def _kr_market_rows():
    """코스피·코스닥 전 종목 시세 (ETF 등 제외) — 거래대금·거래량 순위용"""
    def page(market, p):
        try:
            d = get_json(f"https://m.stock.naver.com/api/stocks/marketValue/{market}?page={p}&pageSize=100",
                         "https://m.stock.naver.com/")
        except Exception:  # noqa: BLE001
            return market, 0, []
        return market, d.get("totalCount") or 0, [s for s in d.get("stocks", []) if s.get("stockEndType") == "stock"]
    firsts = list(_pool.map(lambda m: page(m, 1), ("KOSPI", "KOSDAQ")))
    jobs = [(m, p) for m, total, _ in firsts for p in range(2, min(30, (total + 99) // 100) + 1)]
    results = firsts + list(_pool.map(lambda a: page(*a), jobs))
    out, seen = [], set()
    for market, _, rows in results:
        for s in rows:
            code = s.get("itemCode")
            if not code or code in seen:
                continue
            seen.add(code)
            # 정규장이 끝난 뒤엔 네이버 시세가 NXT(넥스트레이드) 가격으로 바뀜 → 등락률 기준을 표시
            o, hm = s.get("overMarketPriceInfo") or {}, (s.get("localTradedAt") or "")[11:16]
            basis = "nxt" if o.get("overPrice") and num(o.get("overPrice")) == num(s.get("closePrice")) and (hm > "15:35" or hm < "09:00") else "krx"
            out.append({"basis": basis, "late": hm > "15:35",  # 정규장이 끝난 뒤의(시간외·저녁장) 가격
                "tday": (s.get("localTradedAt") or "")[:10].replace("-", ""),
                "code": code, "name": s.get("stockName"), "market": market,
                "symbol": code + (".KS" if market == "KOSPI" else ".KQ"),
                "price": num(s.get("closePrice")), "chgPct": num(s.get("fluctuationsRatio")),
                "chgAmt": abs(num(s.get("compareToPreviousClosePrice"))) * (-1 if num(s.get("fluctuationsRatio")) < 0 else 1),
                "mcap": num(s.get("marketValue")),  # 억원
                "tradeValue": num(s.get("accumulatedTradingValue")),  # 백만원
                "volume": num(s.get("accumulatedTradingVolume")),
            })
    return {"rows": out, "fetchedAt": int(time.time())} if out else None


def _drop_low_volume(pool, cut=0.3):
    """거래량 하위 30% 종목은 순위에서 뺌 (거래가 적어 등락률이 크게 튀는 종목 거르기)"""
    vols = sorted(r["volume"] for r in pool)
    if len(vols) < 10:
        return pool
    floor = vols[int(len(vols) * cut)]
    return [r for r in pool if r["volume"] >= floor]


def _krx_open_now():
    n = dt.datetime.now(KST)
    return n.weekday() < 5 and 540 <= n.hour * 60 + n.minute <= 935


def _ses_ohlc(x, m, today):
    """NXT 아침장(08:00~09:00)·저녁장(15:30~) 시간엔 그 장의 시·고·저·현재가. 그 장 기록이 없으면 None"""
    o = x.get("overMarketPriceInfo") or {}
    want = "PRE_MARKET" if m < 540 else "AFTER_MARKET" if m >= 930 else None
    if not want or o.get("tradingSessionType") != want or (o.get("localTradedAt") or "")[:10] != today:
        return None
    op, hi, lo, c = (num(o.get(k)) for k in ("openPrice", "highPrice", "lowPrice", "overPrice"))
    if not (op and hi and lo and c):
        return None
    fr = num(o.get("fluctuationsRatio"))
    if (o.get("compareToPreviousPrice") or {}).get("name") in ("FALLING", "LOWER_LIMIT"):
        fr = -abs(fr)
    return {"open": op, "high": hi, "low": lo, "close": c, "chgPct": fr,
            "ses": "pre" if want == "PRE_MARKET" else "after"}


def _ohlc_chunk(chunk, live=False):
    """live=True: 캔들챠트순위용 — NXT 아침장·저녁장 중엔 그 장 캔들, 정규장 중·장 기록이 없으면 정규장 캔들"""
    def load():
        d = get_json("https://polling.finance.naver.com/api/realtime/domestic/stock/" + ",".join(chunk))
        out = {}
        n = dt.datetime.now(KST)
        m, today = n.hour * 60 + n.minute, n.strftime("%Y-%m-%d")
        for x in (d or {}).get("datas", []):
            if live:
                so = _ses_ohlc(x, m, today)
                if so:
                    out[x.get("itemCode")] = so
                    continue
            o, h, lo = (num(x.get(k + "PriceRaw") or x.get(k + "Price")) for k in ("open", "high", "low"))
            if o and h and lo:
                c = num(x.get("closePriceRaw") or x.get("closePrice"))
                diff = num(x.get("compareToPreviousClosePriceRaw") or x.get("compareToPreviousClosePrice"))
                if (x.get("compareToPreviousPrice") or {}).get("name") in ("FALLING", "LOWER_LIMIT"):
                    diff = -abs(diff)
                out[x.get("itemCode")] = {"open": o, "high": h, "low": lo, "close": c,
                                          "chgPct": (diff / (c - diff) * 100) if c - diff else 0, "ses": "krx",
                                          "tday": (x.get("localTradedAt") or "")[:10].replace("-", "")}
        return out
    try:
        # 장중(정규장, 캔들챠트순위는 NXT 아침·저녁장 포함)엔 실시간에 가깝게 (5초), 그 밖엔 30초
        fast = _krx_open_now() or (live and _nxt_session_now())
        return cached(("kr_ohlc", live, ",".join(chunk)), 5 if fast else 30, load) or {}
    except Exception:  # noqa: BLE001
        return {}


def _ohlc_map(codes, live=False):
    m = {}
    for part in _pool.map(lambda c: _ohlc_chunk(c, live), [codes[i:i + 20] for i in range(0, len(codes), 20)]):
        m.update(part)
    return m


def _with_ohlc(rows, live=False):
    """순위 종목에 캔들용 시가·고가·저가·현재가를 붙임 (기본: 오늘 정규장) — 네이버 실시간 시세 20종목씩.
    live=True 면 NXT 아침·저녁장 중엔 그 장 캔들로 (현재가·등락률은 정규장 그대로)"""
    m = _ohlc_map([r["code"] for r in rows], live)
    out = []
    for r in rows:
        o = m.get(r["code"])
        if not o:
            out.append({k: v for k, v in r.items() if k != "ohlc"} if live else r)
            continue
        r = {**r, "ohlc": o}
        out.append(r)
    return out


# ───────── 오늘 순위100 '정규장': 장이 끝난 뒤에도 NXT·시간외가 섞이지 않은 정규장(09:00~15:30) 종가·등락률·거래량 ─────────
_reg_c = {}                    # (날짜, 코드) → (받은 시각, 정규장 종가, 15:30 뒤 거래량, 15:30 뒤 거래대금 백만원)
_reg_lock = threading.Lock()


def _reg_min(code, day, ttl):
    """정규장 마지막 체결가(15:30 단일가, 없으면 그 전 마지막 체결)와 그 뒤 시간외 거래량. 자료가 없으면 None"""
    hit = _reg_c.get((day, code))
    if hit and time.time() - hit[0] < ttl:
        return hit
    url = f"https://api.stock.naver.com/chart/domestic/item/{code}/minute?startDateTime={day}%s&endDateTime={day}%s"
    try:
        bars = [(str(b["localDateTime"])[8:12], num(b.get("currentPrice")), num(b.get("accumulatedTradingVolume")))
                for b in get_json(url % ("1530", "2000"), "https://m.stock.naver.com/") or []]
        px = next((p for t, p, _ in bars if t == "1530" and p), None) or (hit and hit[1])
        if not px:
            reg = [num(b.get("currentPrice")) for b in get_json(url % ("0900", "1530"), "https://m.stock.naver.com/") or [] if b.get("currentPrice")]
            px = reg[-1] if reg else None
    except Exception:  # noqa: BLE001
        return hit
    if not px:
        return None
    late = [(p, v) for t, p, v in bars if t > "1530"]
    _reg_c[(day, code)] = out = (time.time(), px, sum(v for _, v in late), sum(p * v for p, v in late) / 1e6)
    return out


def _ohlc_reg(m):
    """장이 끝난 뒤 네이버 실시간 종가엔 시간외 단일가·NXT 가 섞이므로, 최근 거래일 15:30 정규장 종가로 바꾸고 등락률도 다시 계산"""
    n = dt.datetime.now(KST)
    today, mins = n.strftime("%Y%m%d"), n.hour * 60 + n.minute
    # 날짜는 시세 자체의 거래일을 씀 — 일봉 목록이 늦게 갱신되면 하루 전 종가와 전일 종가를 견줘 전부 0%가 됨
    pre = {c for c, o in m.items() if mins < 540 and o.get("tday") == today}  # 아침 NXT 시간: 전일 종가가 이미 하루 밀려 있음
    snap = {r["code"]: r for r in _reg_market_rows()["rows"] if r.get("reg")} if pre else {}
    codes = [c for c, o in m.items() if o.get("close") and o.get("tday") and c not in pre]

    def last(c):
        day = m[c]["tday"]
        return _reg_min(c, day, 1e9 if day < today or mins >= 1205 else 600)
    got = dict(zip(codes, _pool.map(last, codes)))
    out = {}
    for c, o in m.items():
        if c in snap:
            out[c] = {**o, "close": snap[c]["price"], "chgPct": snap[c]["chgPct"], "ses": "reg"}
            continue
        g = got.get(c)
        if not g or not o.get("close"):
            out[c] = o
            continue
        prev = o["close"] / (1 + o["chgPct"] / 100)
        out[c] = {**o, "close": g[1], "chgPct": (g[1] / prev - 1) * 100 if prev else o["chgPct"], "ses": "reg"}
    return out


def _reg_market_rows():
    """_kr_market_rows 와 같은 모양이되 정규장 값만. 장중엔 실시간, 장이 끝나면 그날 정규장 종가 (다음 정규장 시작 전까지)"""
    d = cached(("kr_market_rows",), 60, _kr_market_rows)
    n = dt.datetime.now(KST)
    m, today = n.hour * 60 + n.minute, n.strftime("%Y%m%d")
    snap = _keep.get("reg_rows") or {}
    tday = next((r["tday"] for r in (d or {}).get("rows") or [] if r["code"] == "005930"), None)
    if not tday:
        return {"rows": snap["rows"], "fetchedAt": snap["at"], "day": snap["day"]} if snap else d
    if tday == today and 540 <= m < 931:
        return {**d, "day": today}
    pre = tday == today and m < 540   # 아침 NXT 시간: 정규장은 아직 전 거래일 것
    day = next((x for x in reversed(_trade_days()) if x < today), None) if pre else tday
    if snap.get("day") == day:
        return {"rows": snap["rows"], "fetchedAt": snap["at"], "day": day}
    if pre:
        return {**d, "day": day}

    with _reg_lock:
        for k in [k for k in _reg_c if k[0] != day]:
            del _reg_c[k]
        final = day < today or m >= 1205
        # 순위에 들 수 있는 가격대만 (1만원 이하는 순위에서 빠짐 — 시간외 ±10% 여유), 관심종목 표용 나머지는 부를 때 채움
        want = [r["code"] for r in d["rows"] if r["volume"] > 0 and r["price"] > KR_MIN_PRICE * 0.85]
        with ThreadPoolExecutor(max_workers=16) as ex:
            got = dict(zip(want, ex.map(lambda c: _reg_min(c, day, 1e9 if final else 600), want)))
    rows = [_reg_row(r, got.get(r["code"]), day) for r in d["rows"]]
    if final and sum(1 for v in got.values() if v) >= len(want) * 0.97:
        keep("reg_rows", {"day": day, "at": d["fetchedAt"], "rows": rows})
    return {"rows": rows, "fetchedAt": d["fetchedAt"], "day": day}


def _reg_row(r, g, day):
    if not g or not r["price"]:
        return r
    prev = r["price"] - r["chgAmt"]
    return {**r, "basis": "krx", "late": False, "reg": True, "tday": day, "price": g[1], "chgAmt": g[1] - prev,
            "chgPct": round((g[1] / prev - 1) * 100, 2) if prev else r["chgPct"], "mcap": round(r["mcap"] * g[1] / r["price"]),
            "volume": max(0, r["volume"] - g[2]), "tradeValue": max(0, round(r["tradeValue"] - g[3]))}


def _kr_rank(key, market="all", n=100, reg=False):
    d = cached(("reg_market_rows",), 30, _reg_market_rows) if reg else cached(("kr_market_rows",), 60, _kr_market_rows)
    if not d:
        return {"error": "순위를 불러오지 못했습니다"}
    pool = [r for r in d["rows"] if market not in ("KOSPI", "KOSDAQ") or r["market"] == market]
    if key == "chgPct":  # 등락률 순위: 거래가 없는(거래정지 등) 종목 제외
        pool = [r for r in pool if r["volume"] > 0 and r["price"] > 0]
    pool = _drop_low_volume(pool)
    pool = [r for r in pool if abs(r["chgPct"]) <= KR_LIMIT]
    pool = [r for r in pool if r["price"] > KR_MIN_PRICE]  # 1만원 이하 저가주 제외
    pool = _drop_thin_laggards(pool)
    rows = sorted(pool, key=lambda r: r[key], reverse=True)[:n + 30]
    ind = kr_ind_map()
    rows = _with_prev_days(_with_streak([{**r, "ind": ind.get(r["code"])} for r in rows]))
    rows = [r for r in rows if not _no_limit(r)][:n]
    rows = _with_ohlc(rows)
    return {"rows": rows, "total": len(pool), "fetchedAt": d["fetchedAt"], **({"day": d["day"]} if d.get("day") else {})}


KR_MIN_PRICE = 10000  # 순위에서 뺄 저가주 기준 (이 가격 이하)


def _kr_excl():
    """모든 메뉴 종목 목록에서 뺄 종목코드: 1만원 이하 · 거래량·등락률이 함께 하위 30% · 가격제한폭(±30%) 초과(정리매매·신규상장)"""
    def load():
        d = cached(("kr_market_rows",), 60, _kr_market_rows)
        if not d:
            return None
        rows = d["rows"]
        keep = {r["code"] for r in _drop_thin_laggards([r for r in rows if r["volume"] > 0])}
        return sorted(r["code"] for r in rows
                      if r["price"] <= KR_MIN_PRICE or abs(r["chgPct"]) > KR_LIMIT
                      or (r["volume"] > 0 and r["code"] not in keep))
    return set(cached(("kr_excl",), 60, load) or [])


# 사용자 종목(보유·관심)이 아닌 '메뉴 목록' API — 응답의 종목 목록에서 _kr_excl() 종목을 뺌
EXCL_PATHS = {"/api/kr/finder", "/api/kr/chg100", "/api/kr/foreign-rank", "/api/kr/frgn-top", "/api/kr/nxtclose",
              "/api/kr/nxtrank", "/api/kr/sor", "/api/kr/spikes", "/api/kr/sobujang", "/api/kr/sector",
              "/api/kr/industry-volume",
              "/api/kr/candle-pool", "/api/kr/candle50", "/api/kr/pullback", "/api/kr/long-pick", "/api/kr/uptrend"}


DAY_PATHS = {"/api/kr/trade-top", "/api/kr/volume-top", "/api/kr/chg-top", "/api/kr/watch-rank",
             "/api/kr/candle-pool", "/api/kr/candle50", "/api/kr/pullback"}


def _drop_excl(obj, ex):
    if isinstance(obj, list):
        return [_drop_excl(x, ex) for x in obj
                if not (isinstance(x, dict) and isinstance(x.get("code"), str) and x["code"] in ex)]
    if isinstance(obj, dict):
        return {k: _drop_excl(v, ex) for k, v in obj.items()}
    return obj


def _drop_thin_laggards(pool, cut=0.3):
    """거래량 하위 30% 이면서 등락률도 하위 30% 인 종목 제외"""
    if len(pool) < 10:
        return pool
    vols = sorted(r["volume"] for r in pool)
    chgs = sorted(r["chgPct"] for r in pool)
    vf, cf = vols[int(len(vols) * cut)], chgs[int(len(chgs) * cut)]
    return [r for r in pool if not (r["volume"] < vf and r["chgPct"] <= cf)]


KR_LIMIT = 30.5  # 국내 정규장 하루 가격제한폭 ±30% (호가 단위 반올림 여유)


def _no_limit(r):
    """가격제한폭(±30%)을 넘은 날이 최근 3거래일 안에 있으면 정리매매(상장폐지 전)·신규상장처럼 제한폭이 없는 종목 → 순위에서 뺌"""
    return any(x and abs(x.get("chgPct") or 0) > KR_LIMIT for x in (r, r.get("d1"), r.get("d2")))


# 종목코드 → 업종 이름 (네이버 업종 구성 종목). 하루 한 번 뒤에서 새로 만들고, 그동안은 지난 값 사용
_ind_busy = threading.Event()


def _build_ind_map():
    try:
        groups = kr_industry()["rows"]

        def members(g):
            codes = []
            for page in range(1, 6):
                try:
                    d = get_json(f"https://m.stock.naver.com/api/stocks/industry/{g['no']}?page={page}&pageSize=100",
                                 "https://m.stock.naver.com/")
                except Exception:  # noqa: BLE001
                    break
                codes += [x["itemCode"] for x in d.get("stocks", []) if x.get("itemCode")]
                if page * 100 >= (d.get("totalCount") or 0):
                    break
            return codes
        m = {}
        for g, codes in zip(groups, _pool.map(members, groups)):
            for c in codes:
                m.setdefault(c, IND_ALIAS.get(g["name"], g["name"]))
        if len(m) > 500:
            with _lock:
                _cache[("kr_ind_map",)] = (time.time(), m)
            keep("ind_map", m)
    finally:
        _ind_busy.clear()


def kr_ind_map():
    with _lock:
        hit = _cache.get(("kr_ind_map",))
    if hit and time.time() - hit[0] < 86400:
        return hit[1]
    if not _ind_busy.is_set():
        _ind_busy.set()
        threading.Thread(target=_build_ind_map, daemon=True).start()
    return (hit and hit[1]) or _keep.get("ind_map") or {}


def kr_live(codes):
    """종목코드 목록 → 실시간(1분 캐시) 현재가·등락률"""
    d = cached(("kr_market_rows",), 60, _kr_market_rows)
    if not d:
        return {"error": "실시간 시세를 불러오지 못했습니다"}
    want = set(codes)
    rows = {r["code"]: {"price": r["price"], "chgPct": r["chgPct"], "volume": r["volume"], "mcap": r["mcap"]} for r in d["rows"] if r["code"] in want}
    n = dt.datetime.now(KST)
    if not (n.weekday() < 5 and 540 <= n.hour * 60 + n.minute < 960) and rows:  # 장이 끝났으면 정규장 종가로
        q = kr_quote(sorted(rows))["rows"]
        for c, r in rows.items():
            if q.get(c, {}).get("price"):
                r.update(price=q[c]["price"], chgPct=q[c]["chgPct"])
    return {"rows": rows, "fetchedAt": d["fetchedAt"]}


# ───────── 소부장(소재·부품·장비) 종목 풀 ─────────
SOBUJANG = {  # 그룹 → [(세부 이름, 네이버 테마 번호)]
    "반도체": [("장비", 12), ("재료·부품", 14), ("기판", 608)],
    "전기차": [("배터리 소재·부품", 446), ("배터리 장비", 445), ("전기차 부품", 227)],
    "로봇": [("산업·협동로봇", 505), ("휴머노이드", 587)],
}
SOBUJANG_EXCLUDE = [159]  # 자동차 대표주(완성차)는 소부장이 아니므로 제외
# 테마에는 들어 있지만 소재·부품·장비 기업이 아닌 종목 (완제품·대기업·지주·IT서비스)
SOBUJANG_SKIP = {
    "로봇": {"005930", "066570", "086280", "079550", "000150", "307950", "022100", "030530", "286940"},
}


# ───────── 실적·악재 점검 (추천 TOP에서 빼기 위한 기준) ─────────
def _fin_rows(code, period):
    """네이버 재무 요약 → {항목: [실적 값들(과거→최근, 추정치 제외)]}"""
    j = get_json(f"https://m.stock.naver.com/api/stock/{code}/finance/{period}", "https://m.stock.naver.com/")
    fi = (j or {}).get("financeInfo") or {}
    keys = [t["key"] for t in fi.get("trTitleList", []) if t.get("isConsensus") != "Y"]
    out = {}
    for r in fi.get("rowList", []):
        vals = []
        for k in keys:
            v = str((r.get("columns", {}).get(k) or {}).get("value") or "-").replace(",", "")
            try:
                vals.append(float(v))
            except ValueError:
                vals.append(None)
        out[r.get("title")] = vals
    return out


def _screen(code):
    bad = []  # 빼야 할 이유
    try:
        b = get_json(f"https://m.stock.naver.com/api/stock/{code}/basic", "https://m.stock.naver.com/") or {}
        if b.get("isManagement"):
            bad.append("관리종목")
        if (b.get("tradeStopType") or {}).get("name") == "HALTED" or b.get("tradableStatus") == "halt":
            bad.append("거래정지")
    except Exception:  # noqa: BLE001
        pass
    op4 = last_op = None
    try:
        q = _fin_rows(code, "quarter")
        ops = [v for v in q.get("영업이익", []) if v is not None]
        sales = [v for v in q.get("매출액", []) if v is not None]
        if ops:
            last_op = ops[-1]
            op4 = sum(ops[-4:])
            turnaround = len(ops) >= 2 and ops[-1] > 0 and ops[-2] > 0  # 최근 2분기 연속 흑자면 흑자 전환으로 봄
            if op4 < 0 and not turnaround:
                bad.append(f"최근 4분기 영업적자 {op4:,.0f}억")
            elif len(ops) >= 2 and ops[-1] < 0 and ops[-2] < 0:
                bad.append("2분기 연속 영업적자")
            if len(sales) >= 5 and sales[-5] > 0 and sales[-1] < sales[-5] * 0.6:
                bad.append(f"매출 급감 (전년 동기 대비 {sales[-1] / sales[-5] * 100 - 100:.0f}%)")
        res = [v for v in q.get("유보율", []) if v is not None]
        if res and res[-1] < 0:
            bad.append("자본잠식")
        debt = [v for v in q.get("부채비율", []) if v is not None]
        if debt and debt[-1] > 400 and (op4 is None or op4 <= 0):
            bad.append(f"부채비율 {debt[-1]:,.0f}%")
    except Exception:  # noqa: BLE001
        pass
    return {"code": code, "ok": not bad, "bad": bad, "op4": op4, "lastOp": last_op}


def kr_screen(codes):
    rows = list(_pool.map(lambda c: cached(("kr_screen", c), 6 * 3600, lambda: _screen(c)), codes))
    return {"rows": {r["code"]: r for r in rows if r}}


# ───────── 섹터별 실시간 추천 종목 풀 ─────────
SECTORS = {  # 그룹 → [(세부 이름, 네이버 종류, 번호)]  종류: theme=테마, industry=업종
    "반도체": [("대표주", "theme", 155), ("HBM", "theme", 536), ("시스템반도체", "theme", 307),
            ("장비", "theme", 12), ("재료·부품", "theme", 14)],
    "로봇": [("산업·협동로봇", "theme", 505), ("휴머노이드", "theme", 587), ("지능형로봇·AI", "theme", 99)],
    "방산": [("방위산업", "theme", 144), ("우주항공", "theme", 200), ("항공기부품", "theme", 379)],
    "조선": [("조선", "industry", 291), ("조선기자재", "theme", 94)],
    "전력": [("전력설비", "theme", 123), ("스마트그리드", "theme", 229), ("ESS", "theme", 329)],
    "전기": [("전기장비", "industry", 306), ("전기제품", "industry", 283), ("전선", "theme", 178),
           ("전력반도체", "theme", 533)],
    "2차전지": [("2차전지", "theme", 64), ("소재·부품", "theme", 446), ("장비", "theme", 445),
             ("전고체", "theme", 472)],
}


def kr_sector(group="반도체"):
    items = SECTORS.get(group)
    if not items:
        return {"error": "없는 분류입니다"}
    return cached(("kr_sector", group), 1800, lambda: _group_pool(group, items, set()))


# ───────── 섹터별상위5분석: 업종마다 거래대금 상위 후보 → 거래·실적 점수로 상위 5종목 ─────────
def _sec5_fin(code):
    q = _fin_rows(code, "quarter")

    def col(k):
        return q.get(k) or []

    def yoy(vals):  # 최근 분기 vs 1년 전 같은 분기
        if len(vals) >= 5 and vals[-1] is not None and vals[-5] is not None:
            return vals[-1], vals[-5]
        return None, None
    ops = [v for v in col("영업이익") if v is not None]
    op_now, op_prev = yoy(col("영업이익"))
    s_now, s_prev = yoy(col("매출액"))
    last = lambda k: next((v for v in reversed(col(k)) if v is not None), None)  # noqa: E731
    return {"op4": sum(ops[-4:]) if len(ops) >= 4 else (sum(ops) if ops else None),
            "opQ": ops[-1] if ops else None, "opNow": op_now, "opPrev": op_prev,
            "salesNow": s_now, "salesPrev": s_prev,
            "roe": last("ROE"), "debt": last("부채비율"), "opm": last("영업이익률")}


def _sec5_score(c, tv_rank, n):
    """거래(40) + 실적(60) = 100점"""
    why, sv, sf = [], 0.0, 0.0
    sv += 25 * (1 - tv_rank / max(n, 1))  # 업종 안 거래대금 순위
    chg = max(-5.0, min(5.0, c.get("chgPct") or 0))
    sv += (chg + 5) / 10 * 15  # 오늘 등락 흐름
    if tv_rank == 0:
        why.append("업종 거래대금 1위")
    f = c.get("fin") or {}
    op4, opq = f.get("op4"), f.get("opQ")
    if op4 is not None and op4 > 0:
        sf += 15
    if opq is not None and opq > 0:
        sf += 5
    a, b = f.get("opNow"), f.get("opPrev")
    og = None
    if a is not None and b is not None:
        if b > 0:
            og = a / b - 1
            sf += (max(-0.5, min(1.0, og)) + 0.5) / 1.5 * 15
            if og >= 0.3:
                why.append(f"영업이익 +{og * 100:.0f}% (전년 같은 분기 대비)")
            elif og <= -0.3:
                why.append(f"영업이익 {og * 100:.0f}% (전년 같은 분기 대비)")
        elif a > 0:
            sf += 15
            why.append("영업이익 흑자 전환")
    a, b = f.get("salesNow"), f.get("salesPrev")
    sg = a / b - 1 if a is not None and b and b > 0 else None
    if sg is not None:
        sf += (max(-0.3, min(0.5, sg)) + 0.3) / 0.8 * 10
        if sg >= 0.2:
            why.append(f"매출 +{sg * 100:.0f}%")
    roe = f.get("roe")
    if roe is not None:
        sf += max(0.0, min(20.0, roe)) / 20 * 10
        if roe >= 15:
            why.append(f"ROE {roe:.1f}%")
    debt = None if c.get("finSec") else f.get("debt")  # 은행·보험·증권은 부채비율이 원래 높아 빼고 봄
    if c.get("finSec"):
        sf += 3
    if debt is not None:
        sf += 5 if debt < 200 else 2 if debt < 400 else 0
        if debt >= 400:
            why.append(f"부채비율 {debt:,.0f}% 높음")
    if op4 is not None and op4 <= 0:
        why.append("최근 4분기 영업적자")
    score = round(sv + sf)
    loss = op4 is not None and op4 <= 0
    if not f:
        verdict = "관망"
    elif score >= 70 and not loss:
        verdict = "매수 추천"
    elif score >= 55 and not loss:
        verdict = "관심"
    elif loss:
        verdict = "주의"
    else:
        verdict = "관망"
    return {"score": score, "sv": round(sv), "sf": round(sf), "opG": og, "salesG": sg, "verdict": verdict, "why": why[:3]}


# 직접 만든 테마 섹터: (이름, [(네이버 종류, 번호)], 꼭 넣을 종목코드 — 관심종목에서 직접 묶은 종목)
# 반도체 후공정(패키징·테스트·검사·본딩·소켓·프로브카드 등) 기업 — 네이버엔 전·후공정 구분 테마가 없어 직접 나눔
SEC5_HUGONG = ["042700", "039030", "058470", "095340", "131290", "067310", "036540", "033640", "061970", "131970",
               "089030", "003160", "232140", "092870", "253590", "080580", "098120", "031980", "064290", "053610",
               "097800", "119830", "033170", "033160", "077360", "147760", "424980", "168360", "412350", "217190",
               "089890", "200470", "405100", "321260", "425420"]
SEC5_THEMES = [
    ("양자", [("theme", 426)], ["115500", "356680", "056360", "203650", "317120", "018260", "131760", "331740"]),
    ("AI안경", [("theme", 289)], ["053450", "418420", "452430", "190510", "085670"]),
    ("초전도체", [("theme", 537)], ["065350", "047310", "070300", "002240"]),
    ("AI보안", [("theme", 55)], ["263860", "042510", "456010", "192250", "488280"]),
    ("AI안경보안", [], ["263860", "042510", "456010", "192250", "488280"]),
    ("반도체전공정", [("theme", 12), ("theme", 14)], [], {"skip": "hugong", "skipItems": [("theme", 608), ("theme", 557)]}),
    ("반도체후공정", [("theme", 12), ("theme", 14)], "hugong", {"only": "hugong"}),
    ("반도체기판", [("theme", 608), ("theme", 557)], ["195870"], {}),
    ("전고체배터리", [("theme", 472)], []),
    ("ESS배터리", [("theme", 329)], []),
    # 한한령(중국의 한국 콘텐츠·관광 제한) 해제 수혜: 엔터·면세점·카지노·여행 테마 + 중국 매출 큰 화장품·드라마
    ("한한령", [("theme", 128), ("theme", 380), ("theme", 47), ("theme", 147)],
     ["090430", "051900", "002790", "192820", "161890", "018290", "237880", "253450", "035760"],
     {"skip": ["035720", "025770"]}),  # 카카오·한국정보통신(결제)은 테마에 딸려 오지만 한한령과 거리가 멂
    # 로봇 완제품(산업·협동·휴머노이드·서비스·물류·의료 로봇)을 만드는 회사
    ("로봇", [], ["454910", "277810", "348340", "455900", "117730", "090360", "388720", "270660", "466100", "090710",
                "056080", "048770", "094940", "282880", "232680", "066430", "439960", "459510", "475400", "460940",
                "060280", "049950", "059270", "0035S0", "484810", "138360", "322180", "319400", "215100", "471800",
                "457600", "011210", "000490", "391710", "317830", "413630"]),
    # 로봇에 들어가는 부품(감속기·모터·액추에이터·모션제어·LM가이드·센서·구동부품)
    ("로봇부품", [], ["058610", "389500", "092200", "101170", "008830", "160190", "012200", "437730", "108490", "290740",
                  "059120", "140670", "153890", "004380", "199430", "448900", "119500", "125490", "464080"]),
]


def _kr_sec5(per=8):
    ind = kr_industry()
    mk = {r["code"]: r for r in (cached(("kr_market_rows",), 60, _kr_market_rows) or {}).get("rows", [])}
    groups = [{**g, "kind": "industry", "key": "i%s" % g["no"]} for g in ind["rows"] if g["count"] >= 3]
    lists = [[m["code"] for m in ms] for ms in _pool.map(lambda g: _group_members("industry", g["no"], per), groups)]
    # 테마 섹터: 구성 종목 전체 + 직접 넣은 종목 → 등락은 구성 종목 평균, 후보는 거래대금 상위 per종목
    jobs = sorted({it for t in SEC5_THEMES for it in list(t[1]) + list((t[3] if len(t) > 3 else {}).get("skipItems", ()))})
    got = dict(zip(jobs, _pool.map(lambda j: _group_members(j[0], j[1], 300), jobs)))
    sets = {"hugong": SEC5_HUGONG}
    for t in SEC5_THEMES:
        name, items, extra, opt = (tuple(t) + ({},))[:4]
        extra = sets.get(extra, extra) if isinstance(extra, str) else extra
        mem = []
        for it in items:
            mem += [m["code"] for m in got.get(it) or []]
        sk = opt.get("skip")
        skip = set(sets.get(sk, ()) if isinstance(sk, str) else (sk or ()))
        for it in opt.get("skipItems", ()):
            skip |= {m["code"] for m in got.get(it) or []}
        only = set(sets[opt["only"]]) if opt.get("only") else None
        mem = [c for c in dict.fromkeys(mem + list(extra)) if c in mk and c not in skip and (only is None or c in only)]
        if not mem:
            continue
        chs = [mk[c]["chgPct"] for c in mem]
        groups.append({"no": name, "key": "t" + name, "name": name, "kind": "theme", "chg": round(sum(chs) / len(chs), 2),
                       "count": len(mem), "rise": sum(1 for x in chs if x > 0), "fall": sum(1 for x in chs if x < 0)})
        lists.append(sorted(mem, key=lambda c: mk[c]["tradeValue"], reverse=True)[:per])
    codes = sorted({c for ms in lists for c in ms if c in mk})

    def fin(c):
        try:
            return cached(("sec5fin", c), 6 * 3600, lambda: _sec5_fin(c))
        except Exception:  # noqa: BLE001
            return {}
    fins = dict(zip(codes, _pool.map(fin, codes)))
    order = sorted(groups, key=lambda g: g["chg"], reverse=True)
    rank = {g["key"]: i + 1 for i, g in enumerate(order)}
    out = []
    for g, ms in zip(groups, lists):
        cands = []
        ms = sorted([c for c in ms if c in mk], key=lambda c: mk[c]["tradeValue"], reverse=True)
        for i, code in enumerate(ms):
            r = mk[code]
            c = {k: r[k] for k in ("code", "name", "market", "symbol", "price", "chgPct", "mcap")}
            c["tv"] = r["tradeValue"]
            c["fin"] = fins.get(code) or {}
            c["finSec"] = any(k in g["name"] for k in ("은행", "증권", "보험", "금융", "카드", "창업투자"))
            c.update(_sec5_score(c, i, len(ms)))
            cands.append(c)
        cands.sort(key=lambda c: c["score"], reverse=True)
        if cands:
            out.append({"no": g["no"], "name": IND_ALIAS.get(g["name"], g["name"]), "kind": g["kind"], "chg": g["chg"],
                        "rank": rank[g["key"]], "count": g["count"], "rise": g["rise"], "fall": g["fall"], "stocks": cands[:5]})
    out.sort(key=lambda s: s["rank"])
    if not out:
        return {"error": "섹터 분석 자료를 불러오지 못했습니다"}
    return {"sectors": out, "total": len(order), "status": ind.get("status"), "fetchedAt": int(time.time())}


def kr_sec5():
    return cached(("kr_sec5",), 600, _kr_sec5)


def _sobujang(group, n=100):
    """소부장 그룹의 테마 구성 종목을 합쳐 시가총액 상위 n종목 (cats = 세부 분류)"""
    themes = SOBUJANG.get(group)
    if not themes:
        return {"error": "없는 분류입니다"}
    skip = {m["code"] for no in SOBUJANG_EXCLUDE for m in _group_members("theme", no, 300)}
    skip |= set(SOBUJANG_SKIP.get(group, ()))
    return _group_pool(group, [(t[0], "theme", t[1]) for t in themes], skip, n)


def _group_pool(group, items, skip, n=100):
    """[(세부 이름, 종류, 번호)] 구성 종목을 합쳐 시가총액 상위 n종목 (cats = 세부 분류)"""
    lists = list(_pool.map(lambda t: (t[0], _group_members(t[1], t[2], 300)), items))
    cats = {}
    for cat, members in lists:
        for m in members:
            if m["code"] in skip:
                continue
            cats.setdefault(m["code"], [])
            if cat not in cats[m["code"]]:
                cats[m["code"]].append(cat)
    d = cached(("kr_market_rows",), 60, _kr_market_rows)
    if not d or not cats:
        return {"error": "종목을 불러오지 못했습니다"}
    rows = [{**{k: r[k] for k in ("code", "name", "market", "symbol", "mcap")}, "cats": cats[r["code"]]}
            for r in d["rows"] if r["code"] in cats]
    rows.sort(key=lambda r: r["mcap"], reverse=True)
    return {"group": group, "subs": [t[0] for t in items], "rows": rows[:n], "total": len(rows), "fetchedAt": int(time.time())}


def kr_sobujang(group="반도체"):
    return cached(("kr_sobujang", group), 1800, lambda: _sobujang(group))


def kr_trade_top(market="all"):
    return _kr_rank("tradeValue", market, reg=True)


def kr_volume_top(market="all"):
    return _kr_rank("volume", market, reg=True)


# ───────── 순위표: 연속 상승·하락 일수 (일별 종가 비교) ─────────
_streak_wait = set()
_streak_lock = threading.Lock()


def _fill_flows(codes):
    try:
        list(_pool.map(kr_flow, codes))
    finally:
        with _streak_lock:
            _streak_wait.difference_update(codes)


def _streak(code, chg_pct):
    """+n = n일 연속 상승, -n = n일 연속 하락 (오늘 포함). 일별 자료가 아직 없으면 None — 뒤에서 받아 둠"""
    with _lock:
        hit = _cache.get(("kr_flow", code))
    if not hit or time.time() - hit[0] > 1800:
        with _streak_lock:
            if code not in _streak_wait:
                _streak_wait.add(code)
                _streak_pending.append(code)
        if not hit:
            return None
    flow = hit[1] or []
    closes = [r["close"] for r in flow if r.get("close")]
    now = dt.datetime.now(KST)
    today = now.strftime("%Y%m%d")
    signs = []
    if flow and flow[0].get("date") != today and now.weekday() < 5 and now.hour * 60 + now.minute >= 540:
        signs.append(1 if chg_pct > 0 else -1 if chg_pct < 0 else 0)  # 오늘 장중: 오늘 등락 먼저
    signs += [1 if a > b else -1 if a < b else 0 for a, b in zip(closes, closes[1:])]
    if not signs or not signs[0]:
        return 0
    n = 0
    for x in signs:
        if x != signs[0]:
            break
        n += 1
    return n * signs[0]


_streak_pending = []


def _with_streak(rows):
    out = [{**r, "streak": _streak(r["code"], r["chgPct"])} for r in rows]
    with _streak_lock:
        todo, _streak_pending[:] = list(_streak_pending), []
    if todo:
        threading.Thread(target=_fill_flows, args=(todo,), daemon=True).start()
    return out


# ───────── 순간 급등 감지: 1분마다 받은 전 종목 시세를 몇 분 전과 비교 ─────────
_spk_snaps = []  # [(받은 시각, {코드: 가격})] 최근 것만
_spk_lock = threading.Lock()
SPK_JUMP = 3.0      # 2분 사이 이만큼(%) 넘게 오르면 (관심종목 기준; 일반 종목 4%는 화면에서 거름)
SPK_MIN_TV = 1000   # 오늘 거래대금 10억(백만원 단위) 이상만 — 거래 없는 종목의 튐 제외


def kr_spikes():
    now = dt.datetime.now(KST)
    mins = now.hour * 60 + now.minute
    if now.weekday() >= 5 or not (540 <= mins < 920):  # 정규장 9:00~15:20만
        return {"rows": [], "open": False, "fetchedAt": int(time.time())}
    d = cached(("kr_market_rows",), 60, _kr_market_rows)
    if not d:
        return {"error": "시세를 불러오지 못했습니다"}
    cur = {r["code"]: r["price"] for r in d["rows"] if r["price"]}
    with _spk_lock:
        if not _spk_snaps or _spk_snaps[-1][0] != d["fetchedAt"]:
            _spk_snaps.append((d["fetchedAt"], cur))
            del _spk_snaps[:-5]
        base = [x for x in _spk_snaps if 50 <= d["fetchedAt"] - x[0] <= 150]  # 1~2분 전 시세
    if not base:
        return {"rows": [], "open": True, "warming": True, "fetchedAt": d["fetchedAt"]}
    ind = kr_ind_map()
    out = []
    for r in d["rows"]:
        if r["tradeValue"] < SPK_MIN_TV or not r["price"]:
            continue
        lows = [b[1].get(r["code"]) for b in base if b[1].get(r["code"])]
        if not lows:
            continue
        lo = min(lows)
        jump = (r["price"] / lo - 1) * 100
        if jump >= SPK_JUMP:
            mins_ago = round((d["fetchedAt"] - base[[b[1].get(r["code"]) for b in base].index(lo)][0]) / 60)
            out.append({**r, "jump": round(jump, 2), "from": lo, "mins": max(1, mins_ago), "ind": ind.get(r["code"])})
    out.sort(key=lambda r: r["jump"], reverse=True)
    return {"rows": out[:40], "open": True, "fetchedAt": d["fetchedAt"]}


def _naver_day_chg(code, day):
    """야후 일봉에 그날이 없을 때 대신 쓰는 네이버 일봉 (종가, 등락률%)"""
    try:
        raw = urllib.request.urlopen(urllib.request.Request(
            f"https://fchart.stock.naver.com/sise.nhn?symbol={code}&timeframe=day&count=12&requestType=0",
            headers={"User-Agent": UA}), timeout=10).read().decode("euc-kr", "replace")
    except Exception:  # noqa: BLE001
        return None, None
    bars = [(a, float(c)) for a, c in re.findall(r'data="(\d{8})\|[^|]*\|[^|]*\|[^|]*\|([\d.]+)\|', raw)]
    for k, (a, c) in enumerate(bars):
        if a == day and k > 0 and bars[k - 1][1]:
            return c, (c / bars[k - 1][1] - 1) * 100
    return None, None


def _implied_base(r):
    """현재가와 등락률로 되짚은 전 거래일 정규장 종가(호가 단위로 맞춤). 거래가 없거나 장 시작 전후(08~09시, 기준일이 바뀌는 때)면 None"""
    n = dt.datetime.now(KST)
    if n.weekday() < 5 and 475 <= n.hour * 60 + n.minute < 545:
        return None
    if not r or not r.get("price") or not r.get("volume") or r.get("chgPct") is None or r["chgPct"] <= -99:
        return None
    v = r["price"] / (1 + r["chgPct"] / 100)
    tick = next((u for lim, u in ((2000, 1), (5000, 5), (20000, 10), (50000, 50), (200000, 100), (500000, 500)) if v < lim), 1000)
    return float(round(v / tick) * tick)


def _fix_prev_days(r):
    """야후 일봉이 틀린 종목(그날 종가가 빠졌거나 분할 비율이 잘못 들어감): 1일 전 종가가 공식 전일 종가와 2% 넘게 다르면 네이버 일봉으로 바꿈"""
    imp, d1 = _implied_base(r), r.get("d1")
    if not imp or not d1 or abs(d1["price"] / imp - 1) <= 0.02:
        return
    for key in ("d7", "d6", "d5", "d4", "d3", "d2"):
        day = r.get(key + "Date")
        p = cached(("nv_day_chg", r["code"], day), 600, lambda: _naver_day_chg(r["code"], day)) if day else None
        r[key] = {"price": p[0], "chgPct": p[1]} if p and p[0] else None
    b = r.get("d2")
    r["d1"] = {"price": imp, "chgPct": (imp / b["price"] - 1) * 100 if b else None}


def _with_prev_days(rows):
    """rows 에 d1·d2 = 1일 전·2일 전 정규장 종가와 그날 등락률 (최근 거래일 기준).
    월요일이면 1일 전 = 지난 금요일, 2일 전 = 지난 목요일. 비는 칸이 없도록 일봉이 없거나 낡았으면 바로 다시 받고,
    그래도 없으면 네이버 일봉으로 채움"""
    T = _latest_day()
    days = [d for d in _trade_days() if T and d < T]
    if len(days) < 2:
        return rows
    d1, d2 = days[-1], days[-2]
    sym = lambda r: r["code"] + (".KQ" if r.get("market") == "KOSDAQ" else ".KS")  # noqa: E731

    def calc(r):
        s = sym(r)
        return (_official_chg(s, d1), _official_chg(s, d2)) if _cache.get(("krx_daily", s)) else ((None, None), (None, None))
    got = {sym(r): calc(r) for r in rows}
    # 일봉이 아직 없거나(서버를 막 켰을 때), 낡아서 그날이 빠진 종목은 지금 한꺼번에 다시 받음
    redo = [s for s, (a, b) in got.items() if a[0] is None or b[0] is None]
    if redo:
        for s in redo:
            _cache.pop(("krx_daily", s), None)
        with ThreadPoolExecutor(max_workers=16) as ex:
            list(ex.map(krx_daily, redo))
        for r in rows:
            if sym(r) in redo:
                got[sym(r)] = calc(r)
    # 그래도 빈 칸은 네이버 일봉으로
    miss = [r for r in rows if None in (got[sym(r)][0][0], got[sym(r)][1][0])]
    if miss:
        with ThreadPoolExecutor(max_workers=16) as ex:
            nv = dict(zip([sym(r) for r in miss], ex.map(lambda r: (_naver_day_chg(r["code"], d1), _naver_day_chg(r["code"], d2)), miss)))
        for s, (a, b) in nv.items():
            oa, ob = got[s]
            got[s] = (oa if oa[0] is not None else a, ob if ob[0] is not None else b)
    out = []
    for r in rows:
        a, b = got[sym(r)]
        out.append({**r, "d1": {"price": a[0], "chgPct": a[1]} if a[0] else None,
                    "d2": {"price": b[0], "chgPct": b[1]} if b[0] else None, "d1Date": d1, "d2Date": d2})
    # 3일 전~7일 전: 위에서 받은 일봉을 그대로 쓰고, 빈 칸만 네이버 일봉으로
    for key, day in [(f"d{n}", days[-n] if len(days) >= n else None) for n in range(3, 8)]:
        if not day:
            continue

        def past(r, day=day):
            p = _official_chg(sym(r), day) if _cache.get(("krx_daily", sym(r))) else (None, None)
            return p if p[0] is not None else cached(("nv_day_chg", r["code"], day), 600, lambda: _naver_day_chg(r["code"], day)) or (None, None)
        with ThreadPoolExecutor(max_workers=16) as ex:
            got = list(ex.map(past, out))
        for r, p in zip(out, got):
            r[key] = {"price": p[0], "chgPct": p[1]} if p[0] else None
            r[key + "Date"] = day
    for r in out:
        _fix_prev_days(r)
        # 최근 상장한 종목: 상장 첫날은 전날이 없어 등락률은 비우고 종가만 넣음
        bars = (_cache.get(("krx_daily", sym(r))) or (0, None))[1] or []
        if 0 < len(bars) < 10:
            for n in range(1, 8):
                if r.get(f"d{n}Date") == bars[0][0] and not r.get(f"d{n}"):
                    r[f"d{n}"] = {"price": bars[0][1], "chgPct": None, "first": True}
    return out


def kr_chg_top(market="all"):
    return _kr_rank("chgPct", market, reg=True)


def _candle_score(o):
    """캔들 모양 점수 (화면 ckScore 와 같은 식): 범위 중 현재가 위치 60 + 시가 대비 몸통 ±30 − 윗꼬리 20"""
    P, O = o["close"], o["open"] or o["close"]
    H, L = max(o["high"] or P, P), min(o["low"] or P, P)
    pos = (P - L) / (H - L) if H > L else 1
    body, wick = P / O - 1, (H - P) / P
    return pos * 60 + max(-1, min(1, body / 0.1)) * 30 - min(1, wick / 0.05) * 20


def kr_candle50(market="all", n=50):
    """정규장 캔들순위50: 거래대금 상위 300종목(제외 기준 적용) 중 오늘 정규장 캔들 점수 상위 50"""
    def load():
        d = cached(("kr_market_rows",), 60, _kr_market_rows)
        if not d:
            return {"error": "순위를 불러오지 못했습니다"}
        pool = [r for r in d["rows"] if (market not in ("KOSPI", "KOSDAQ") or r["market"] == market)
                and r["volume"] > 0 and r["price"] > KR_MIN_PRICE and abs(r["chgPct"]) <= KR_LIMIT]
        pool = _drop_low_volume(_drop_thin_laggards(pool))
        top = _with_ohlc(sorted(pool, key=lambda r: r["tradeValue"], reverse=True)[:300])
        top = sorted((r for r in top if r.get("ohlc") and r["ohlc"].get("close")),
                     key=lambda r: _candle_score(r["ohlc"]), reverse=True)[:n + 15]
        ind = kr_ind_map()
        rows = _with_prev_days(_with_streak([{**r, "ind": ind.get(r["code"])} for r in top]))
        rows = [r for r in rows if not _no_limit(r)][:n]
        return {"rows": rows, "total": len(pool), "fetchedAt": d["fetchedAt"]}
    return cached(("kr_candle50", market), 20, load)


# ───────── 순간변동알림: 10초 새 등락률이 갑자기 크게 바뀐 종목 (아침 8시 ~ 저녁 8시, 5초마다 전 종목 표본) ─────────
JUMP_ALERT = 2.0     # 10초 새 등락률이 ±2%p 넘게 바뀌면 긴급 경보 후보
_jump = {"hist": {}, "rows": [], "events": [], "at": 0, "ses": None, "open": {"day": None, "pre": {}, "krx": {}}}
JUMP_OPEN = 3.0      # 장 시작(08:00 NXT·09:00 정규장) 5분 안에 전날 종가보다 +3% 이상이면 '시작 급등'
JUMP_OPEN_MIN = 5    # 시작 뒤 몇 분까지를 '시작'으로 볼지


def kr_leaders():
    """최근 시장 주도주: 거래일마다 거래대금 상위 30 중 +2% 이상 오른 종목을 기록해 최근 5거래일 동안 나온 횟수"""
    def load():
        d = cached(("kr_market_rows",), 60, _kr_market_rows)
        hist = dict(_keep.get("leaders") or {})
        day = _latest_day()
        if d and d.get("rows") and day:
            top = sorted(d["rows"], key=lambda r: r["tradeValue"], reverse=True)[:30]
            cur = [r["code"] for r in top if r["chgPct"] >= 2]
            if cur and hist.get(day) != cur:
                hist[day] = cur
                hist = dict(sorted(hist.items())[-5:])
                keep("leaders", hist)
        cnt = {}
        for codes in hist.values():
            for c in codes:
                cnt[c] = cnt.get(c, 0) + 1
        return {"codes": cnt, "days": sorted(hist)}
    return cached(("kr_leaders",), 120, load) or {"codes": {}, "days": []}


def _jump_open_list(ses, today, down=False):
    """장 시작 급등 목록: 시작 5분 안 최고 등락률(전날 정규장 종가 대비) 순, 최대 30종목.
    down=True 면 급락 목록: 시작 5분 안 최저 등락률이 -3% 이하, 많이 빠진 순 최대 20종목"""
    O = _jump.get("open") or {}
    if O.get("day") != today:
        return []
    uni, H, lead = _jump_universe(), _jump["hist"], kr_leaders()["codes"]
    out = []
    for code, r in (O.get(ses) or {}).items():
        lo = r.get("low", r["first"])
        if (lo > -JUMP_OPEN) if down else (r["peak"] < JUMP_OPEN):
            continue
        h = H.get(code)
        out.append({**(uni.get(code) or {}), "code": code, "first": round(r["first"], 2), "peak": round(r["peak"], 2), "low": round(lo, 2),
                    "now": round(h[-1][2], 2) if h else round(r["last"], 2), "price": h[-1][1] if h else r["p"],
                    "open": r["p0"], "lead": lead.get(code, 0)})
    if down:
        out.sort(key=lambda x: x["low"])
        return out[:20]
    out.sort(key=lambda x: x["peak"], reverse=True)
    return out[:30]
_jump_lock = threading.Lock()


def _jump_universe():
    """감시 종목: 1만원 이하·거래량 하위 30%·거래량과 등락률이 함께 하위 30%·가격제한폭 초과 종목을 뺀 코스피·코스닥 전 종목"""
    def load():
        d = cached(("kr_market_rows",), 60, _kr_market_rows)
        if not d:
            return None
        pool = [r for r in d["rows"] if r["volume"] > 0 and r["price"] > KR_MIN_PRICE and abs(r["chgPct"]) <= KR_LIMIT]
        ind = kr_ind_map()
        if len(pool) < 100:
            # 9시 전(NXT 아침장)엔 정규장 거래량이 아직 0 → 마지막으로 만든 감시 목록을 그대로 씀
            last = _keep.get("jump_uni")
            if last:
                return {c: {**r, "ind": ind.get(c) or r.get("ind")} for c, r in last.items()}
            pool = sorted([r for r in d["rows"] if r["price"] > KR_MIN_PRICE], key=lambda r: r.get("mcap") or 0, reverse=True)[:800]
            return {r["code"]: {"code": r["code"], "name": r["name"], "market": r["market"], "symbol": r["symbol"],
                                "ind": ind.get(r["code"]), "tradeValue": r["tradeValue"], "volume": r["volume"]} for r in pool}
        pool = _drop_low_volume(_drop_thin_laggards(pool))
        out = {r["code"]: {"code": r["code"], "name": r["name"], "market": r["market"], "symbol": r["symbol"],
                           "ind": ind.get(r["code"]), "tradeValue": r["tradeValue"], "volume": r["volume"]} for r in pool}
        if len(out) >= 100 and dt.datetime.now(KST).hour >= 10:   # 정규장 거래가 충분히 쌓인 목록을 다음 날 아침용으로 저장
            keep("jump_uni", out)
        return out
    return cached(("jump_uni",), 300, load) or {}


def _jump_px(x, m):
    """지금 열린 장의 가격·등락률: NXT 아침장(08:00~)·저녁장(15:30~)이면 NXT, 정규장이면 KRX. 거래 안 되는 시간이면 None"""
    o = x.get("overMarketPriceInfo") or {}
    if (m < 540 or m >= 930) and o.get("overMarketStatus") == "OPEN" and o.get("tradingSessionType") in ("PRE_MARKET", "AFTER_MARKET"):
        p = num(o.get("overPrice"))
        fr = num(o.get("fluctuationsRatio"))
        if (o.get("compareToPreviousPrice") or {}).get("name") in ("FALLING", "LOWER_LIMIT"):
            fr = -abs(fr)
        return (p, fr, "pre" if o["tradingSessionType"] == "PRE_MARKET" else "after") if p and not _nxt_no_trade(o) else None
    if 540 <= m < 930 and x.get("marketStatus") == "OPEN":
        c = num(x.get("closePriceRaw") or x.get("closePrice"))
        diff = num(x.get("compareToPreviousClosePriceRaw") or x.get("compareToPreviousClosePrice"))
        if (x.get("compareToPreviousPrice") or {}).get("name") in ("FALLING", "LOWER_LIMIT"):
            diff = -abs(diff)
        return (c, diff / (c - diff) * 100 if c - diff else 0, "krx") if c else None
    return None


def _jump_tick():
    n = dt.datetime.now(KST)
    m = n.hour * 60 + n.minute
    if n.weekday() >= 5 or not (480 <= m <= 1200):
        return
    uni = _jump_universe()
    codes = list(uni)
    if not codes:
        return

    def get(chunk):
        try:
            return get_json("https://polling.finance.naver.com/api/realtime/domestic/stock/" + ",".join(chunk)).get("datas", [])
        except Exception:  # noqa: BLE001
            return []
    datas = [x for part in _pool.map(get, [codes[i:i + 200] for i in range(0, len(codes), 200)]) for x in part]
    now = time.time()
    rows, events, ses_seen = [], [], set()
    today = n.strftime("%Y%m%d")
    with _jump_lock:
        H = _jump["hist"]
        O = _jump["open"]
        if O.get("day") != today:
            O.update(day=today, pre={}, krx={})
        for x in datas:
            code = x.get("itemCode")
            px = _jump_px(x, m)
            if not code or not px or code not in uni:
                continue
            p, chg, ses = px
            ses_seen.add(ses)
            st = 480 if ses == "pre" else 540 if ses == "krx" else None
            if st is not None and st <= m < st + JUMP_OPEN_MIN:   # 장 시작 5분: 첫 가격·최고 등락률 기록
                rec = O[ses].get(code)
                if rec is None:
                    O[ses][code] = {"first": chg, "peak": chg, "low": chg, "last": chg, "p0": p, "p": p}
                else:
                    rec.update(peak=max(rec["peak"], chg), low=min(rec.get("low", chg), chg), last=chg, p=p)
            h = H.setdefault(code, [])
            h.append((now, p, chg))
            while h and now - h[0][0] > 75:
                h.pop(0)
            old10 = next((s for s in reversed(h) if now - s[0] >= 9), None)
            if not old10 or now - old10[0] > 25:   # 10초 전 표본이 없거나 너무 오래됨(장 시작 직후·끊김)
                continue
            old60 = next((s for s in reversed(h) if now - s[0] >= 55), None)
            d10 = chg - old10[2]
            r = {**uni[code], "price": p, "chgPct": chg, "ses": ses, "d10": d10, "from": old10[1],
                 "secs": round(now - old10[0]), "d60": (chg - old60[2]) if old60 else None}
            rows.append(r)
            if abs(d10) >= JUMP_ALERT:
                events.append({**r, "t": int(now)})
        rows.sort(key=lambda r: abs(r["d10"]), reverse=True)
        _jump["rows"] = [r for r in rows if r["d10"]][:50]
        _jump["events"] = [e for e in _jump["events"] if now - e["t"] <= 180] + events
        _jump["at"] = int(now)
        _jump["ses"] = "after" if "after" in ses_seen else "pre" if "pre" in ses_seen else "krx" if ses_seen else None
        for code in [c for c, h in H.items() if h and now - h[-1][0] > 300]:
            del H[code]


def kr_jump():
    kr_leaders()
    _jump_universe()   # 캐시를 먼저 채워 둬서 잠금 안에서 오래 기다리지 않게
    with _jump_lock:
        today = dt.datetime.now(KST).strftime("%Y%m%d")
        op = {s: _jump_open_list(s, today) for s in ("pre", "krx")}
        opd = {s: _jump_open_list(s, today, True) for s in ("pre", "krx")}
        return {"rows": list(_jump["rows"]), "events": list(_jump["events"]), "at": _jump["at"], "fetchedAt": _jump["at"],
                "ses": _jump["ses"], "alert": JUMP_ALERT, "day": today, "open": op, "openDn": opd, "openPct": JUMP_OPEN, "openMin": JUMP_OPEN_MIN}


CANDLE_SRC = {"tv": ("tradeValue", "거래대금"), "vr": ("volume", "거래량"), "cr": ("chgPct", "등락률")}


def kr_candle_pool(market="all", src="all"):
    """정규장 캔들챠트순위100: 오늘 순위100(거래대금·거래량·등락률) 종목을 합쳐 줌 — 캔들 순위 정렬은 화면에서"""
    keys = [src] if src in CANDLE_SRC else list(CANDLE_SRC)
    seen, rows, fetched = {}, [], 0
    for k in keys:
        d = _kr_rank(CANDLE_SRC[k][0], market)
        fetched = max(fetched, d.get("fetchedAt") or 0)
        for r in d.get("rows") or []:
            if r["code"] in seen:
                seen[r["code"]]["src"].append(CANDLE_SRC[k][1])
                continue
            seen[r["code"]] = {**r, "src": [CANDLE_SRC[k][1]]}
            rows.append(seen[r["code"]])
    return {"rows": _with_ohlc(rows, live=True), "total": len(rows), "fetchedAt": fetched}


def kr_finder_pool(market="all", n=200):
    """자동관심종목찾기 후보: 거래가 충분한 종목(거래량 하위 30% 제외, 거래대금 30억 이상)을 거래대금 순으로 n개"""
    d = cached(("kr_market_rows",), 60, _kr_market_rows)
    if not d:
        return {"error": "종목을 불러오지 못했습니다"}
    pool = [r for r in d["rows"] if r["volume"] > 0 and r["price"] > 0
            and (market not in ("KOSPI", "KOSDAQ") or r["market"] == market)]
    pool = [r for r in _drop_low_volume(pool) if r["tradeValue"] >= 3000]
    ind = kr_ind_map()
    rows = [{**r, "ind": ind.get(r["code"])} for r in sorted(pool, key=lambda r: r["tradeValue"], reverse=True)[:n]]
    return {"rows": rows, "total": len(pool), "fetchedAt": d["fetchedAt"]}


def _low3m_safe(sym):
    try:
        return _low3m(sym)
    except Exception:  # noqa: BLE001
        return None


def _pb_peak(bars):
    """3개월 안에서 종가가 가장 높았던 날과 그 종가 대비 지금 하락률"""
    i = max(range(len(bars)), key=lambda k: bars[k][1])
    return {"peak": bars[i][1], "peakDay": bars[i][0], "peakDrop": round((bars[-1][1] / bars[i][1] - 1) * 100, 2),
            "since": bars[0][0]}


_vol6m = {}  # sym → [(YYYYMMDD, 거래량)] 6개월 (종가와 같은 응답에서 같이 저장)


def _closes6m(sym):
    """최근 6개월 정규장 일봉 종가 [(YYYYMMDD, 종가)] — 야후 KRX 일봉"""
    try:
        raw = get_yahoo("/v8/finance/chart/" + urllib.parse.quote(sym) + "?range=6mo&interval=1d")["chart"]["result"][0]
    except Exception:  # noqa: BLE001
        return None
    _vol6m[sym] = [(dt.datetime.fromtimestamp(t, KST).strftime("%Y%m%d"), v)
                   for t, v in zip(raw.get("timestamp") or [], raw["indicators"]["quote"][0].get("volume") or []) if v]
    return [(dt.datetime.fromtimestamp(t, KST).strftime("%Y%m%d"), c)
            for t, c in zip(raw.get("timestamp") or [], raw["indicators"]["quote"][0].get("close") or []) if c] or None


def _pb_vol_ratio(r):
    """오늘 거래량 ÷ 앞 20거래일 평균. 장중에는 지난 시간만큼만 기대치로 잡아 비교(아침에 거래가 몰리는 점 반영)"""
    day = _latest_day()
    prev = [v for a, v in _vol6m.get(r["symbol"], []) if day and a < day][-20:]
    if len(prev) < 10 or not r.get("volume"):
        return None
    n = dt.datetime.now(KST)
    m = n.hour * 60 + n.minute
    part = max(0.1, (m - 540) / 390) ** 0.7 if n.weekday() < 5 and 540 <= m < 930 else 1
    return r["volume"] / (sum(prev) / len(prev) * part)


def _pb_score(g, r, fin, fin_sec, vrank):
    """조정받은 종목 매수 추천 점수 100 = 실적 50 + 거래량 20 + 조정 위치 20 + 단기 흐름 10. 영업적자·실적 자료 없음은 순위에서 뺌"""
    s = _sec5_score({"fin": fin, "finSec": fin_sec}, 0, 1)
    why = [w for w in s["why"] if not w.startswith(("업종 거래대금", "영업이익 +", "영업이익 -", "매출 ", "최근 4분기"))][:2]  # 증가율은 상자에 따로 나옴
    earn = s["sf"] / 60 * 50
    chg, vx = r.get("chgPct") or 0, _pb_vol_ratio(r)
    vol = 6.0
    if vx is not None:
        if chg >= 0:
            vol = max(0.0, min(1.0, (vx - 0.5) / 1.5)) * 14
            if vx >= 1.5:
                why.append(f"거래량 실린 상승({vx:.1f}배)")
        else:
            vol = 10 - max(0.0, min(1.0, (vx - 0.7) / 0.8)) * 10
            if vx >= 1.5:
                why.append(f"⚠ 거래량 실린 하락({vx:.1f}배)")
            elif vx <= 0.7:
                why.append(f"매도 물량 줄어듦({vx:.1f}배)")
    vol += 6 * max(0.0, 1 - (vrank - 1) / 300) if vrank else 0
    d = -g["peakDrop"]  # 3개월 최고 종가 대비 내린 %
    pos = d * 2 if d < 10 else 20 if d <= 35 else max(0.0, 20 - (d - 35) * 0.8)
    if d > 50:
        why.append(f"⚠ 3개월 고점 대비 -{d:.0f}% (추세 무너짐)")
    flow = (5 if chg > 0 else 0) + (5 - min(5, g["downDays"]))
    loss = fin.get("op4") is not None and fin["op4"] <= 0
    score = round(earn + vol + pos + flow)
    none = fin.get("op4") is None
    return {"score": score, "parts": [round(earn), round(vol), round(pos), round(flow)], "vx": round(vx, 2) if vx is not None else None,
            "out": "영업적자" if loss else "실적 자료 없음" if none else None,
            "verdict": "주의" if loss else "관망" if none else "매수 추천" if score >= 70 else "관심" if score >= 55 else "관망",
            "why": why, "opG": s["opG"], "salesG": s["salesG"], "op4": fin.get("op4")}


def _pb_fin(code):
    try:
        return cached(("sec5fin", code), 6 * 3600, lambda: _sec5_fin(code)) or {}
    except Exception:  # noqa: BLE001
        return {}


def _months_ago(day, m):
    """YYYYMMDD 에서 m개월 전 같은 날 (말일 넘치면 그 달 말일)"""
    y, mo, d = int(day[:4]), int(day[4:6]) - m, int(day[6:])
    while mo < 1:
        y, mo = y - 1, mo + 12
    import calendar
    return f"{y:04d}{mo:02d}{min(d, calendar.monthrange(y, mo)[1]):02d}"


def _ago(bars, day):
    """day 또는 그 직전 거래일 종가와 그 대비 지금 등락률"""
    prev = [b for b in bars if b[0] <= day]
    if not prev:
        return None
    a, c = prev[-1]
    return {"day": a, "close": c, "pct": round((bars[-1][1] / c - 1) * 100, 2)}


def _pb_one(r, today, live):
    """한 종목의 최근 3개월 정규장 종가 — 지난 최고가(3개월 종가 최고) 기준·5일 전 종가 기준 하락률. 장중엔 오늘 값을 지금 가격으로"""
    bars = list(cached(("d6m", r["symbol"]), 600, lambda: _closes6m(r["symbol"])) or []) or list(krx_daily(r["symbol"]) or [])
    if not bars:
        return None
    if live and r.get("basis") == "krx" and r.get("price"):
        if bars[-1][0] == today:
            bars[-1] = (today, r["price"])
        elif bars[-1][0] < today:
            bars.append((today, r["price"]))
    if len(bars) < 6:
        return None
    w = bars[-6:]
    # 현재가·고점 대비 하락률은 마지막 거래 가격(NXT 아침·저녁장, 시간외 포함)으로. 하루하루 종가(days)는 정규장 종가 그대로
    now, td = r.get("price"), r.get("tday") or ""
    if now and td:
        bars = list(bars)
        if bars[-1][0] == td:
            bars[-1] = (td, now)
        elif bars[-1][0] < td:
            bars.append((td, now))
    else:
        now = None
    days = [{"day": a, "close": c, "chg": round((c / w[i][1] - 1) * 100, 2)} for i, (a, c) in enumerate(w[1:])]
    hi_i = max(range(6), key=lambda i: w[i][1])
    last = w[-1][1]
    cur = now or last
    drop = (cur / w[hi_i][1] - 1) * 100
    return {"code": r["code"], "name": r["name"], "market": r["market"], "symbol": r["symbol"],
            "price": cur, "chgPct": r.get("chgPct"), "late": bool(r.get("late")), "basis": r.get("basis"), "krxClose": last, "krxDay": w[-1][0], "base": w[0][1], "baseDay": w[0][0], "days": days,
            "high": w[hi_i][1], "highDay": w[hi_i][0], "drop": round(drop, 2),
            "cum5": round((cur / w[0][1] - 1) * 100, 2),
            "downDays": sum(1 for d in days if d["chg"] < 0),
            **_pb_peak([b for b in bars if b[0] >= _months_ago(today, 3)] or bars),
            "ago": {k: _ago(bars, _months_ago(today, m)) for k, m in (("m1", 1), ("m3", 3), ("m6", 6))},
            "peaks": {**{k: _pb_peak([b for b in bars if b[0] >= _months_ago(today, m)] or bars)
                         for k, m in (("m1", 1), ("m3", 3), ("m6", 6))}, "d5": _pb_peak([b for b in bars if b[0] >= (dt.datetime.strptime(today, "%Y%m%d") - dt.timedelta(days=7)).strftime("%Y%m%d")] or bars[-6:]),
                      "d10": _pb_peak([b for b in bars if b[0] >= (dt.datetime.strptime(today, "%Y%m%d") - dt.timedelta(days=10)).strftime("%Y%m%d")] or bars[-8:])},  # 일주일전·10일전기준
            "pts": [[b[0], b[1]] for b in bars if b[0] >= _months_ago(today, 6)],  # 기간 그래프용 6개월 종가
            "tradeValue": r["tradeValue"], "mcap": r.get("mcap")}


def _pool_of(syms, market="all"):
    """관심종목 등 고른 종목의 오늘 시세 행 (거래량 거르기 없음)"""
    d = cached(("kr_market_rows",), 60, _kr_market_rows)
    if not d:
        return {"error": "종목을 불러오지 못했습니다"}
    want = {x.split(".")[0] for x in syms}
    return {"rows": [r for r in d["rows"] if r["code"] in want
                     and (market not in ("KOSPI", "KOSDAQ") or r["market"] == market)]}


def kr_pullback(market="all", n=50, syms=None):
    """조정받은종목순위: 거래대금 상위 200종목(또는 고른 종목) 중 최근 5거래일 종가 고점 대비 많이 내린 순"""
    def load():
        pool = _pool_of(syms, market) if syms else kr_finder_pool(market, 200)
        if pool.get("error"):
            return pool
        now = dt.datetime.now(KST)
        today, live = now.strftime("%Y%m%d"), now.weekday() < 5 and now.hour * 60 + now.minute >= 540
        with ThreadPoolExecutor(max_workers=16) as ex:
            got = list(ex.map(lambda r: _pb_one(r, today, live), pool["rows"]))
            fins = dict(zip([r["code"] for r in pool["rows"]], ex.map(_pb_fin, [r["code"] for r in pool["rows"]])))
        # 거래량과 전체 시장(코스피+코스닥) 거래량 순위
        mk = (cached(("kr_market_rows",), 60, _kr_market_rows) or {}).get("rows") or []
        vrank = {r["code"]: i + 1 for i, r in enumerate(sorted((r for r in mk if r["volume"] > 0), key=lambda r: r["volume"], reverse=True))}
        ind, src = kr_ind_map(), {r["code"]: r for r in pool["rows"]}
        for g in got:
            if not g:
                continue
            c = g["code"]
            fs = any(k in (ind.get(c) or "") for k in ("은행", "증권", "보험", "금융", "카드", "창업투자"))
            g.update(ind=ind.get(c), volume=src[c]["volume"], vrank=vrank.get(c), vtotal=len(vrank), buy=_pb_score(g, src[c], fins.get(c) or {}, fs, vrank.get(c)))
        rows = sorted([g for g in got if g], key=lambda g: g["peakDrop"])
        return {"rows": rows, "pool": len(pool["rows"]), "fetchedAt": int(time.time())}
    if syms:
        n = 300
    return cached(("kr_pullback", market, tuple(sorted(syms or []))), 90, load) or {"error": "자료를 불러오지 못했습니다"}


# ───────── 장기보유 추천 (조정받은 종목 + 미래산업·정책) ─────────
# 분야: 키 → (이름, 점수 25점 만점, 근거). 점수는 정부 2027년 예산안(2026-09-01 의결)·국민성장펀드 비중과 산업 성장성을 보고 직접 정한 값 — 정책이 바뀌면 여기만 고치면 됨
LONG_FIELD = {
    "semi": ("반도체", 25, "2027년 예산안 K-반도체 지원 1.3조→3.4조원, 국민성장펀드 핵심 투자 분야"),
    "ai": ("AI·데이터센터", 25, "2027년 예산안 AI 모델·서비스 12.2조원, 3대 메가프로젝트에 AI 데이터센터 포함"),
    "robot": ("로봇·피지컬 AI", 25, "2027년 예산안 피지컬 AI 3.1조원, 3대 메가프로젝트"),
    "grid": ("전력망·전력기기", 23, "2027년 에너지 대전환 예산 4.2조→6.6조원, AI 데이터센터 전력 수요"),
    "nuke": ("원전", 21, "정부가 반도체 다음으로 키우는 산업에 원자력 포함, 전력 수요 증가"),
    "defense": ("방산·우주항공", 21, "2027년 국방·K-방산 연구개발 5조원, 우주항공 육성"),
    "bio": ("바이오", 20, "국민성장펀드 바이오·백신 11.6조원, 고령화 수요"),
    "renew": ("태양광·재생에너지", 19, "에너지 대전환 예산 확대 대상"),
    "battery": ("2차전지·ESS", 18, "송전단 ESS 구축 5,724억원, 전기차·전력저장 수요"),
    "security": ("보안·양자", 18, "AI 확산으로 보안 수요 증가 (직접 지원 예산은 확인 못 함)"),
    "ship": ("조선", 17, "친환경·LNG선 교체 수요 (2027년 직접 지원 예산은 확인 못 함)"),
    "car": ("미래차", 16, "국민성장펀드 모빌리티 15.4조원"),
    "net": ("차세대 통신", 15, "AI 데이터 통신량 증가 (직접 지원 예산은 확인 못 함)"),
}
# 업종만으로 분야가 정해지는 것 (소프트웨어·제약·자동차부품처럼 회사마다 사업이 다른 업종은 아래 종목 목록으로만 정함)
LONG_IND = {"반도체": "semi", "반도체와반도체장비": "semi", "전기장비": "grid", "조선": "ship", "우주항공과국방": "defense", "생물공학": "bio",
            "생명과학도구및서비스": "bio", "건강관리기술": "bio", "자동차": "car", "통신장비": "net"}
# 업종과 실제 사업이 다른 종목 (None = 미래산업에 넣지 않음)
LONG_CODE = {c: k for k, cs in {
    "semi": "009150 353200 222800 007810 011070 000150 356860 007660 195870 098460 004710 033240 011790",
    "ai": "035420 035720 017670 018260 064400 030200 443670 304100 420610 486990",
    "robot": "388720 277810 454910 108490 090710 319400 058610 389500 437730 322180 0035S0 190510 125490 307950 448900 160190 098460 017800 126640 468670 264850",
    "grid": "015760 006260 001440 000500 103590 033100 062040 298040 267260 010120 024840 001820",
    "nuke": "034020 052690 051600 000720 047040 083650 105840 100840",
    "defense": "003570 064960 103140 368770 347700 189300 099320 211270",
    "bio": "207940 068270 128940 000100 069620 326030 302440 328130 310210",
    "renew": "010060 322000 011930 086390 475150 009830 389260 112610 100090",
    "battery": "373220 006400 086520 247540 003670 051910 066970 078600 005070 121600 348370 361610 093370 457190 178320",
    "security": "263860 053800 150900 430690 042510 446840 356680 115500 056360 203650 317120 131760 331740 456010 192250 488280 041460 053300 489790",
    "car": "012330 204320 005850",
    "net": "010170 032640",
}.items() for c in cs.split()}
for _n, _a, _cs, *_ in SEC5_THEMES:  # 섹터별상위5분석의 로봇·로봇부품 종목
    if _n in ("로봇", "로봇부품"):
        for _c in _cs:
            LONG_CODE.setdefault(_c, "robot")


def _long_field(code, ind):
    if code in LONG_CODE:
        return LONG_CODE[code]
    return LONG_IND.get(ind or "")


def _long_outlook(sym):
    """증권사 전망: 올해 예상 영업이익 증가율(작년 실적 대비)과 평균 목표가"""
    def load():
        j = get_json(f"https://m.stock.naver.com/api/stock/{sym[:6]}/finance/annual", "https://m.stock.naver.com/")
        fi = (j or {}).get("financeInfo") or {}
        ks = fi.get("trTitleList") or []
        row = next((r for r in fi.get("rowList") or [] if r.get("title") == "영업이익"), {}).get("columns") or {}

        def val(k):
            try:
                return float(str((row.get(k) or {}).get("value")).replace(",", ""))
            except ValueError:
                return None
        est = [(k["key"], val(k["key"])) for k in ks if k.get("isConsensus") == "Y"]
        act = [(k["key"], val(k["key"])) for k in ks if k.get("isConsensus") != "Y"]
        e, a = (est or [(None, None)])[0], (act or [(None, None)])[-1]
        return {"year": (e[0] or "")[:4], "est": e[1], "prev": a[1], "ops": [v for _, v in act if v is not None][-3:]}
    try:
        o = cached(("longout", sym), 6 * 3600, load) or {}
    except Exception:  # noqa: BLE001
        o = {}
    return {**o, "target": (fund(sym) or {}).get("target")}


def _long_score(g, out):
    """장기보유 점수 100 = 실적 30(최근 20·3년 꾸준함 10) + 미래산업·정책 25 + 전망 20 + 조정 15 + 거래량 10"""
    f = LONG_FIELD[g["field"]]
    ops = out.get("ops") or []
    plus = sum(1 for v in ops if v > 0)
    keep = plus * 2.5 + (2.5 if len(ops) >= 2 and ops[-1] > ops[0] > 0 else 0)  # 흑자 해마다 2.5점 + 흑자를 지키며 늘었으면 2.5점
    fin = g["buy"]["parts"][0] / 50 * 20 + keep
    cl = lambda v, a, b: max(0.0, min(1.0, (v - a) / (b - a)))  # noqa: E731
    grow = up = None
    e, p = out.get("est"), out.get("prev")
    if e is not None and p is not None:
        grow = e / p - 1 if p > 0 else (9.99 if e > 0 else -1.0)
    if out.get("target") and g["price"]:
        up = out["target"] / g["price"] - 1
    look = (3 if grow is None else cl(grow, -0.1, 1.2) * 10) + (3 if up is None else cl(up, 0, 1.2) * 10)  # 전망 자료가 없으면 각각 3점만
    d = -g["peakDrop"]
    adj = cl(d, 5, 35) * 15 if d <= 45 else max(5.0, 15 - (d - 45) * 0.5)
    vol = (6 * max(0.0, 1 - (g["vrank"] - 1) / 500) if g.get("vrank") else 0) + cl(g["buy"]["vx"] if g["buy"]["vx"] is not None else 0.5, 0.4, 1.2) * 4
    parts = [round(fin), f[1], round(look), round(adj), round(vol)]
    cut = 10 if ops and plus < 2 else 0  # 3년 중 흑자가 한 해뿐이면 10점 깎음 (한 해도 없으면 순위에서 뺌)
    return {"score": sum(parts) - cut, "cut": cut, "parts": parts, "grow": grow, "up": up, "plus": plus, "years": len(ops), "target": out.get("target"), "year": out.get("year")}


def kr_long_pick(syms=None):
    """장기보유 추천: 조정받은종목순위(거래대금 상위 200 또는 관심종목)에서 흑자·미래산업·3개월 고점 대비 10% 이상 조정된 종목만 점수 순으로"""
    def load():
        d = kr_pullback("all", syms=syms)
        if d.get("error"):
            return d
        rows, drop = [], []
        for g in d["rows"]:
            b, fl = g["buy"], _long_field(g["code"], g.get("ind"))
            why = ("우선주 (보통주로 봄)" if not g["code"].endswith("0") and g["name"].rstrip("B").endswith("우") else
                   "미래산업·정책 분야 아님" if not fl else b["out"] if b["out"] else
                   "최근 분기 영업적자" if (_pb_fin(g["code"]).get("opQ") or 0) <= 0 else
                   f"조정이 작음 (3개월 고점 대비 {g['peakDrop']:.1f}%)" if g["peakDrop"] > -10 else
                   "거래대금 30억 미만" if g["tradeValue"] < 3000 else None)
            if why:
                drop.append({"symbol": g["symbol"], "name": g["name"], "why": why})
            else:
                rows.append({**g, "field": fl})
        with ThreadPoolExecutor(max_workers=12) as ex:
            outs = list(ex.map(lambda g: _long_outlook(g["symbol"]), rows))
        for g, o in zip(rows, outs):
            f = LONG_FIELD[g["field"]]
            g.update(long=_long_score(g, o), fieldName=f[0], fieldWhy=f[2])
            g.pop("ago", None)
        for g in [g for g in rows if g["long"]["years"] and not g["long"]["plus"]]:
            rows.remove(g)
            drop.append({"symbol": g["symbol"], "name": g["name"], "why": "최근 3년 모두 영업적자"})
        rows.sort(key=lambda g: (-g["long"]["score"], g["peakDrop"]))
        return {"rows": rows, "drop": drop, "pool": d["pool"], "fetchedAt": int(time.time())}
    return cached(("kr_long", tuple(sorted(syms or []))), 120, load) or {"error": "자료를 불러오지 못했습니다"}


def _low3m(sym):
    """최근 1년 정규장 일봉(그래프·기간별 최저가용)과 3개월 안의 가장 낮은 저가·가장 높은 고가 — 야후 KRX 일봉"""
    raw = get_yahoo("/v8/finance/chart/" + urllib.parse.quote(sym) + "?range=1y&interval=1d")["chart"]["result"][0]
    q = raw["indicators"]["quote"][0]
    bars = [(dt.datetime.fromtimestamp(t, KST).strftime("%Y%m%d"), lo, c, hi)
            for t, lo, c, hi in zip(raw.get("timestamp") or [], q.get("low") or [], q.get("close") or [], q.get("high") or [])
            if lo and c and hi]
    if not bars:
        return None
    cut = _months_ago(dt.datetime.now(KST).strftime("%Y%m%d"), 3)
    b3 = [b for b in bars if b[0] >= cut] or bars
    day, low, _, _ = min(b3, key=lambda b: b[1])
    hday, _, _, high = max(b3, key=lambda b: b[3])
    return {"symbol": sym, "low": low, "lowDay": day, "high": high, "highDay": hday,
            "close": bars[-1][2], "closeDay": bars[-1][0],
            "from": b3[0][0], "lowClose": min(b[2] for b in b3),
            "pts": [[b[0], round(b[2], 2), round(b[1], 2), round(b[3], 2)] for b in bars]}  # [날짜, 종가, 저가, 고가] 1년


def _up_metric(P):
    """기간 종가로 우상향 정도: 상승률·로그가격 직선 회귀 R²(꾸준함)·최대 낙폭·고점 대비 위치·오른 날 비율"""
    c = [p[1] for p in P if p[1]]
    n = len(c)
    if n < 20:
        return None
    ly = [math.log(x) for x in c]
    mx, my = (n - 1) / 2, sum(ly) / n
    sxy = sum((i - mx) * (v - my) for i, v in enumerate(ly))
    sxx = sum((i - mx) ** 2 for i in range(n))
    syy = sum((v - my) ** 2 for v in ly)
    pk, mdd, lo, mru = c[0], 0.0, c[0], 0.0
    for v in c:
        pk = max(pk, v)
        mdd = min(mdd, v / pk - 1)
        lo = min(lo, v)
        mru = max(mru, v / lo - 1)  # 최대 반등 (우하향용)
    return {"ret": c[-1] / c[0] - 1, "r2": (sxy * sxy / (sxx * syy)) if syy else 0.0, "slope": sxy / sxx * n,
            "mdd": mdd, "mru": mru, "fromHi": c[-1] / max(c) - 1, "fromLo": c[-1] / min(c) - 1,
            "upDays": sum(1 for i in range(1, n) if c[i] > c[i - 1]) / (n - 1), "from": P[0][0]}


# 기간별 우상향 조건: (개월, 최소 상승률, 허용 최대 낙폭, 최고가 대비 허용 하락) — 길수록 기준을 넓힘
UP_RULE = {"d1": (0, 0.02, 0.05, 0.03), "d3": (0, 0.03, 0.07, 0.04), "w1": (0, 0.04, 0.10, 0.05), "d10": (0, 0.05, 0.12, 0.06), "m1": (1, 0.07, 0.15, 0.08), "m3": (3, 0.10, 0.30, 0.15), "m6": (6, 0.10, 0.30, 0.15), "y1": (12, 0.10, 0.30, 0.15),
           "y3": (36, 0.20, 0.40, 0.20), "y5": (60, 0.30, 0.45, 0.20), "y10": (120, 0.50, 0.60, 0.30)}
UP_R2 = {"y10": 0.55}  # 꾸준함(R²) 최소값, 없으면 0.6 — 10년은 코로나 급락 등이 끼어 조금 낮춤


def _up_score(m, ops, k="m6"):
    """우상향 우수 점수 100 = 꾸준함 40 + 하락 방어 20 + 상승 20 + 실적 20"""
    _, r0, dd, _ = UP_RULE[k]
    cl = lambda v, a, b: max(0.0, min(1.0, (v - a) / (b - a)))  # noqa: E731
    plus = sum(1 for v in ops if v > 0)
    fin = plus * 5 + (5 if len(ops) >= 2 and ops[-1] > ops[0] > 0 else 0)
    parts = [round(cl(m["r2"], UP_R2.get(k, 0.6), 0.95) * 40), round(cl(-m["mdd"], dd, dd / 6) * 20), round(cl(m["ret"], r0, r0 * 8) * 20), fin]
    return {"score": sum(parts), "parts": parts}


def _dn_ok(v, k):
    """우하향 조건: 기간 동안 꾸준히(R²) 내렸고, 큰 반등이 없었고, 지금도 기간 최저가 근처"""
    _, r0, dd, near = UP_RULE[k]
    return v["slope"] < 0 and v["r2"] >= UP_R2.get(k, 0.6) and v["ret"] <= -r0 and v["mru"] <= dd and v["fromLo"] <= near


def _dn_score(m, ops, k="m6"):
    """우하향 저질 점수 100 = 꾸준한 하락 40 + 반등 없음 20 + 하락폭 20 + 실적 부진 20 (높을수록 나쁨)"""
    _, r0, dd, _ = UP_RULE[k]
    cl = lambda v, a, b: max(0.0, min(1.0, (v - a) / (b - a)))  # noqa: E731
    fin = (sum(1 for v in ops if v <= 0) * 5 + (5 if len(ops) >= 2 and ops[-1] < ops[0] else 0)) if ops else 10
    parts = [round(cl(m["r2"], UP_R2.get(k, 0.6), 0.95) * 40), round(cl(m["mru"], dd, dd / 6) * 20),
             round(cl(-m["ret"], r0, min(r0 * 5, 0.9)) * 20), min(20, fin)]
    return {"score": sum(parts), "parts": parts}


def _im5d(sym):
    """최근 1개월 15분봉 종가 [(YYYYMMDDHHMM, 종가)] — 1일·3일·1주·10일 우상향 계산용"""
    def load():
        r = _fetch_chart(sym, "1mo", "15m")
        return [[dt.datetime.fromtimestamp(b[0], KST).strftime("%Y%m%d%H%M"), round(b[4], 2)] for b in r.get("bars") or [] if b[4]] or None
    try:
        return cached(("im1mo", sym), 300, load)
    except Exception:  # noqa: BLE001
        return None


def _wk10(sym):
    """10년 주봉 종가 [(YYYYMMDD, 종가)] — 3·5·10년 우상향 계산용"""
    def load():
        r = _fetch_chart(sym, "10y", "1wk")
        return [[dt.datetime.fromtimestamp(b[0], KST).strftime("%Y%m%d"), round(b[4], 2)] for b in r.get("bars") or [] if b[4]] or None
    try:
        return cached(("wk10", sym), 6 * 3600, load)
    except Exception:  # noqa: BLE001
        return None


def kr_uptrend(syms=None, down=False):
    """우상향우수종목: 시가총액 상위 400종목(+관심종목) 중 고른 기간 동안 꾸준히 오르고 최근 실적이 흑자인 종목을 점수 순으로.
    down=True(우하향저질종목): 꾸준히 내리고 실적도 나쁜(적자·이익 감소) 종목을 나쁜 순으로"""
    def load():
        d = cached(("kr_market_rows",), 60, _kr_market_rows)
        if not d:
            return {"error": "종목을 불러오지 못했습니다"}
        mk = {r["symbol"]: r for r in d["rows"]}
        base = [r for r in d["rows"] if r["price"] > 0 and r["mcap"] >= 1000
                and not (not r["code"].endswith("0") and (r["name"] or "").rstrip("B").endswith("우"))]
        pool = [r["symbol"] for r in sorted(base, key=lambda r: r["mcap"], reverse=True)[:400]]
        pool += [s for s in (syms or []) if s not in pool]
        with ThreadPoolExecutor(max_workers=12) as ex:
            bars = list(ex.map(lambda s: cached(("low3m", s), 600, lambda: _low3m_safe(s)), pool))
            wks = list(ex.map(_wk10, pool))
            ims = list(ex.map(_im5d, pool))
        cand = []
        for s, b, W, I in zip(pool, bars, wks, ims):
            if not b or not b.get("pts") or s not in mk:
                continue
            P, today = b["pts"], b["pts"][-1][0]
            per = {}
            for k, (mo, *_r) in UP_RULE.items():
                if k in ("d1", "d3", "w1", "d10"):  # 15분봉: 마지막 거래일 하루 · 최근 3거래일 · 최근 5거래일 · 최근 10일(달력)
                    if not I:
                        per[k] = None
                        continue
                    days = sorted({p[0][:8] for p in I})
                    if len(days) < 5:  # 새로 상장해 15분봉이 5거래일도 안 되면 뺌
                        per[k] = None
                        continue
                    cut = (days[-1] if k == "d1" else days[-3] if k == "d3" else days[-5] if k == "w1" else
                           (dt.datetime.strptime(I[-1][0][:8], "%Y%m%d") - dt.timedelta(days=10)).strftime("%Y%m%d"))
                    per[k] = _up_metric([p for p in I if p[0][:8] >= cut])
                    continue
                src = P if mo <= 12 else (W or [])
                cut = _months_ago(today, mo)
                # 그 기간 전체 자료가 있어야 함 (새로 상장한 종목은 긴 기간에서 뺌)
                per[k] = _up_metric([p for p in src if p[0] >= cut]) if src and (mo <= 12 or src[0][0] <= _months_ago(today, mo - 1)) else None
            ok = {k: v for k, v in per.items() if v and (_dn_ok(v, k) if down else (
                  v["slope"] > 0 and v["r2"] >= UP_R2.get(k, 0.6) and v["ret"] >= UP_RULE[k][1]
                  and v["mdd"] >= -UP_RULE[k][2] and v["fromHi"] >= -UP_RULE[k][3]))}
            if ok:
                r = mk[s]
                cand.append({"symbol": s, "code": r["code"], "name": r["name"], "market": r["market"], "price": r["price"],
                             "chgPct": r["chgPct"], "mcap": r["mcap"], "per": per, "ok": list(ok),
                             "pts": [[p[0], p[1]] for p in P], **({"wk": W} if any(UP_RULE[k][0] > 12 for k in ok) else {}),
                             **({"im": [p for p in I if p[0] >= min(ok[x]["from"] for x in ("d1", "d3", "w1", "d10") if x in ok)]}  # 그래프용 15분봉 (필요한 기간만)
                                if any(x in ok for x in ("d1", "d3", "w1", "d10")) else {})})
        with ThreadPoolExecutor(max_workers=12) as ex:
            outs = list(ex.map(lambda g: _long_outlook(g["symbol"]), cand))
        rows, drop = [], []
        for g, o in zip(cand, outs):
            ops = o.get("ops") or []
            if down:
                if ops and ops[-1] > 0 and not (len(ops) >= 2 and ops[-1] < ops[0]):
                    drop.append({"symbol": g["symbol"], "name": g["name"], "why": "실적은 흑자·이익 유지"})
                    continue
                g.update(ops=ops, target=o.get("target"), sc={k: _dn_score(g["per"][k], ops, k) for k in g["ok"]})
            else:
                if not ops or ops[-1] <= 0 or sum(1 for v in ops if v > 0) < 2:
                    drop.append({"symbol": g["symbol"], "name": g["name"], "why": "최근 영업적자" if ops else "실적 자료 없음"})
                    continue
                g.update(ops=ops, target=o.get("target"), sc={k: _up_score(g["per"][k], ops, k) for k in g["ok"]})
            rows.append(g)
        return {"rows": rows, "drop": drop, "pool": len(pool), "fetchedAt": int(time.time())}
    return cached(("kr_up", down, tuple(sorted(syms or []))), 600, load) or {"error": "자료를 불러오지 못했습니다"}


# ───────── 우상향관리종목: 안랩·엔키화이트햇처럼 오르는 종목을 전 종목 일봉에서 찾음 ─────────
_UW_CHART = "https://api.stock.naver.com/chart/domestic/item/"
_uw_busy = threading.Event()


def _uw_daily(code, days=210):
    """네이버 KRX 일봉 [(YYYYMMDD, 종가, 거래량, 고가, 저가, 시가)] 최근 days일(달력)"""
    n = dt.datetime.now(KST)
    a = (n - dt.timedelta(days=days)).strftime("%Y%m%d")
    for k in range(3):
        try:
            r = get_json(f"{_UW_CHART}{code}/day?startDateTime={a}0000&endDateTime={n.strftime('%Y%m%d')}2359", "https://m.stock.naver.com/") or []
            return [[x["localDate"], x["closePrice"], x.get("accumulatedTradingVolume") or 0, x.get("highPrice"), x.get("lowPrice"), x.get("openPrice")] for x in r if x.get("closePrice")]
        except Exception:  # noqa: BLE001
            time.sleep(0.3 * (k + 1))
    return None


def _uw_r2(c):
    """로그 종가가 오르는 직선에 가까운 정도 0~1 (내리는 중이면 음수)"""
    y = [math.log(v) for v in c]
    n = len(y)
    mx, my = (n - 1) / 2, sum(y) / n
    sxy = sum((i - mx) * (v - my) for i, v in enumerate(y))
    sxx = sum((i - mx) ** 2 for i in range(n))
    syy = sum((v - my) ** 2 for v in y)
    return (sxy * sxy / (sxx * syy) if syy else 0.0) * (1 if sxy > 0 else -1)


def _uw_metric(b):
    """일봉 → 우상향 지표. type: "steady"(안랩형, 몇 달째 상승) / "fast"(엔키형, 최근 급상승) / None"""
    c = [x[1] for x in b]
    n = len(c)
    if n < 8:
        return None

    def ret(k):
        return (c[-1] / c[-1 - k] - 1) * 100 if n > k else None

    def mdd(v):
        pk, m = v[0], 0.0
        for x in v:
            pk = max(pk, x)
            m = min(m, x / pk - 1)
        return m * 100

    def ma(k, back=0):
        e = n - back
        return sum(c[e - k:e]) / k
    m = {"r10": ret(10) if n > 10 else (c[-1] / c[0] - 1) * 100, "r20": ret(20), "r60": ret(60), "R10": _uw_r2(c[-10:]), "R20": _uw_r2(c[-20:]),
         "R60": _uw_r2(c[-60:]) if n >= 60 else None, "mdd10": mdd(c[-10:]), "mdd20": mdd(c[-20:]), "mdd60": mdd(c[-60:]),
         "fromHi": (c[-1] / max(c[-60:]) - 1) * 100, "tv": sum(x[1] * x[2] for x in b[-10:]) / min(10, n) / 1e8, "days": n, "prev": c[-2], "type": None}
    if n >= 80:
        m["above"] = sum(1 for i in range(n - 40, n) if c[i] >= sum(c[i - 19:i + 1]) / 20)
        if (c[-1] > ma(5) * .97 and ma(5) > ma(20) > ma(60) > ma(60, 20) and m["r60"] >= 30 and m["r20"] >= 5 and m["R60"] >= .6
                and m["R20"] >= .33 and m["fromHi"] >= -10 and m["mdd60"] >= -35 and m["above"] >= 28 and m["tv"] >= 20):
            m["type"] = "steady"
    if not m["type"] and m["r10"] >= 25 and m["R10"] >= .65 and m["fromHi"] >= -7 and m["mdd10"] >= -20 and m["tv"] >= 50:
        m["type"] = "fast"
    return {k: round(v, 2) if isinstance(v, float) else v for k, v in m.items()}


# ───────── 바닥다지기종목: 거래 많고 실적 좋은 상승 종목 중 마지막 거래일까지 1~7일 조정받은 종목 ─────────
BS_TV = 50        # 하루 평균 거래대금(억) 하한


def _bs_metric(b):
    """끝난 거래일 일봉 → 조정 지표. n = 최근 20거래일 최고 종가 뒤 지난 거래일 수. 조건에 안 맞으면 None"""
    c, v = [x[1] for x in b], [x[2] for x in b]
    i = len(c) - 1
    if i < 80:
        return None
    w = c[i - 19:]
    hi = max(w)
    n = 19 - max(k for k, x in enumerate(w) if x == hi)
    drop, d = (c[i] / hi - 1) * 100, (c[i] / c[i - 1] - 1) * 100
    m20, m60 = sum(w) / 20, sum(c[i - 59:]) / 60
    dn = 0
    while c[i - dn] < c[i - dn - 1]:
        dn += 1
    # 오르던 흐름이 살아 있고(60일선 상승, 20일선 > 60일선), 아직 튀어 오르지 않았고, 4일 넘게 내리 빠지는 중이 아님
    if not (1 <= n <= 7 and -25 <= drop <= -3 and d <= 2 and dn <= 3 and m20 > m60 > sum(c[i - 79:i - 19]) / 60 and c[i] >= m60 * .97):
        return None
    tv = sum(c[k] * v[k] for k in range(i - 19, i + 1)) / 20 / 1e8
    if tv < BS_TV:
        return None
    vr = v[i] / (sum(v[i - n - 5:i - n + 1]) / 6 or 1)   # 마지막 거래일 거래량 ÷ 고점까지 6일 평균
    # 더 조정받을 확률(%): 2025-08~2026-12 같은 조정 약 1만 번에서 그 뒤 5거래일 안에 종가가 2% 넘게 더 내린 비율. 평소 출렁임이 클수록 높음
    g = [(c[k] / c[k - 1] - 1) * 100 for k in range(i - 19, i + 1)]
    vol = math.sqrt(sum((x - sum(g) / 20) ** 2 for x in g) / 20)
    return {"more": 61 if vol < 4 else 64 if vol < 7 else 68, "vol": round(vol, 1), "h1": b[i][3], "l1": b[i][4], "n": n, "drop": round(drop, 1), "hi": hi, "hiDay": b[i - n][0], "d": round(d, 2), "dn": dn, "close": c[i], "prev": c[i - 1],
            "tv": round(tv), "vr": round(vr, 2), "m20": round((c[i] / m20 - 1) * 100, 1), "r60": round((c[i] / c[i - 60] - 1) * 100, 1)}


def _bs_fin(code):
    """실적 우수: 최근 4분기 합계·최근 분기 모두 흑자 + 영업이익이 전년 같은 분기보다 10% 이상 증가(또는 흑자 전환). (자료, 통과 여부)"""
    f = _pb_fin(code)
    a, b = f.get("opNow"), f.get("opPrev")
    ok = (f.get("op4") or 0) > 0 and (f.get("opQ") or 0) > 0 and a is not None and b is not None and a > 0 and (b <= 0 or a >= b * 1.1)
    return f, ok


def _bs_sig(m, f):
    a, b, s, sp = f.get("opNow"), f.get("opPrev"), f.get("salesNow"), f.get("salesPrev")
    return [n for n, ok in (("팔려는 거래량 마름", m["vr"] < .4), ("영업이익 급증", b <= 0 or a >= b * 1.5), ("매출 10% 이상 증가", bool(s and sp and sp > 0 and s >= sp * 1.1))) if ok]


def _bs_build(pool, got, last, ind):
    n = dt.datetime.now(KST)
    today = n.strftime("%Y%m%d") if n.hour * 60 + n.minute < 940 else ""   # 장이 끝나기 전엔 오늘 일봉을 빼고 어제까지로 판단
    C, day = [], None
    for r, b in zip(pool, got):
        if not b or b[-1][0] != last:
            continue
        b = b[:-1] if last == today else b
        day = day or (b[-1][0] if b else None)
        m = _bs_metric(b)
        if m:
            C.append((r, m))
    with ThreadPoolExecutor(max_workers=8) as ex:
        fin = list(ex.map(lambda x: _bs_fin(x[0]["code"]), C))
    rows = [{"symbol": r["symbol"], "code": r["code"], "name": r["name"], "market": r["market"], "mcap": r["mcap"], "ind": ind.get(r["code"]), "b": {**m, "sig": _bs_sig(m, f)},
             "fin": {k: f.get(k) for k in ("op4", "opNow", "opPrev", "salesNow", "salesPrev", "roe")}} for (r, m), (f, ok) in zip(C, fin) if ok]
    nofin = sum(1 for f, _ in fin if f.get("op4") is None)
    if C and nofin > len(C) * .5 and (_keep.get("pullup2") or {}).get("rows"):   # 실적 서버가 막혔을 땐 앞서 만든 목록 유지
        return
    keep("pullup2", {"rows": rows, "pool": len(pool), "cand": len(C), "nofin": nofin, "day": day, "fetchedAt": int(time.time())})


def _uw_scan():
    d = cached(("kr_market_rows",), 60, _kr_market_rows)
    if not d or not d.get("rows"):
        return
    pool = [r for r in d["rows"] if r["price"] > KR_MIN_PRICE and (r.get("mcap") or 0) >= 1000
            and not (not r["code"].endswith("0") and (r["name"] or "").rstrip("B").endswith("우"))]
    with ThreadPoolExecutor(max_workers=10) as ex:
        got = list(ex.map(lambda r: _uw_daily(r["code"]), pool))
    ok = sum(1 for b in got if b)
    if ok < len(pool) * .8 or not pool:   # 자료를 못 받은 종목이 많으면 앞서 만든 목록을 그대로 둠
        return
    ind = kr_ind_map()
    last = max(b[-1][0] for b in got if b)
    rows, dips = [], []
    for r, b in zip(pool, got):
        if not b or b[-1][0] != last:   # 거래정지 등으로 오늘 일봉이 없는 종목은 뺌
            continue
        m = _uw_metric(b)
        g = {"symbol": r["symbol"], "code": r["code"], "name": r["name"], "market": r["market"], "mcap": r["mcap"], "ind": ind.get(r["code"]), "m": m}
        if m and m["type"]:
            rows.append(g)
        elif m and (b[-1][1] <= max(x[1] for x in b[-20:]) * .97 or (b[-2][5] and b[-2][1] <= b[-2][5] * .95)):
            # 최근 7거래일 안까지 우상향 조건이었는데 내려와서 빠진 종목. 일시적 조정이거나 시작가보다 5% 이상 내린 종목만 화면에서 dip_states 로 가려 보여 줌
            for k in range(1, 8):
                w = _uw_metric(b[:-k])
                if w and w["type"]:
                    dips.append({**g, "was": w["type"], "wasDay": b[-1 - k][0]})
                    break
    _bs_build(pool, got, last, ind)
    keep("upwatch", {"rows": rows, "dips": dips, "pool": len(pool), "ok": ok, "day": last, "fetchedAt": int(time.time())})


def _uw_kick(force=False):
    """우상향관리종목·바닥다지기종목 목록을 함께 새로 만듦. 전 종목 일봉을 훑는 데 시간이 걸려 뒤에서 돌리고, 그동안은 앞서 만든 목록을 줌.
    장중엔 30분마다, 장이 끝난 뒤엔 그날 종가로 한 번만"""
    K = _keep.get("upwatch") or {}
    n = dt.datetime.now(KST)
    age = time.time() - (K.get("fetchedAt") or 0)
    m = n.hour * 60 + n.minute
    day = _latest_day()
    if n.weekday() < 5 and 540 <= m < 950:
        stale = age > 1800
    else:                                  # 마감(15:50) 뒤에 만든 목록이면 다음 장까지 그대로
        at = dt.datetime.fromtimestamp(K.get("fetchedAt") or 0, KST)
        stale = K.get("day") != day or (at.strftime("%Y%m%d") == day and at.hour * 60 + at.minute < 950)
        stale = stale and age > 600
    stale = stale or not _keep.get("pullup2") or "dips" not in K
    if (stale or (force and age > 60)) and not _uw_busy.is_set():
        _uw_busy.set()

        def run():
            try:
                _uw_scan()
            except Exception as e:  # noqa: BLE001
                print("upwatch", e)
            finally:
                _uw_busy.clear()
        threading.Thread(target=run, daemon=True).start()


def _uw_px(r, m, day):
    """현재가·등락률. 네이버 목록 시세의 등락률은 기준가가 전날 정규장 종가와 다를 때가 있어, 일봉의 전날 종가로 직접 계산"""
    if not r:
        return {}
    m, td = m or {}, r.get("tday") or ""
    pv = m.get("prev") if td == day else m.get("close") if day and td > day else None   # 목록을 만든 다음 거래일이면 그 목록의 종가가 기준
    return {"price": r["price"], "chgPct": round((r["price"] / pv - 1) * 100, 2) if pv else r["chgPct"], "next": bool(day and td > day)}


def _from_open(r, c):
    """그날 정규장 시작가 대비 현재가 등락률(r = 시세 한 줄). 오늘 정규장이 아직 안 열렸으면(시가 없음) 비워 둠"""
    get = lambda ttl: cached(("uwd", c), ttl, lambda: _uw_daily(c))  # noqa: E731
    b = get(300)
    if r and b and (r.get("tday") or "") > b[-1][0]:
        b = get(45)
    if not r or not r["price"] or not b or not b[-1][5] or (r.get("tday") or b[-1][0]) != b[-1][0]:
        return {}
    return {"op": round((r["price"] / b[-1][5] - 1) * 100, 2), "open": b[-1][5], "opDay": b[-1][0]}


def kr_bottom(force=False):
    _uw_kick(force)
    K = _keep.get("pullup2") or {}
    mk = {r["code"]: r for r in (cached(("kr_market_rows",), 60, _kr_market_rows) or {}).get("rows") or []}
    ex = _kr_excl()
    rows = [{**g, **_uw_px(mk.get(g["code"]), g["b"], K.get("day"))}
            for g in K.get("rows") or [] if g["code"] not in ex]
    with ThreadPoolExecutor(max_workers=6) as tp:   # 시작가보다 5% 이상 내린 종목 표시용
        for g, p in zip(rows, tp.map(lambda g: _from_open(mk.get(g["code"]), g["code"]), rows)):
            g.update(p)
    return {**K, "rows": rows, "busy": _uw_busy.is_set()}


def kr_upwatch(mine=(), force=False):
    """우상향관리종목 목록. mine = 사용자가 직접 넣은 종목(조건과 상관없이 지표만 계산)"""
    _uw_kick(force)
    K = _keep.get("upwatch") or {}
    mk = {r["code"]: r for r in (cached(("kr_market_rows",), 60, _kr_market_rows) or {}).get("rows") or []}
    ind = kr_ind_map()

    def live(g):
        return {**g, **_uw_px(mk.get(g["code"]), g.get("m"), K.get("day"))}

    def own(c):
        r = mk.get(c)
        if not r:
            return None
        b = cached(("uwd", c), 600, lambda: _uw_daily(c))
        return live({"symbol": r["symbol"], "code": c, "name": r["name"], "market": r["market"], "mcap": r["mcap"], "ind": ind.get(c), "m": _uw_metric(b) if b else None})
    with ThreadPoolExecutor(max_workers=6) as ex:
        me = [x for x in ex.map(own, mine) if x]
    ex = _kr_excl()
    return {**K, "rows": [live(g) for g in K.get("rows") or [] if g["code"] not in ex],
            "dips": [live(g) for g in K.get("dips") or [] if g["code"] not in ex], "mine": me, "busy": _uw_busy.is_set()}


# ───────── 우상향관리종목 급락·반등 알림: 5초마다 시세를 보고, 3분 안에 3% 이상 떨어지면 drop, 하락이 멈추고 되오르면 rise ─────────
UA_WIN, UA_DROP = 180, 3.0            # 최근 3분 고점보다 3% 이상 하락 = 순간 급락
UA_QUIET, UA_UP, UA_BACK = 180, .7, .3  # 반등: 3분 동안 새 저점 없음 + 저점보다 0.7% 이상 + 떨어진 폭의 30% 이상 회복
UA_KEEP, UA_AFTER = 3600, 1800        # 급락 뒤 60분 안에 반등이 없으면 그만 봄 · 반등 뒤 30분 안에 저점이 깨지면 fail
_ua = {"d": {}, "codes": {}, "events": [], "at": 0, "ses": None, "day": None}
_ua_lock = threading.Lock()


def _ua_step(q, t, p, ses):
    """한 종목의 새 시세 하나를 넣고 알릴 일이 생기면 돌려줌. q = 그 종목의 기록 {"ses","h":[(시각,가격)],"s":급락 뒤 상태}"""
    if q.get("ses") != ses or (q.get("h") and t - q["h"][-1][0] > 90):   # 장이 바뀌거나 시세가 끊겼으면 처음부터
        q.clear()
        q.update(ses=ses, h=[], s=None, low=0)
    h, s = q["h"], q["s"]
    h.append((t, p))
    while t - h[0][0] > UA_WIN:
        h.pop(0)
    if s and t - s["t"] > (UA_AFTER if s["up"] else UA_KEEP):
        s = q["s"] = None
    if not s or s["up"]:
        if s and p < s["lo"]:          # 반등 신호 뒤에 저점이 깨짐
            q["s"] = None
            q["h"] = [(t, p)]
            return {"k": "fail", "from": s["sig"], "lo": s["lo"], "pct": round((p / s["sig"] - 1) * 100, 2), "secs": round(t - s["t"])}
        ht, hi = max(h, key=lambda x: (x[1], x[0]))
        q["low"] = q["low"] + 1 if p <= hi * (1 - UA_DROP / 100) else 0
        if q["low"] < 2:               # 한 번 튄 가격으로 울리지 않게 연속 두 번(약 5초) 확인
            return None
        lt, lo = min((x for x in h if x[0] >= ht), key=lambda x: x[1])
        q["s"], q["low"] = {"t": t, "hi": hi, "lo": lo, "lt": lt, "last": p, "up": False}, 0
        return {"k": "drop", "from": hi, "pct": round((p / hi - 1) * 100, 2), "secs": round(t - ht)}
    if p < s["lo"]:
        s["lo"], s["lt"] = p, t
        if p <= s["last"] * (1 - UA_DROP / 100):   # 경고한 값에서 또 3% 이상 하락
            s["last"] = p
            return {"k": "drop", "more": True, "from": s["hi"], "pct": round((p / s["hi"] - 1) * 100, 2), "secs": round(t - s["t"])}
        return None
    if t - s["lt"] >= UA_QUIET and p >= s["lo"] * (1 + UA_UP / 100) and p >= s["lo"] + (s["hi"] - s["lo"]) * UA_BACK and p >= h[-2][1]:
        r = {"k": "rise", "from": s["lo"], "hi": s["hi"], "lo": s["lo"], "pct": round((p / s["lo"] - 1) * 100, 2), "drop": round((s["lo"] / s["hi"] - 1) * 100, 2), "secs": round(t - s["lt"])}
        s.update(up=True, t=t, sig=p)
        return r
    return None


def _ua_tick():
    n = dt.datetime.now(KST)
    m, t = n.hour * 60 + n.minute, time.time()
    if n.weekday() >= 5 or not (480 <= m <= 1200):
        return
    K = _keep.get("upwatch") or {}
    with _ua_lock:
        _ua["codes"] = {c: a for c, a in _ua["codes"].items() if t - a < 3600}
        codes = list(dict.fromkeys([g["code"] for g in (K.get("rows") or []) + (K.get("dips") or [])] + list(_ua["codes"])))[:400]
    if not codes:
        return

    def get(chunk):
        try:
            return get_json("https://polling.finance.naver.com/api/realtime/domestic/stock/" + ",".join(chunk)).get("datas", [])
        except Exception:  # noqa: BLE001
            return []
    datas = [x for i in range(0, len(codes), 200) for x in get(codes[i:i + 200])]
    t, today = time.time(), n.strftime("%Y%m%d")
    with _ua_lock:
        if _ua["day"] != today:
            _ua.update(day=today, d={}, events=[])
        ses = None
        for x in datas:
            c, px = x.get("itemCode"), _jump_px(x, m)
            if not c or not px or not px[0]:
                continue
            ses = px[2]
            e = _ua_step(_ua["d"].setdefault(c, {}), t, px[0], ses)
            if e:
                _ua["events"].append({"id": f"{int(t)}-{c}-{e['k']}", "code": c, "name": x.get("stockName"), "t": int(t), "price": px[0], "chgPct": round(px[1], 2), "ses": ses, **e})
        _ua["events"] = _ua["events"][-300:]
        if datas:
            _ua["at"], _ua["ses"] = int(t), ses


def kr_uw_alert(codes=()):
    """codes = 화면 목록에 있는 종목(직접 넣은 종목도 감시하도록 등록)"""
    t = time.time()
    with _ua_lock:
        for c in codes:
            _ua["codes"][c] = t
        ev = list(_ua["events"])
        px = {c: q["h"][-1][1] for c in {e["code"] for e in ev} if (q := _ua["d"].get(c)) and q.get("h")}
        return {"events": ev, "px": px, "at": _ua["at"], "ses": _ua["ses"], "day": _ua["day"], "now": int(t), "drop": UA_DROP, "win": UA_WIN}


# 기간별 그래프: 1일·3일·1주(10분봉)·7일·10일(일봉)·1개월~1년(일봉)·3년(주봉)
PC_DAY = {"d7": 7, "d10": 10}   # 일봉으로 그리는 기간(거래일 수)
PC_MIN = {"d3": 3, "w1": 5}   # 10분봉으로 그리는 기간(거래일 수)
PC_PER = {"d1": None, "d3": 0, "w1": 0, "d7": 0, "d10": 0, "m1": 1, "m3": 3, "m6": 6, "y1": 12, "y3": 36}


def _pchart_one(code, per):
    if per == "d1":
        r = cached(("spark", code), 25 if _nxt_session_now() or _krx_open_now() else 600, lambda: _spark_one(code))
        if not r:
            return None
        return {"base": r.get("base") or r["open"], "pts": [[dt.datetime.fromtimestamp(a, KST).strftime("%Y%m%d%H%M"), v] for a, v in r["pts"]], "full": True}
    n = dt.datetime.now(KST)
    today, mo = n.strftime("%Y%m%d"), PC_PER[per]
    if per in PC_DAY:   # 네이버 분봉은 최근 6거래일치뿐이라 일봉으로. 시작 = 7·10거래일 전 종가(목록의 10일 등락률과 같은 기준)
        k = PC_DAY[per]
        b = cached(("uwd", code), 60 if _krx_open_now() else 300, lambda: _uw_daily(code)) or []
        P = [[x[0], x[1]] for x in b[-k - 1:]]
        return {"base": P[0][1], "pts": P, "full": len(b) > k} if len(P) > 1 else None
    if per in PC_MIN:
        k = PC_MIN[per]
        a = (n - dt.timedelta(days=14)).strftime("%Y%m%d")   # 연휴가 끼어도 거래일 수가 채워지게 넉넉히
        r = get_json(f"{_UW_CHART}{code}/minute10?startDateTime={a}0900&endDateTime={today}1530", "https://m.stock.naver.com/") or []
        P = [[x["localDateTime"][:12], x["currentPrice"]] for x in r if x.get("currentPrice") and x["localDateTime"][8:12] <= "1530"]
        days = sorted({p[0][:8] for p in P})
        P = [p for p in P if p[0][:8] in days[-k:]]
        return {"base": P[0][1], "pts": P, "full": len(days) >= k} if len(P) > 1 else None
    cut = _months_ago(today, mo)
    a = (dt.datetime.strptime(cut, "%Y%m%d") - dt.timedelta(days=20)).strftime("%Y%m%d")
    r = get_json(f"{_UW_CHART}{code}/{'week' if mo > 12 else 'day'}?startDateTime={a}0000&endDateTime={today}2359", "https://m.stock.naver.com/") or []
    A = [[x["localDate"], x["closePrice"]] for x in r if x.get("closePrice")]
    P = [p for p in A if p[0] >= cut]
    if mo > 12 and len(P) < 53:   # 상장한 지 1년이 안 된 종목은 주봉이 몇 개뿐이라 일봉으로
        r = _pchart_one(code, "y1")
        return r and {**r, "full": False}
    return {"base": P[0][1], "pts": P, "full": bool(A) and A[0][0] < cut} if len(P) > 1 else None


def kr_pchart(codes, per):
    live = per == "d1" or _krx_open_now()

    def one(c):
        try:
            return cached(("pchart", c, per), (60 if live else 600), lambda: _pchart_one(c, per))
        except Exception:  # noqa: BLE001
            return None
    with ThreadPoolExecutor(max_workers=8) as ex:
        got = list(ex.map(one, codes))
    return {"per": per, "rows": dict(zip(codes, got))}


UW_KEEP = .6   # 기간 최고점까지 오른 폭의 60% 이상을 지금도 지키고 있어야 '우상향 기간'


def _prev_day_line(code, day):
    """day 바로 전 거래일 하루 그래프(08:00~20:00 1분봉). 기준 = 그 전 거래일 정규장 마지막 가격"""
    def load():
        a = (dt.datetime.strptime(day, "%Y%m%d") - dt.timedelta(days=12)).strftime("%Y%m%d")   # 연휴가 끼어도 이틀은 들어오게
        ds = [x[0] for x in cached(("uwd", code), 300, lambda: _uw_daily(code)) or [] if a <= x[0] < day][-2:]
        if not ds:
            return None
        r = get_json(f"{_UW_CHART}{code}/minute?startDateTime={ds[0]}0800&endDateTime={ds[-1]}2000", "https://m.stock.naver.com/") or []
        P = [[x["localDateTime"][:12], x["currentPrice"]] for x in r if x.get("currentPrice")]
        T = [p for p in P if p[0][:8] == ds[-1]]
        B = [p for p in P if p[0][:8] == ds[0] and p[0][8:] <= "1530"] if len(ds) > 1 else []
        if len(T) < 2:
            return None
        return {"base": B[-1][1] if B else T[0][1], "pts": T, "full": True, "first": not B}   # first = 상장 첫날이라 전날 종가가 없음
    try:
        return cached(("prevline", code, day), 1800, load)
    except Exception:  # noqa: BLE001
        return None


def kr_up_periods(code):
    """우상향관리종목 › 종목 찾기: 1일~3년 그래프와 기간마다 우상향에 해당하는지(최소 상승률 UP_RULE + 오른 폭 60% 이상 유지)"""
    with ThreadPoolExecutor(max_workers=10) as ex:
        got = dict(zip(PC_PER, ex.map(lambda k: kr_pchart([code], k)["rows"].get(code), PC_PER)))
    per = {}
    for k, r in got.items():
        if not r or not r["base"] or len(r["pts"]) < 2:
            continue
        b, now, hi = r["base"], r["pts"][-1][1], max(p[1] for p in r["pts"])
        ret = now / b - 1
        per[k] = {**r, "ret": round(ret * 100, 2), "ok": bool(r["full"] and ret >= (.045 if k == "d7" else UP_RULE[k][1]) and now - b >= (hi - b) * UW_KEEP)}
    m = next((x for x in (cached(("kr_market_rows",), 60, _kr_market_rows) or {}).get("rows") or [] if x["code"] == code), None) or {}
    return {"code": code, "per": per, "price": m.get("price"), "chgPct": m.get("chgPct"), "market": m.get("market"),
            "today": dt.datetime.now(KST).strftime("%Y%m%d"), "yd": _prev_day_line(code, per["d1"]["pts"][-1][0][:8]) if "d1" in per else None}


def kr_day10(code):
    """우상향관리종목 › 10일주가: 최근 10거래일 + 비교 기준이 되는 그 전 거래일 일봉 (오래된 날부터)"""
    on = _krx_open_now()
    b = cached(("uwd", code), 60 if on else 300, lambda: _uw_daily(code)) or []
    return {"code": code, "full": len(b) >= 11, "open": on, "today": dt.datetime.now(KST).strftime("%Y%m%d"),
            "days": [{"d": x[0], "close": x[1], "high": x[3], "low": x[4]} for x in b[-11:]]}


SWING_PER = {"m1": 1, "m3": 3, "m6": 6, "y1": 12}
SWING_DAYS = {"d1": 1, "d2": 2, "d3": 3}   # 최근 N거래일


def _naver_daily_1y(code):
    """네이버 KRX 정규장 일봉 종가 약 1년치 [(YYYYMMDD, 종가)] — 조정폭높은순위용 (야후보다 종가가 정확)"""
    def load():
        raw = urllib.request.urlopen(urllib.request.Request(
            f"https://fchart.stock.naver.com/sise.nhn?symbol={code}&timeframe=day&count=262&requestType=0",
            headers={"User-Agent": UA}), timeout=10).read().decode("euc-kr", "replace")
        return [[a, float(c)] for a, c in re.findall(r'data="(\d{8})\|[^|]*\|[^|]*\|[^|]*\|([\d.]+)\|', raw) if float(c) > 0] or None
    try:
        return cached(("nday1y", code), 1800, load)
    except Exception:  # noqa: BLE001
        return None


def kr_swing():
    """조정폭높은순위: 섹터별상위5분석의 섹터별 상위 5종목 중 거래대금 30억 이상·최근 실적이 좋은 종목을
    기간(1·3·6개월·1년) 안에 하루 등락률이 +8% 이상 또는 -8% 이하였던 횟수가 많은 순으로"""
    def load():
        s5 = kr_sec5()
        if s5.get("error"):
            return s5
        pick = {}
        for sec in s5["sectors"]:
            for i, c in enumerate(sec["stocks"]):
                g = pick.setdefault(c["symbol"], {**c, "secs": []})
                g["secs"].append({"name": sec["name"], "rank": sec["rank"], "pos": i + 1})
        rows, drop = [], []
        good = []
        for g in pick.values():
            f = g.get("fin") or {}
            op4, opq, a, b = f.get("op4"), f.get("opQ"), f.get("opNow"), f.get("opPrev")
            why = ("영업이익 자료 없음" if op4 is None and opq is None else
                   "최근 4분기 영업적자" if (op4 or 0) <= 0 else
                   "최근 분기 영업적자" if (opq or 0) <= 0 else
                   "영업이익 감소 (전년 같은 분기 대비)" if a is not None and b is not None and b > 0 and a < b else
                   "거래대금 30억 미만" if (g.get("tv") or 0) < 3000 else None)
            if why:
                drop.append({"symbol": g["symbol"], "name": g["name"], "why": why})
            else:
                good.append(g)
        with ThreadPoolExecutor(max_workers=12) as ex:
            bars = list(ex.map(lambda g: _naver_daily_1y(g["code"]), good))
        for g, P in zip(good, bars):
            if not P or len(P) < 2:
                drop.append({"symbol": g["symbol"], "name": g["name"], "why": "일봉 자료 없음"})
                continue
            today = P[-1][0]
            day = [(P[i][0], (P[i][1] / P[i - 1][1] - 1) * 100) for i in range(1, len(P)) if P[i - 1][1]]
            per = {}
            for k, mo in list(SWING_PER.items()) + list(SWING_DAYS.items()):
                if k in SWING_DAYS:  # 최근 N거래일: 기준일 = N거래일 전 종가
                    cut = P[max(0, len(P) - mo - 1)][0]
                else:
                    cut = _months_ago(today, mo)
                D = [x for x in day if x[0] > cut]
                if not D:
                    continue
                ups = [x for x in D if x[1] >= 8]
                dns = [x for x in D if x[1] <= -8]
                seg = [p for p in P if p[0] >= cut]
                per[k] = {"n": len(ups) + len(dns), "up": len(ups), "dn": len(dns), "days": len(D), "full": P[0][0] <= cut if k not in SWING_DAYS else len(D) >= mo,
                          "avg": round(sum(abs(x[1]) for x in D) / len(D), 2),
                          "upAvg": round(sum(x[1] for x in D if x[1] > 0) / max(1, sum(1 for x in D if x[1] > 0)), 2),
                          "dnAvg": round(sum(-x[1] for x in D if x[1] < 0) / max(1, sum(1 for x in D if x[1] < 0)), 2),
                          "maxUp": max(D, key=lambda x: x[1]), "maxDn": min(D, key=lambda x: x[1]),
                          "ret": round((seg[-1][1] / seg[0][1] - 1) * 100, 2) if seg and seg[0][1] else None,
                          "hits": [[x[0], round(x[1], 2)] for x in ups + dns], "from": cut}
            if not any(v["n"] for v in per.values()):
                continue
            g.update(per=per, pts=P)
            rows.append(g)
        return {"rows": rows, "drop": drop, "pool": len(pick), "fetchedAt": int(time.time())}
    return cached(("kr_swing",), 600, load) or {"error": "자료를 불러오지 못했습니다"}


def kr_low3m_all(market="all"):
    """최저가근접순위 '전체종목': 거래대금 상위 200종목의 3개월 최저가 + 지금 가격"""
    pool = kr_finder_pool(market, 200)
    if pool.get("error"):
        return pool
    rows = {r["symbol"]: r for r in pool["rows"]}
    got = kr_low3m(list(rows))["rows"]
    for g in got:
        r = rows[g["symbol"]]
        g.update(name=r["name"], market=r["market"], price=r["price"], chgPct=r["chgPct"])
    return {"rows": got, "pool": len(rows), "fetchedAt": int(time.time())}


def kr_low3m(syms):
    def one(sym):
        def load():
            try:
                return _low3m(sym)
            except Exception:  # noqa: BLE001
                return None
        return cached(("low3m", sym), 600, load)
    with ThreadPoolExecutor(max_workers=12) as ex:
        got = list(ex.map(one, syms))
    mk = {r["symbol"]: r for r in (cached(("kr_market_rows",), 60, _kr_market_rows) or {}).get("rows") or []}
    return {"rows": [{**g, **({"price": m["price"], "chgPct": m["chgPct"], "name": m["name"]} if (m := mk.get(g["symbol"])) else {})} for g in got if g],
            "fetchedAt": int(time.time())}


def kr_watch_rank(codes, market="all", candle=False, reg=False):
    """관심종목만 골라 등락률 순서로. candle=True(캔들챠트순위)면 지금 열린 장 캔들과, 들어가 있는 순위100 이름을 함께"""
    d = cached(("reg_market_rows",), 30, _reg_market_rows) if reg else cached(("kr_market_rows",), 60, _kr_market_rows)
    if not d:
        return {"error": "순위를 불러오지 못했습니다"}
    want = set(codes)
    pool = [r for r in d["rows"] if r["code"] in want and (market not in ("KOSPI", "KOSDAQ") or r["market"] == market)]
    if reg:   # 1만원 이하라 위에서 안 바꾼 관심종목도 정규장 값으로
        n = dt.datetime.now(KST)
        live = d.get("day") == n.strftime("%Y%m%d") and n.hour * 60 + n.minute < 931
        if d.get("day") and not live:
            pool = list(_pool.map(lambda r: r if r.get("reg") or r["tday"] != d["day"] else _reg_row(r, _reg_min(r["code"], d["day"], 600), d["day"]), pool))
    ind = kr_ind_map()
    rows = _with_prev_days(_with_streak(sorted(({**r, "ind": ind.get(r["code"])} for r in pool), key=lambda r: r["chgPct"], reverse=True)))
    rows = _with_ohlc(rows, live=candle)
    if candle:
        top = {name: {r["code"] for r in _kr_rank(key, market).get("rows") or []} for key, name in CANDLE_SRC.values()}
        rows = [{**r, "src": [n for n, cs in top.items() if r["code"] in cs]} for r in rows]
    return {"rows": rows, "total": len(pool), "fetchedAt": d["fetchedAt"], **({"day": d["day"]} if d.get("day") else {})}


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
    o20 = sum(eok(r["organ"], r["close"]) for r in flow[:20])
    i5 = sum(eok(r["indiv"], r["close"]) for r in flow[:5])
    i20 = sum(eok(r["indiv"], r["close"]) for r in flow[:20])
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
        "indivQty": d0["indiv"],
        "indivAmt": eok(d0["indiv"], d0["close"]),
        "indiv5": i5,
        "indiv20": i20,
        "frgn5": f5,
        "organ5": o5,
        "organ20": o20,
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


# ───────── 국내 현재가: 정규장(9:00~15:30) 중엔 네이버 실시간, 장이 끝나면 정규장 종가 ─────────
# 네이버 closePrice 는 장 마감 뒤 넥스트레이드(NXT) 가격으로 바뀌므로, 종가는 야후의 KRX 일봉을 씀 (거래소 기준가와 일치 확인)
KST = dt.timezone(dt.timedelta(hours=9))


def kr_settling():
    """15:30~16:00: 야후는 20분쯤 늦어 아직 당일 종가가 없을 수 있음. 이때 네이버 값은 아직 정규장 종가"""
    n = dt.datetime.now(KST)
    return n.weekday() < 5 and 930 <= n.hour * 60 + n.minute < 960


def _krx_close(sym):
    raw = get_yahoo("/v8/finance/chart/" + urllib.parse.quote(sym) + "?range=5d&interval=1d")["chart"]["result"][0]
    rows = [(t, c) for t, c in zip(raw.get("timestamp") or [], raw["indicators"]["quote"][0].get("close") or []) if c]
    if len(rows) < 2:
        return None
    day = dt.datetime.fromtimestamp(rows[-1][0], KST).strftime("%Y-%m-%d")
    return {"price": rows[-1][1], "prev": rows[-2][1], "time": day + "T15:30:00+09:00"}


def krx_close(sym):
    """{price, prev, time} — 실패하면 마지막으로 받은 종가"""
    def load():
        try:
            return _krx_close(sym)
        except Exception:  # noqa: BLE001
            return None
    return cached(("krx_close", sym), 600, load)


def krx_closes(syms):
    syms = list(syms)
    got = {a: b for a, b in zip(syms, _pool.map(krx_close, syms)) if b}
    old = _keep.get("krx_close") or {}
    if any(old.get(k) != v for k, v in got.items()):
        old = keep("krx_close", {**old, **got})
    return {k: got.get(k) or old.get(k) for k in syms}


# 넥스트레이드 저녁장(15:30~20:00) 종가 기록 — 다음 날 아침 08:00~09:00 보유종목 현재가로 씀.
# 아침장이 열리면 네이버가 전날 저녁장 값을 더 주지 않으므로, 볼 때마다 last_good.json 에 남겨 둠
_nxc_lock = threading.Lock()


def _note_nxt_close(pairs):
    """pairs: [(code, overMarketPriceInfo)] — 저녁장(AFTER_MARKET) 값만 기록"""
    old = _keep.get("nxt_close") or {}
    new = dict(old)
    for code, o in pairs:
        if (o or {}).get("tradingSessionType") != "AFTER_MARKET" or not o.get("overPrice"):
            continue
        if not num(o.get("accumulatedTradingVolumeRaw")):
            continue  # NXT 에서 거래가 없었던 종목
        day = (o.get("localTradedAt") or "")[:10].replace("-", "")
        if day:
            new[code] = {"date": day, "price": num(o["overPrice"]), "done": o.get("overMarketStatus") == "CLOSE"}
    if new != old:
        with _nxc_lock:
            keep("nxt_close", new)


def kr_morning_window():
    """NXT 저녁장이 끝난 뒤(평일 20:00)부터 다음 정규장 시작 전(08:59)까지 — 주말 내내 포함.
    예: 금 20:00 ~ 토·일 ~ 월 08:59 는 금요일 NXT 저녁장 종가, 월 09:00 정규장이 열리면 정규장 시세"""
    n = dt.datetime.now(KST)
    m = n.hour * 60 + n.minute
    return n.weekday() >= 5 or m >= 1200 or m < 540


def _nxt_no_trade(o):
    """오늘 NXT 에서 거래가 막혔거나 체결이 없는 종목 — 네이버가 전날 종가를 NXT 가격으로 보내므로 쓰지 않음 (예: 안랩 12/14)"""
    traded = num(o.get("openPrice")) or num(o.get("accumulatedTradingVolumeRaw") or o.get("accumulatedTradingVolume"))
    return not traded and (o.get("tradableStatus") == "stop" or o.get("tradingSessionType") == "AFTER_MARKET")


def _kr_quote(codes):
    out, closed = {}, {}
    seen_over = []
    for i in range(0, len(codes), 20):
        try:
            d = get_json("https://polling.finance.naver.com/api/realtime/domestic/stock/" + ",".join(codes[i:i + 20]))
        except Exception:  # noqa: BLE001
            continue
        for x in (d or {}).get("datas", []):
            krx = num(x.get("closePriceRaw") or x.get("closePrice"))
            diff = num(x.get("compareToPreviousClosePriceRaw") or x.get("compareToPreviousClosePrice"))
            if (x.get("compareToPreviousPrice") or {}).get("name") in ("FALLING", "LOWER_LIMIT"):
                diff = -abs(diff)
            code, st = x.get("itemCode"), x.get("marketStatus")
            seen_over.append((code, x.get("overMarketPriceInfo")))
            out[code] = {"price": krx, "prev": krx - diff, "status": st, "time": x.get("localTradedAt")}
            for k in ("open", "high", "low"):  # 정규장 시·고·저 (장 전엔 '-' → 0)
                out[code][k] = num(x.get(k + "PriceRaw") or x.get(k + "Price"))
            o = x.get("overMarketPriceInfo") or {}
            nowk = dt.datetime.now(KST)
            pre_gap = (o.get("tradingSessionType") == "PRE_MARKET" and o.get("overMarketStatus") != "OPEN"
                       and nowk.weekday() < 5 and 530 <= nowk.hour * 60 + nowk.minute < 540
                       and (o.get("localTradedAt") or "")[:10] == nowk.strftime("%Y-%m-%d"))
            if (num(o.get("overPrice")) and o.get("tradingSessionType") in ("PRE_MARKET", "AFTER_MARKET")
                    and (o.get("overMarketStatus") == "OPEN" or pre_gap) and not _nxt_no_trade(o)):
                # NXT 아침장(08:00~08:50)·저녁장(15:30~20:00)이 열려 있으면 그 실시간 가격.
                # 아침장이 끝난 08:50~09:00 은 정규장 시작 전까지 아침장 마지막 가격을 유지
                pre = o["tradingSessionType"] == "PRE_MARKET"
                op = num(o["overPrice"])
                # 등락률 기준가: NXT 가 주는 전일 대비(fluctuationsRatio) — 아침장은 전날 정규장 종가가 기준가
                fr = o.get("fluctuationsRatio")
                if fr not in (None, ""):
                    sign = -1 if (o.get("compareToPreviousPrice") or {}).get("name") in ("FALLING", "LOWER_LIMIT") else 1
                    chg = sign * abs(float(str(fr).replace(",", "")))
                else:
                    base = krx if pre else krx - diff
                    chg = (op / base - 1) * 100 if base else 0
                out[code]["nxt"] = {"price": op, "session": "pre" if pre else "after",
                                    "time": o.get("localTradedAt"), "chgPct": chg,
                                    "open": num(o.get("openPrice")), "high": num(o.get("highPrice")), "low": num(o.get("lowPrice")),
                                    **({"closed": True} if pre_gap else {})}
            if st != "OPEN" and not kr_settling():
                closed[code] = code + (".KQ" if (x.get("stockExchangeType") or {}).get("code") == "KQ" else ".KS")
    for code in codes:  # 네이버 연결이 끊겨도 마지막 종가는 유지
        if code not in out:
            sym = next((k for k in (_keep.get("krx_close") or {}) if k[:6] == code), None)
            if sym:
                out[code], closed[code] = {"status": "CLOSE"}, sym
    cl = krx_closes(closed.values()) if closed else {}
    for code, sym in closed.items():
        if cl.get(sym):
            out[code].update(cl[sym])
    for q in out.values():
        q["chgPct"] = (q["price"] / q["prev"] - 1) * 100 if q.get("prev") else 0
    _note_nxt_close(seen_over)
    if kr_morning_window():  # 아침: 전날 NXT 저녁장 종가, 등락률은 전날 정규장 종가(기준가) 대비
        rec = _keep.get("nxt_close") or {}
        for code, q in out.items():
            c = rec.get(code)
            base = q.get("price")  # 장 시작 전이므로 마지막 정규장 종가
            day = (q.get("time") or "")[:10].replace("-", "")
            # 마지막 정규장과 같은 날(또는 그 뒤)의 NXT 저녁장 종가만 씀
            if c and base and q.get("status") != "OPEN" and (not day or c["date"] >= day):
                q["nxtPrev"] = {"price": c["price"], "base": base, "date": c["date"],
                                "chgPct": (c["price"] / base - 1) * 100}
    return {"rows": out, "fetchedAt": int(time.time())}


def kr_quote(codes):
    # SOR(NXT 아침장 08:00~08:50)·NXT 저녁장(15:30~20:00) 중엔 현재가를 실시간에 가깝게 (5초)
    return cached(("kr_quote", ",".join(codes)), 5 if _nxt_session_now() else 30, lambda: _kr_quote(codes))


# ───────── 넥스트레이드(NXT) 아침장(08:00~08:50) · 저녁장(15:30~20:00) 등락률 — 정규장(KRX) 종가 기준 ─────────
# 아침장: 전날 정규장 종가 대비 / 저녁장: 오늘 정규장 종가 대비. 정규장 종가는 네이버 KRX 일봉(fchart)
NXT_EVE_JUMP = 2.0   # 저녁장: 2분 새 ±2% 이상 급변
_nxt_lock = threading.Lock()
_nxt_hist = {}       # code → [(시각, 가격)] 저녁장 2분 급변 계산용


def _krx_daily(sym):
    """[(YYYYMMDD, 정규장 종가)] 최근 한 달 — 야후 KRX 일봉 (네이버 일봉은 저녁에 종가가 NXT 가격으로 바뀌어 쓰지 않음)"""
    raw = get_yahoo("/v8/finance/chart/" + urllib.parse.quote(sym) + "?range=1mo&interval=1d")["chart"]["result"][0]
    return [(dt.datetime.fromtimestamp(t, KST).strftime("%Y%m%d"), c)
            for t, c in zip(raw.get("timestamp") or [], raw["indicators"]["quote"][0].get("close") or []) if c]


def krx_daily(sym):
    today = dt.datetime.now(KST).strftime("%Y%m%d")
    hit = _cache.get(("krx_daily", sym))
    # 정규장이 끝났는데 오늘 종가가 아직 안 들어왔으면(야후 약 20분 지연) 1분 뒤 다시 확인
    ttl = 60 if _nxt_session_now() == "after" and not (hit and hit[1] and hit[1][-1][0] == today) else 1800

    def load():
        try:
            return _krx_daily(sym) or None
        except Exception:  # noqa: BLE001
            return None
    return cached(("krx_daily", sym), ttl, load) or (hit[1] if hit else None)


def _nxt_session_now():
    n = dt.datetime.now(KST)
    m = n.hour * 60 + n.minute
    if n.weekday() >= 5:
        return None
    if 480 <= m < 530:
        return "pre"
    if 930 <= m < 1200:
        return "after"
    return None


_venue = {}  # code → (확인 시각, NXT 거래 여부)


def kr_venue(codes):
    """종목별 넥스트레이드(NXT) 거래 여부. 네이버 시세의 overMarketPriceInfo 가 있으면 KRX+NXT, 없으면 KRX 만"""
    now = time.time()
    need = [c for c in codes if c not in _venue or now - _venue[c][0] > 6 * 3600]
    for i in range(0, len(need), 20):
        try:
            d = get_json("https://polling.finance.naver.com/api/realtime/domestic/stock/" + ",".join(need[i:i + 20]))
        except Exception:  # noqa: BLE001
            continue
        for x in (d or {}).get("datas", []):
            _venue[x.get("itemCode")] = (now, bool(x.get("overMarketPriceInfo")))
    return {c: _venue[c][1] for c in codes if c in _venue}


def _kr_nxt(codes):
    """codes 의 NXT 시세. 세션별로 오늘 마지막 값을 last_good.json 에 남겨 장이 끝난 뒤에도 보여줌"""
    today = dt.datetime.now(KST).strftime("%Y%m%d")
    raw = {}
    for i in range(0, len(codes), 20):
        try:
            d = get_json("https://polling.finance.naver.com/api/realtime/domestic/stock/" + ",".join(codes[i:i + 20]))
        except Exception:  # noqa: BLE001
            continue
        for x in (d or {}).get("datas", []):
            o = x.get("overMarketPriceInfo") or {}
            if o.get("overPrice") and o.get("tradingSessionType") in ("PRE_MARKET", "AFTER_MARKET") and not _nxt_no_trade(o):
                raw[x.get("itemCode")] = (x, o)
    _note_nxt_close([(c, o) for c, (x, o) in raw.items()])
    syms = {c: c + (".KQ" if (x.get("stockExchangeType") or {}).get("code") == "KQ" else ".KS") for c, (x, o) in raw.items()}
    daily = dict(zip(raw, _pool.map(lambda c: krx_daily(syms[c]), list(raw)))) if raw else {}
    now = time.time()
    snaps = dict(_keep.get("nxt") or {})
    changed = False
    for code, (x, o) in raw.items():
        ses = "pre" if o["tradingSessionType"] == "PRE_MARKET" else "after"
        t = o.get("localTradedAt") or ""
        td = t[:10].replace("-", "")  # 이 NXT 시세의 거래일 (주말엔 지난 금요일)
        if not td or td > today:
            continue
        price = num(o["overPrice"])
        days = daily.get(code) or []
        if ses == "pre":
            prior = [c for a, c in days if a < td]
            base = prior[-1] if prior else None
        else:
            base = next((c for a, c in days if a == td), None)
        if not base or not price or not num(o.get("accumulatedTradingVolumeRaw")):
            continue  # NXT 에서 거래가 없었던 종목
        row = {
            "code": code, "name": x.get("stockName"),
            "market": "KOSDAQ" if (x.get("stockExchangeType") or {}).get("code") == "KQ" else "KOSPI",
            "price": price, "base": base, "chgPct": round((price / base - 1) * 100, 2),
            "open": num(o.get("openPrice")), "high": num(o.get("highPrice")), "low": num(o.get("lowPrice")),
            "volume": num(o.get("accumulatedTradingVolumeRaw")), "tradeValue": num(o.get("accumulatedTradingValueRaw")) / 1e6,
            "status": o.get("overMarketStatus"), "time": t[:19],
        }
        if row["open"]:
            row["openPct"] = round((row["open"] / base - 1) * 100, 2)  # 아침장 시작가 등락률
        if o.get("overMarketStatus") == "OPEN":  # 아침장·저녁장 모두 2분 변동 계산 (급상승 알림용)
            with _nxt_lock:
                h = [p for p in _nxt_hist.get(code, []) if now - p[0] <= 200] + [(now, price)]
                _nxt_hist[code] = h
            old = [p for p in h if 100 <= now - p[0] <= 200]  # 약 2분 전 (1분 40초 ~ 3분 20초)
            if old:
                ref = old[-1]
                row["jump"] = round((price / ref[1] - 1) * 100, 2)
                row["from"] = ref[1]
                row["mins"] = max(1, round((now - ref[0]) / 60))
        if (snaps.get(ses) or {}).get("date", "") < td:
            snaps[ses] = {"date": td, "rows": {}}  # 새 거래일이면 지난 값을 비움
        elif snaps[ses]["date"] > td:
            continue
        s = snaps[ses]
        if s["rows"].get(code, {}).get("price") != price or s["rows"].get(code, {}).get("jump") != row.get("jump"):
            changed = True
        s["rows"][code] = row
        s["at"] = int(now)
    if changed:
        keep("nxt", snaps)
    out = {}
    for ses in ("pre", "after"):
        s = snaps.get(ses) or {}
        out[ses] = {"rows": [s["rows"][c] for c in codes if s.get("rows", {}).get(c, {}).get("volume")], "at": s.get("at"), "date": s.get("date")}
    return {**out, "session": _nxt_session_now(), "jumpPct": NXT_EVE_JUMP, "fetchedAt": int(now)}


def kr_nxt(codes):
    return cached(("kr_nxt", ",".join(codes)), 8 if _nxt_session_now() else 25, lambda: _kr_nxt(codes))


def kr_nxt_rank(market="all", n=600):
    """NXT등락순위: 거래대금 상위 n종목 중 NXT 거래 종목의 아침장·저녁장 시세 (등락률은 정규장 종가 대비)"""
    d = cached(("kr_market_rows",), 60, _kr_market_rows)
    if not d:
        return {"error": "종목을 불러오지 못했습니다"}
    pool = [r for r in d["rows"] if r["volume"] > 0 and (market not in ("KOSPI", "KOSDAQ") or r["market"] == market)]
    pool = sorted(pool, key=lambda r: r["tradeValue"], reverse=True)[:n]
    ven = kr_venue([r["code"] for r in pool])
    codes = [r["code"] for r in pool if ven.get(r["code"])]
    res = kr_nxt(codes)
    ind = kr_ind_map()
    for ses in ("pre", "after"):
        for r in (res.get(ses) or {}).get("rows", []):
            r["ind"] = ind.get(r["code"])
    return {**res, "total": len(codes)}


# ───────── SOR종가추천: NXT 아침장(08:00~08:50) ─────────
# 네이버 분봉 차트엔 아침장 분봉이 없어서, 아침장 동안 30초마다 NXT 시세를 받아 1분봉을 직접 만든다.
_SOR_FILE = os.path.join(ROOT, "sor_samples.json")
_sor_lock = threading.Lock()
try:
    with open(_SOR_FILE, encoding="utf-8") as _f:
        _sor = json.load(_f)
except (OSError, ValueError):
    _sor = {"day": None, "s": {}}
_sor_saved = [0.0]


_spark_codes = set()  # 실선 그래프를 요청한 종목 — 아침장 표본에도 넣음


_spark_sfx = {}  # 종목번호 → ".KS"/".KQ" (야후 일봉 이름)


def _spark_base(code, day):
    """그 날 전 거래일의 정규장 공식 종가 (등락률 기준과 같게) — 야후 KRX 일봉"""
    for sfx in ([_spark_sfx[code]] if code in _spark_sfx else [".KS", ".KQ"]):
        rows = krx_daily(code + sfx)
        if rows:
            _spark_sfx[code] = sfx
            prior = [c for d, c in rows if d < day]
            return prior[-1] if prior else None
    return None


def _spark_base_ok(code, day):
    """그래프 기준선(전일 종가): 일봉 값이 없거나(신규상장) 공식 등락률과 2% 넘게 어긋나면 등락률에서 되짚은 값을 씀"""
    base = _spark_base(code, day)
    if day != _latest_day():
        return base
    d = cached(("kr_market_rows",), 60, _kr_market_rows) or {}
    imp = _implied_base(next((r for r in d.get("rows") or [] if r["code"] == code), None))
    return imp if imp and (not base or abs(base / imp - 1) > 0.02) else base


def _spark_one(code):
    """오늘(장 전·주말이면 마지막 거래일) 하루 가격 흐름 [epoch, 가격] — 아침 NXT 표본 + 네이버 1분봉(09:00~20:00)"""
    now = dt.datetime.now(KST)
    for back in range(0, 8):
        d = now - dt.timedelta(days=back)
        if d.weekday() >= 5:
            continue
        day = d.strftime("%Y%m%d")
        pts = []
        with _sor_lock:
            if _sor.get("day") == day:
                pts = [[t, p] for t, p, _v in (_sor.get("s") or {}).get(code, []) if p]
        try:
            rows = get_json(f"https://api.stock.naver.com/chart/domestic/item/{code}/minute"
                            f"?startDateTime={day}0800&endDateTime={day}2000", "https://m.stock.naver.com/") or []
        except Exception:  # noqa: BLE001
            rows = []
        for x in rows:
            t = x.get("localDateTime") or ""
            if len(t) < 12 or not x.get("currentPrice"):
                continue
            ts = int(dt.datetime.strptime(t[:12], "%Y%m%d%H%M").replace(tzinfo=KST).timestamp())
            if not pts and x.get("openPrice"):
                pts.append([ts - 1, x["openPrice"]])
            pts.append([ts, x["currentPrice"]])
        if pts:
            pts.sort()
            if len(pts) > 240:  # 그림용으로 줄임 (처음·끝은 그대로)
                step = len(pts) / 240
                pts = [pts[int(i * step)] for i in range(240)] + [pts[-1]]
            return {"day": day, "open": pts[0][1], "base": _spark_base_ok(code, day), "pts": pts}
        if back == 0 and now.hour * 60 + now.minute >= 480:
            continue
    return None


def kr_spark(codes):
    _spark_codes.update(codes[:60])
    out = {}
    live = _nxt_session_now() or _krx_open_now()
    if not codes:
        return {"rows": out}
    with ThreadPoolExecutor(max_workers=8) as ex:  # 한 종목씩 받으면 40종목에 5초 넘게 걸림
        got = list(ex.map(lambda c: cached(("spark", c), 25 if live else 600, lambda: _spark_one(c)), codes))
    for c, r in zip(codes, got):
        if r:
            out[c] = r
    return {"rows": out}


def _sor_universe():
    """거래대금 상위 600종목(장 시작 전엔 시가총액 상위) 중 NXT 거래 종목"""
    def build():
        d = cached(("kr_market_rows",), 60, _kr_market_rows)
        rows = (d or {}).get("rows") or []
        live = [r for r in rows if r["volume"] > 0]
        pool = sorted(live, key=lambda r: r["tradeValue"] or 0, reverse=True) if len(live) >= 300             else sorted(rows, key=lambda r: r["mcap"] or 0, reverse=True)
        pool = pool[:600]
        ven = kr_venue([r["code"] for r in pool])
        return [r for r in pool if ven.get(r["code"])]
    return cached(("sor_uni",), 900, build)


def _sor_tick():
    n = dt.datetime.now(KST)
    m = n.hour * 60 + n.minute
    if n.weekday() >= 5 or not 479 <= m <= 531:
        return
    uni = _sor_universe()
    if not uni:
        return
    res = kr_nxt(list(dict.fromkeys([r["code"] for r in uni] + list(_spark_codes))))
    today, now = n.strftime("%Y%m%d"), int(time.time())
    with _sor_lock:
        if _sor.get("day") != today:
            _sor.clear()
            _sor.update(day=today, s={})
        S = _sor["s"]
        for r in (res.get("pre") or {}).get("rows", []):
            if r.get("status") != "OPEN" or (r.get("time") or "")[:10].replace("-", "") != today:
                continue
            h = S.setdefault(r["code"], [])
            if h and h[-1][1] == r["price"] and h[-1][2] == r["volume"] and now - h[-1][0] < 50:
                continue
            h.append([now, r["price"], r["volume"]])
        if now - _sor_saved[0] >= 60 or m >= 530:
            _sor_saved[0] = now
            try:
                with open(_SOR_FILE, "w", encoding="utf-8") as f:
                    json.dump(_sor, f)
            except OSError:
                pass


def _sor_bars(samples):
    """30초 표본 [epoch, 가격, 누적거래량] → 1분봉 [epoch, 시, 고, 저, 종, 거래량]"""
    out, prev_vol = [], None
    for t, p, v in samples:
        mt = t - t % 60
        dv = 0 if prev_vol is None else max(0, v - prev_vol)
        prev_vol = v
        if out and out[-1][0] == mt:
            b = out[-1]
            b[2], b[3], b[4], b[5] = max(b[2], p), min(b[3], p), p, b[5] + dv
        else:
            out.append([mt, (out[-1][4] if out else p), max(p, out[-1][4] if out else p), min(p, out[-1][4] if out else p), p, dv])
    return out


def kr_sor(market="all"):
    """SOR종가추천 후보: NXT 아침장 시세(시·고·저·현재·거래량) + 직접 만든 1분봉 + 전날 NXT 저녁장 종가"""
    uni = _sor_universe()
    if not uni:
        return {"error": "종목을 불러오지 못했습니다"}
    if _nxt_session_now() == "pre":
        kr_nxt([r["code"] for r in uni])
    snaps = _keep.get("nxt") or {}
    pre, aft = snaps.get("pre") or {}, snaps.get("after") or {}
    day = pre.get("date")
    if not day:
        return {"error": "아침장 시세가 아직 없습니다 (평일 08:00~08:50에 모입니다)"}
    info = {r["code"]: r for r in uni}
    ind = kr_ind_map()
    with _sor_lock:
        S = dict(_sor.get("s") or {}) if _sor.get("day") == day else {}
    out = []
    for code, r in (pre.get("rows") or {}).items():
        u = info.get(code)
        if not u or not r.get("volume") or (market in ("KOSPI", "KOSDAQ") and u["market"] != market):
            continue
        eve = (aft.get("rows") or {}).get(code) if (aft.get("date") or "") < day else None
        out.append({"code": code, "symbol": u["symbol"], "name": u["name"], "market": u["market"], "ind": ind.get(code),
                    "base": r["base"], "price": r["price"], "open": r.get("open"), "high": r.get("high"), "low": r.get("low"),
                    "volume": r["volume"], "nValue": r.get("tradeValue"), "status": r.get("status"), "time": r.get("time"),
                    "eve": eve["price"] if eve else None, "bars": _sor_bars(S.get(code) or []),
                    "jump": r.get("jump"), "from": r.get("from"), "mins": r.get("mins")})
    return {"day": day, "rows": out, "total": len(uni), "sampled": bool(S), "fetchedAt": int(time.time())}


def kr_nxt_universe(extra):
    """오늘의 순위100(거래대금 상위 100) + 관심·보유종목"""
    d = cached(("kr_market_rows",), 60, _kr_market_rows)
    top = [r["code"] for r in sorted((d or {}).get("rows", []), key=lambda r: r["tradeValue"], reverse=True)[:100]]
    codes = list(dict.fromkeys(top + extra))
    res = kr_nxt(codes)
    return {**res, "top": top}


# ───────── 등락률 100위 관리: 거래일마다 '정규장 공식 등락률' 상위 100 을 기록하고 다음 거래일 등락과 비교 ─────────
# 네이버 전 종목 시세는 장 마감 뒤 NXT·시간외 가격으로 바뀌므로, 후보(상위 250)만 고른 뒤 야후 KRX 일봉으로 공식 등락률을 다시 계산
_CHG_FILE = os.path.join(ROOT, "chg_hist.json")
_chg_lock = threading.Lock()
_chg_busy = threading.Event()
try:
    with open(_CHG_FILE, encoding="utf-8") as _f:
        _chg = json.load(_f)
except (OSError, ValueError):
    _chg = {}


def _chg_save():
    with _chg_lock:
        for k in sorted(_chg)[:-30]:  # 최근 30거래일만
            del _chg[k]
        tmp = _CHG_FILE + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(_chg, f, ensure_ascii=False)
            os.replace(tmp, _CHG_FILE)
        except OSError:
            pass


def _sym(r):
    return r["code"] + (".KQ" if r.get("market") == "KOSDAQ" else ".KS")


def _official_chg(sym, day):
    """day(YYYYMMDD) 정규장 공식 (종가, 등락률%) — 야후 KRX 일봉"""
    bars = krx_daily(sym) or []
    for i, (a, c) in enumerate(bars):
        if a == day and i > 0 and bars[i - 1][1]:
            return c, (c / bars[i - 1][1] - 1) * 100
    return None, None


def _nxt_eve_day():
    """NXT 저녁장(15:30~20:00) 기준일: 평일 15:31 이후면 오늘, 아니면 마지막 거래일"""
    n = dt.datetime.now(KST)
    if n.weekday() < 5 and n.hour * 60 + n.minute >= 931:
        return n.strftime("%Y%m%d")
    days = [d for d in _trade_days() if d < n.strftime("%Y%m%d")]
    return days[-1] if days else None


def _nxt_min(code, day):
    """NXT 저녁장 1분봉 [epoch, 시, 고, 저, 종, 거래량] 과 정규장 종가(15:30 단일가)"""
    def fetch():
        rows = get_json(f"https://api.stock.naver.com/chart/domestic/item/{code}/minute"
                        f"?startDateTime={day}1530&endDateTime={day}2000", "https://m.stock.naver.com/") or []
        base, bars = None, []
        for x in rows:
            t = x.get("localDateTime") or ""
            if len(t) < 12:
                continue
            ts = int(dt.datetime.strptime(t[:12], "%Y%m%d%H%M").replace(tzinfo=KST).timestamp())
            if t[8:12] == "1530":
                base = x.get("currentPrice")  # 정규장 종가 (단일가)
                continue
            bars.append([ts, x.get("openPrice"), x.get("highPrice"), x.get("lowPrice"), x.get("currentPrice"),
                         x.get("accumulatedTradingVolume") or 0])
        return {"base": base, "bars": bars}
    live = day == dt.datetime.now(KST).strftime("%Y%m%d") and dt.datetime.now(KST).hour < 20
    try:
        return cached(("nxt_min", code, day), 60 if live else 3600, fetch)
    except Exception:  # noqa: BLE001
        return None


def kr_nxt_close(market="all", day=None):
    """NXT종가추천 후보: 거래대금 상위 200종목 중 NXT 거래 종목의 저녁장 1분봉"""
    day = day or _nxt_eve_day()
    pool = kr_finder_pool(market)
    if not day or pool.get("error"):
        return {"error": "종목을 불러오지 못했습니다"}
    rows = pool["rows"]
    ven = kr_venue([r["code"] for r in rows])
    rows = [r for r in rows if ven.get(r["code"])]
    mins = list(_pool.map(lambda r: _nxt_min(r["code"], day), rows))
    out = []
    for r, m in zip(rows, mins):
        if not m or not m["bars"] or not m["base"]:
            continue
        out.append({"code": r["code"], "symbol": r["symbol"], "name": r["name"], "market": r["market"], "ind": r.get("ind"),
                    "base": m["base"], "krxVolume": r["volume"], "krxValue": r["tradeValue"], "bars": m["bars"]})
    return {"day": day, "rows": out, "total": len(rows), "fetchedAt": int(time.time())}


def _trade_days():
    bars = krx_daily("005930.KS") or []
    return [a for a, _ in bars]


def _latest_day():
    """지금 기준 '최근 거래일': 평일 9:00 이후면 오늘, 아니면 마지막으로 마감한 날"""
    n = dt.datetime.now(KST)
    today = n.strftime("%Y%m%d")
    if n.weekday() < 5 and n.hour * 60 + n.minute >= 540:
        return today
    days = _trade_days()
    return days[-1] if days else None


def _build_snapshot(day, cands):
    """cands: [{code,name,market,...,tradeValue}] 후보 → 공식 등락률로 다시 순위를 매겨 상위 100"""
    syms = [_sym(r) for r in cands]
    got = dict(zip(syms, _pool.map(lambda x: _official_chg(x, day), syms)))
    ind = kr_ind_map()
    rows = []
    for r in cands:
        c, pct = got.get(_sym(r)) or (None, None)
        if pct is None:
            continue
        rows.append({"code": r["code"], "name": r["name"], "market": r["market"], "symbol": _sym(r),
                     "price": c, "chgPct": round(pct, 2), "tradeValue": r.get("tradeValue"), "mcap": r.get("mcap"),
                     "ind": ind.get(r["code"])})
    rows.sort(key=lambda x: x["chgPct"], reverse=True)
    for i, x in enumerate(rows[:100]):
        x["rank"] = i + 1
    return {"date": day, "rows": rows[:100], "at": int(time.time())}


def _fchart_closes(code):
    try:
        raw = urllib.request.urlopen(urllib.request.Request(
            f"https://fchart.stock.naver.com/sise.nhn?symbol={code}&timeframe=day&count=4&requestType=0",
            headers={"User-Agent": UA}), timeout=10).read().decode("euc-kr", "replace")
    except Exception:  # noqa: BLE001
        return []
    return [(a, float(c), float(v)) for a, c, v in re.findall(r'data="(\d{8})\|[^|]*\|[^|]*\|[^|]*\|([\d.]+)\|(\d+)"', raw)]


def _chg_job():
    """마감한 거래일의 기록이 없으면 만들고, 그 전 거래일 기록도 없으면 한 번 거슬러 만들어 둠"""
    try:
        n = dt.datetime.now(KST)
        if n.weekday() < 5 and 540 <= n.hour * 60 + n.minute < 960:
            return  # 정규장 중 ~ 16:00(야후 종가 반영 전)엔 기다림
        days = _trade_days()
        if len(days) < 3:
            return
        d0, d1 = days[-1], days[-2]
        mr = _kr_market_rows()
        if not mr:
            return
        pool = _drop_low_volume([r for r in mr["rows"] if r["price"] > 0 and r["volume"] > 0])
        try:
            nd = (get_json("https://polling.finance.naver.com/api/realtime/domestic/stock/005930")["datas"][0]
                  .get("localTradedAt") or "")[:10].replace("-", "")
        except Exception:  # noqa: BLE001
            nd = ""
        if d0 not in _chg and nd == d0:  # 네이버 전 종목 시세가 그날 것일 때만 후보로 씀
            cands = sorted(pool, key=lambda r: r["chgPct"], reverse=True)[:250]
            _chg[d0] = _build_snapshot(d0, cands)
            _chg_save()
        if d1 not in _chg:  # 처음 한 번: 전 거래일은 네이버 일봉(4일)으로 후보를 고른 뒤 공식 등락률로 계산
            with ThreadPoolExecutor(max_workers=12) as ex:
                bars = dict(zip([r["code"] for r in pool], ex.map(lambda r: _fchart_closes(r["code"]), pool)))
            est = []
            for r in pool:
                b = {a: (c, v) for a, c, v in bars.get(r["code"]) or []}
                i = days.index(d1)
                prev = b.get(days[i - 1]) if i > 0 else None
                cur = b.get(d1)
                if prev and cur and prev[0] and cur[1] > 0:
                    est.append({**r, "_pct": cur[0] / prev[0] - 1, "tradeValue": cur[0] * cur[1] / 1e6})  # 백만원(어림)
            cands = sorted(est, key=lambda r: r["_pct"], reverse=True)[:250]
            _chg[d1] = _build_snapshot(d1, cands)
            _chg_save()
    finally:
        _chg_busy.clear()


def chg_job_kick():
    if not _chg_busy.is_set():
        _chg_busy.set()
        threading.Thread(target=_chg_job, daemon=True).start()


def kr_chg100(base=None):
    """base 날의 등락률 상위 100 과 그다음 거래일 등락률 비교"""
    chg_job_kick()
    dates = sorted(_chg, reverse=True)
    T = _latest_day()
    if not base or base not in _chg:
        base = next((d for d in dates if T and d < T), None)
    if not base:
        return {"dates": dates, "base": None, "rows": [], "building": True, "fetchedAt": int(time.time())}
    days = _trade_days()
    nxt = next((d for d in days if d > base), None)
    n = dt.datetime.now(KST)
    live = nxt is None and T and T > base and n.weekday() < 5 and 540 <= n.hour * 60 + n.minute
    if live:
        nxt = T
    snap = _chg[base]
    rows = [dict(r) for r in snap["rows"]]
    mr = {}
    if nxt == n.strftime("%Y%m%d") and n.weekday() < 5 and 540 <= n.hour * 60 + n.minute < 960:
        d = cached(("kr_market_rows",), 60, _kr_market_rows)  # 오늘 정규장 중엔 네이버 실시간
        mr = {r["code"]: r for r in (d or {}).get("rows", [])}
    if nxt:
        got = dict(zip([r["symbol"] for r in rows], _pool.map(lambda r: _official_chg(r["symbol"], nxt), rows)))
        for r in rows:
            c, pct = got.get(r["symbol"]) or (None, None)
            if pct is None and r["code"] in mr:
                c, pct = mr[r["code"]]["price"], mr[r["code"]]["chgPct"]
                r["live"] = True
                r["nextBasis"] = mr[r["code"]].get("basis")
            r["next"] = None if pct is None else {"price": c, "chgPct": round(pct, 2), "basis": r.get("nextBasis") or "krx"}
    # 2일 전(기준일 바로 앞 거래일) 정규장 종가·등락률
    pday = next((d for d in reversed(days) if d < base), None)
    if pday:
        got2 = dict(zip([r["symbol"] for r in rows], _pool.map(lambda r: _official_chg(r["symbol"], pday), rows)))
        for r in rows:
            c, pct = got2.get(r["symbol"]) or (None, None)
            r["prev2"] = None if pct is None else {"price": c, "chgPct": round(pct, 2)}
    rows = _with_streak(rows)
    # 연속 상승은 '가장 최근 거래일까지' 기준 — _streak 은 오늘 장중 등락만 따로 받음
    for r in rows:
        if r.get("next") and r.get("live"):
            r["streak"] = _streak(r["code"], r["next"]["chgPct"])
    nx = [r["next"]["chgPct"] for r in rows if r.get("next")]
    summ = {"n": len(nx), "up": sum(1 for v in nx if v > 0), "down": sum(1 for v in nx if v < 0),
            "avg": round(sum(nx) / len(nx), 2) if nx else None,
            "baseAvg": round(sum(r["chgPct"] for r in rows) / len(rows), 2) if rows else None}
    return {"dates": dates, "base": base, "prev2": pday, "next": nxt, "nextLive": bool(mr), "rows": rows, "summary": summ,
            "building": _chg_busy.is_set(), "fetchedAt": int(time.time())}


# ───────── 장중 수급 맥박: 코스피·코스닥 외국인/기관/개인 순매수(억원) + 코스피200 선물 가격·투자자(계약) ─────────
def _kr_pulse():
    out = {"fetchedAt": int(time.time())}
    for key in ("KOSPI", "KOSDAQ", "FUT"):
        try:
            d = get_json(f"https://m.stock.naver.com/api/index/{key}/integration", "https://m.stock.naver.com/") or {}
        except Exception:  # noqa: BLE001
            continue
        t = d.get("dealTrendInfo") or {}
        row = {"date": t.get("bizdate"), "frgn": num(t.get("foreignValue")), "organ": num(t.get("institutionalValue")),
               "indiv": num(t.get("personalValue"))}
        if key != "FUT":
            p = d.get("programTrendInfo") or {}
            row["program"] = num(p.get("indexTotalReal"))
        else:
            try:
                b = get_json("https://m.stock.naver.com/api/index/FUT/basic", "https://m.stock.naver.com/") or {}
                row.update(price=num(b.get("closePrice")), chgPct=num(b.get("fluctuationsRatio")),
                           status=b.get("marketStatus"))
                if b.get("compareToPreviousPrice", {}).get("name") in ("FALLING", "LOWER_LIMIT") and row["chgPct"]:
                    row["chgPct"] = -abs(row["chgPct"])
            except Exception:  # noqa: BLE001
                pass
        out[key] = row
    return out


def kr_pulse():
    return cached(("kr_pulse",), 50, _kr_pulse)


# ───────── 미·일 금리차 (엔캐리 트레이드 선행지표) ─────────
# 일본 금리가 오르거나 미국 금리가 내려 금리차가 좁혀지면, 엔을 싸게 빌려 해외(한국 포함)에 투자했던 돈이
# 엔화를 갚으려고 빠져나갈 수 있다(엔캐리 청산). 미국도 같이 오르면 금리차가 유지돼 청산 압력이 작다.
def _bond_hist(code):
    d = get_json(f"https://m.stock.naver.com/front-api/marketIndex/prices?category=bond&reutersCode={code}&page=1&pageSize=40",
                 "https://m.stock.naver.com/") or {}
    out = {}
    for r in d.get("result") or []:
        v = num(r.get("closePrice"))
        if v is not None and r.get("localTradedAt"):
            out[r["localTradedAt"][:10]] = v
    return out


def _carry():
    S = {k: _bond_hist(c) for k, c in (("us2", "US2YT=RR"), ("jp2", "JP2YT=RR"), ("us10", "US10YT=RR"), ("jp10", "JP10YT=RR"))}
    if not all(S.values()):
        return {"error": "금리 데이터를 가져오지 못했습니다"}
    days = sorted(set().union(*[set(v) for v in S.values()]))
    last, rows = {}, []
    for d in days:  # 날짜를 맞추고 빈 날은 직전 값으로 채움
        for k, v in S.items():
            if d in v:
                last[k] = v[d]
        if len(last) == 4:
            rows.append({"d": d, **last})
    if len(rows) < 6:
        return {"error": "금리 데이터가 부족합니다"}
    def at(back):
        return rows[max(0, len(rows) - 1 - back)]
    now, d1, d5, d20 = at(0), at(1), at(5), at(20)
    bp = lambda a, b, k: round((a[k] - b[k]) * 100, 1)  # noqa: E731
    gap = lambda r, t: r["us" + t] - r["jp" + t]  # noqa: E731
    out = {"day": now["d"], "us2": now["us2"], "jp2": now["jp2"], "us10": now["us10"], "jp10": now["jp10"],
           "gap2": round(gap(now, "2"), 3), "gap10": round(gap(now, "10"), 3)}
    for nm, ref in (("1", d1), ("5", d5), ("20", d20)):
        out["g2d" + nm] = round((gap(now, "2") - gap(ref, "2")) * 100, 1)
        out["g10d" + nm] = round((gap(now, "10") - gap(ref, "10")) * 100, 1)
        out["us2d" + nm], out["jp2d" + nm] = bp(now, ref, "us2"), bp(now, ref, "jp2")
        out["us10d" + nm], out["jp10d" + nm] = bp(now, ref, "us10"), bp(now, ref, "jp10")
    # 달러/엔 환율 (내려가면 엔화 강세 = 청산 신호)
    try:
        b = [x[4] for x in (fetch_chart("JPY=X", "3mo").get("bars") or [])]
        if len(b) >= 6:
            out["usdjpy"] = round(b[-1], 2)
            out["yen1"] = round((b[-2] / b[-1] - 1) * 100, 2)  # +면 엔화 강세
            out["yen5"] = round((b[-6] / b[-1] - 1) * 100, 2)
            out["yen20"] = round((b[max(0, len(b) - 21)] / b[-1] - 1) * 100, 2)
    except Exception:  # noqa: BLE001
        pass
    # 판정: 단기(2년) 금리차가 엔캐리에 가장 직접적. 5일 변화 + 엔화 강세로 점수
    g5, g20, y5 = out["g2d5"], out["g2d20"], out.get("yen5") or 0
    us5, jp5 = out["us2d5"], out["jp2d5"]
    risk = 0
    risk += 2 if g5 <= -15 else 1 if g5 <= -7 else -1 if g5 >= 7 else 0
    risk += 1 if g20 <= -25 else -1 if g20 >= 20 else 0
    risk += 2 if y5 >= 3 else 1 if y5 >= 1.5 else -1 if y5 <= -1.5 else 0
    if g5 <= -7:
        who = (f"일본 금리 {jp5:+.0f}bp 상승" if jp5 >= 3 else "") + (" · " if jp5 >= 3 and us5 <= -3 else "") + (f"미국 금리 {us5:+.0f}bp 하락" if us5 <= -3 else "")
        why = f"{who or '금리차 축소'} → 금리차 {g5:+.0f}bp 축소, 엔캐리 청산(외국인 자금 회수)으로 국내 증시 매도 압력 가능"
    elif g5 >= 7:
        why = f"금리차 {g5:+.0f}bp 확대 → 엔 빌려 투자하는 게 유리한 상태 유지, 외국인 자금 유출 압력 낮음"
    elif jp5 >= 5 and us5 >= 5:
        why = f"일본 금리 {jp5:+.0f}bp 올랐지만 미국도 {us5:+.0f}bp 같이 올라 금리차 유지({round(g5) or 0:+d}bp) → 엔 빌려 투자한 돈이 굳이 빠질 이유가 적음"
        risk = min(risk, 0)
    else:
        why = f"금리차 변화 {round(g5) or 0:+d}bp로 작음 → 엔캐리 청산 압력 크지 않음"
    if y5 >= 1.5:
        why += f" · 엔화 5일 {y5:+.1f}% 강세 (청산 진행 신호)"
    elif y5 <= -1.5:
        why += f" · 엔화 5일 {abs(y5):.1f}% 약세 (청산 압력 약함)"
    out["risk"] = risk
    out["bond"] = _bond_view(S["us10"], out)
    out["ratefx"] = _rate_fx(out)
    out["verdict"] = "악재" if risk >= 2 else "주의" if risk >= 1 else "호재" if risk <= -2 else "중립"
    out["why"] = why
    return out


# ───────── 미국·한국 채권금리 → 증시 자금 흐름 ─────────
# 채권금리가 오르면 안전한 채권 이자가 높아져 증시로 들어올 돈이 줄고(특히 성장주 부담), 내리면 반대.
def _bond_view(us10h, carry):
    try:
        kr10h, kr3h = _bond_hist("KR10YT=RR"), _bond_hist("KR3YT=RR")
    except Exception:  # noqa: BLE001
        kr10h, kr3h = {}, {}
    def chg(h):
        ks = sorted(h)
        if len(ks) < 2:
            return None
        v = [h[k] for k in ks]
        at = lambda n: v[max(0, len(v) - 1 - n)]  # noqa: E731
        return {"now": v[-1], "d1": round((v[-1] - at(1)) * 100, 1), "d5": round((v[-1] - at(5)) * 100, 1),
                "d20": round((v[-1] - at(20)) * 100, 1), "day": ks[-1]}
    us, kr, kr3 = chg(us10h), chg(kr10h), chg(kr3h)
    if not us:
        return None
    risk = 0
    u5, u1 = us["d5"], us["d1"]
    risk += 2 if u5 >= 15 else 1 if u5 >= 7 else -2 if u5 <= -15 else -1 if u5 <= -7 else 0
    risk += 1 if u1 >= 8 else -1 if u1 <= -8 else 0
    if kr:
        k5 = kr["d5"]
        risk += 2 if k5 >= 15 else 1 if k5 >= 7 else -2 if k5 <= -15 else -1 if k5 <= -7 else 0
    sg = lambda x: f"{round(x) or 0:+d}bp"  # noqa: E731
    parts = [f"미 10년물 5일 {sg(u5)}"] + ([f"한국 10년물 {sg(kr['d5'])}"] if kr else [])
    if risk >= 1:
        why = " · ".join(parts) + " 상승 → 채권 이자가 높아져 증시로 들어올 돈이 줄 수 있음 (성장주·고PER주 부담)"
    elif risk <= -1:
        why = " · ".join(parts) + " 하락 → 채권 매력이 줄어 증시로 돈이 들어오기 쉬움 (성장주에 숨통)"
    else:
        why = " · ".join(parts) + " → 금리 변화가 작아 증시 자금 흐름에 큰 영향 없음"
    if us["now"] >= 5:
        why += " · 미 10년물 5%대 고금리라 증시 상단은 무거운 편"
        risk = max(risk, 0) if risk < 1 else risk
    return {"us10": us, "kr10": kr, "kr3": kr3, "risk": risk,
            "verdict": "악재" if risk >= 2 else "주의" if risk >= 1 else "호재" if risk <= -2 else "중립", "why": why}


# ───────── 미국 기준금리·미 10년물·원/달러 환율의 관계 (판정은 화면의 rateFx 에서) ─────────
def _policy(path):
    """가장 최근 기준금리 결정 → {now, chg(bp), ts}"""
    try:
        item = next(x for x in ECON if x[0] == path)
        rows = [r for r in _econ_page(item) if r["ts"] <= time.time() and r["actual"]]
        r = max(rows, key=lambda x: x["ts"], default=None)
        if not r:
            return None
        a, b = num(r["actual"]), num(r["prev"]) if r["prev"] else None
        return {"now": a, "chg": round((a - b) * 100) if b is not None else None, "ts": r["ts"]}
    except Exception:  # noqa: BLE001
        return None


def _frgn_days(n=5):
    """코스피 최근 n거래일 외국인 순매수(억원)와 지수 등락률 — 외국인 이탈 신호용. 하나라도 빠지면 합계가 틀리므로 None"""
    ref = "https://m.stock.naver.com/"
    try:
        days = get_json(f"https://m.stock.naver.com/api/index/KOSPI/price?pageSize={n}&page=1", ref) or []
        out = []
        for x in reversed(days[:n]):
            d = x["localTradedAt"][:10].replace("-", "")
            t = get_json(f"https://m.stock.naver.com/api/index/KOSPI/trend?bizdate={d}", ref) or {}
            if t.get("bizdate") != d or not t.get("foreignValue"):
                return None
            pct = abs(num(x.get("fluctuationsRatio")))
            down = (x.get("compareToPreviousPrice") or {}).get("name") in ("FALLING", "LOWER_LIMIT")
            out.append({"d": d, "v": num(t["foreignValue"]), "chg": -pct if down else pct})
        return out if len(out) == n else None
    except Exception:  # noqa: BLE001
        return None


def _rate_fx(carry):
    def pct(sym):
        try:
            b = [x[4] for x in (fetch_chart(sym, "3mo").get("bars") or [])]
        except Exception:  # noqa: BLE001
            return None
        if len(b) < 6:
            return None
        return {"now": round(b[-1], 2), "d5": round((b[-1] / b[-6] - 1) * 100, 2),
                "d20": round((b[-1] / b[max(0, len(b) - 21)] - 1) * 100, 2)}
    out = {"krw": pct("KRW=X"), "dxy": pct("DX-Y.NYB"),
           "fed": _policy("united-states/interest-rate"), "bok": _policy("south-korea/interest-rate"),
           "flow": _frgn_days()}
    bond = carry.get("bond") or {}
    us, kr = bond.get("us10"), bond.get("kr10")
    if us and kr:  # 미국 − 한국 10년물. 벌어지면 돈이 달러로 가기 쉬워 원화 약세 압력
        out["gap"], out["gapD5"] = round(us["now"] - kr["now"], 2), round(us["d5"] - kr["d5"], 1)
    return out


def kr_carry():
    return cached(("carry",), 600, _carry)


# ───────── 관심종목 투자자별 순매수·순매도 순위 ─────────
# 오늘 거래대금 상위 300종목(+관심종목) 안에서 외국인·기관·개인 순매수 금액 순위를 매김
def _kr_frgn_top():
    """외국인 순매수·순매도 상위 10 — 거래대금 상위 200종목의 최신 일자(장중엔 네이버 잠정치) 외국인 순매매 금액"""
    d = cached(("kr_market_rows",), 60, _kr_market_rows) or {}
    uni = sorted(d.get("rows", []), key=lambda r: r.get("tradeValue") or 0, reverse=True)[:200]
    if not uni:
        return {"error": "시세를 불러오지 못했습니다"}
    flows = list(_pool.map(lambda u: cached(("kr_flow_fast", u["code"]), 240, lambda: _kr_flow(u["code"])), uni))
    rows = []
    for u, f in zip(uni, flows):
        if not f:
            continue
        d0 = f[0]
        px = u["price"] or d0["close"]
        rows.append({"code": u["code"], "name": u["name"], "symbol": u["symbol"], "market": u["market"],
                     "price": u["price"], "chgPct": u["chgPct"], "date": d0["date"],
                     "qty": d0["frgn"], "amt": round(d0["frgn"] * px / 1e8, 1)})
    date = max((r["date"] for r in rows if r["date"]), default=None)
    rows = [r for r in rows if r["date"] == date]
    buy = sorted([r for r in rows if r["amt"] > 0], key=lambda r: -r["amt"])[:10]
    sell = sorted([r for r in rows if r["amt"] < 0], key=lambda r: r["amt"])[:10]
    return {"date": date, "buy": buy, "sell": sell, "universe": len(rows), "fetchedAt": int(time.time())}


def kr_frgn_top():
    return cached(("kr_frgn_top",), 120, _kr_frgn_top)


INV_KEYS = ("frgn", "organ", "indiv")


def _inv_rank_table():
    d = cached(("kr_market_rows",), 60, _kr_market_rows) or {}
    rows = sorted(d.get("rows", []), key=lambda r: r.get("tradeValue") or 0, reverse=True)[:300]
    return {r["code"]: r for r in rows}


def _inv_amounts(codes):
    flows = dict(zip(codes, _pool.map(kr_flow, codes)))
    out = {}
    for c, f in flows.items():
        if f:
            d0 = f[0]
            out[c] = {"date": d0["date"], **{k: d0[k] * d0["close"] / 1e8 for k in INV_KEYS}}
    return out


def kr_inv_rank(codes):
    uni = cached(("inv_rank_uni",), 300, _inv_rank_table)
    allc = list(dict.fromkeys(list(uni) + list(codes)))
    amts = _inv_amounts(allc)
    date = max((a["date"] for a in amts.values()), default=None)
    amts = {c: a for c, a in amts.items() if a["date"] == date}
    pool = [c for c in amts if c in uni or c in codes]
    res = {}
    for k in INV_KEYS:
        buy = sorted([c for c in pool if amts[c][k] > 0], key=lambda c: -amts[c][k])
        sell = sorted([c for c in pool if amts[c][k] < 0], key=lambda c: amts[c][k])
        br = {c: i + 1 for i, c in enumerate(buy)}
        sr = {c: i + 1 for i, c in enumerate(sell)}
        for c in codes:
            if c in amts:
                res.setdefault(c, {})[k] = {"amt": round(amts[c][k], 1), "buyRank": br.get(c), "sellRank": sr.get(c)}
    return {"date": date, "universe": len(pool), "rows": res, "fetchedAt": int(time.time())}


# ───────── 가치 지표 (PER·PBR·배당·애널리스트 목표가) ─────────
def _infos(lst):
    out = {}
    for x in lst or []:
        out[x.get("code")] = x.get("value")
    return out


def _eok(s):
    """'1,131조 2,549억' → 11312549 (억원)"""
    s = str(s or "").replace(",", "")
    jo = re.search(r"(\d+(?:\.\d+)?)조", s)
    eok = re.search(r"(\d+(?:\.\d+)?)억", s)
    v = (float(jo.group(1)) * 10000 if jo else 0) + (float(eok.group(1)) if eok else 0)
    return v or None


def _fund_kr(code):
    j = get_json(f"https://m.stock.naver.com/api/stock/{code}/integration", "https://m.stock.naver.com/")
    i = _infos(j.get("totalInfos"))
    etf = j.get("etfKeyIndicator") or {}
    c = j.get("consensusInfo") or {}
    return {
        "mcap": _eok(i.get("marketValue")),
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


# ───────── 배당기준일 (거래소 공시 본문에서 읽음) ─────────
def _div_recs(code):
    """최근 14개월 배당 공시 → [{rec 기준일, amt 1주당 배당금, pay 지급 예정일}] (자회사 공시·주주총회용 기준일은 제외)"""
    base = f"https://m.stock.naver.com/api/stock/{code[:5]}0/disclosure"  # 우선주 공시는 보통주 쪽에 올라옴
    pref = code[5] != "0"
    since = (dt.datetime.now(KST) - dt.timedelta(days=430)).strftime("%Y-%m-%d")
    hit = []
    for p in range(1, 21):
        L = get_json(f"{base}?pageSize=20&page={p}", "https://m.stock.naver.com/")
        if not L:
            break
        for x in L:
            ti = x.get("title") or ""
            if x["datetime"][:10] >= since and "(자회사" not in ti and re.search(r"현물\s*배당|금전분배 결의|기준일 설정", ti):
                hit.append(x)
        if L[-1]["datetime"][:10] < since:
            break
    out = {}
    for x in sorted(hit, key=lambda x: x["datetime"]):  # 나중 공시(정정 포함)가 앞 공시를 덮어씀
        try:
            j = get_json(f"{base}/{x['disclosureId']}", "https://m.stock.naver.com/")
        except Exception:  # noqa: BLE001
            continue
        s = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", (j.get("disclosure") or {}).get("contents") or "")))
        if "정정후" in s.replace(" ", "") and "1. 배당구분" in s:
            s = s[s.rindex("1. 배당구분"):]  # 정정 공시는 앞쪽 정정표를 건너뛰고 본문만
        if "기준일 설정" in x["title"]:
            why = re.search(r"설정사유 (.*?)(?: 4\. 기타|$)", s)
            if not why or not re.search(r"배당|분배", why.group(1)) or "주주총회" in why.group(1):
                continue
        m = re.search(r"기준일 (\d{4}-\d\d-\d\d)", s)
        if not m:
            continue
        r = out.setdefault(m.group(1), {"rec": m.group(1), "amt": None, "pay": None})
        a = re.search(r"1주당 배당금\(원\) 보통주식 ([\d,.]+|-) 종류주식 ([\d,.]+|-)", s)
        v = (a.group(2) if pref else a.group(1)) if a else None
        if not a and (g := re.search(r"분배금액\(원\) ([\d,.]+)", s)):
            v = g.group(1)
        if v and num(v):
            r["amt"] = num(v)
        if q := re.search(r"지급 ?예정일자 (\d{4}-\d\d-\d\d)", s):
            r["pay"] = q.group(1)
    return sorted(out.values(), key=lambda r: r["rec"])


def div_recs(symbol):
    try:
        return cached(("div_recs", symbol), 3600 * 3, lambda: _div_recs(symbol[:6])) or []
    except Exception:  # noqa: BLE001
        return []


# ───────── 적정주가 (기업가치 지표 여러 개의 중앙값) ─────────
def _integ(code):
    return cached(("integ", code), 3600 * 6, lambda: get_json(
        f"https://m.stock.naver.com/api/stock/{code}/integration", "https://m.stock.naver.com/"))


def _med(xs):
    xs = sorted(x for x in xs if x)
    if not xs:
        return None
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2


def _fair_kr(code):
    j = _integ(code)
    if j.get("stockEndType") == "etf":
        return {"etf": True}
    i = _infos(j.get("totalInfos"))
    g = lambda k: num(i.get(k)) if i.get(k) not in (None, "", "-", "N/A") else None  # noqa: E731
    eps, bps, ceps, per, pbr = g("eps"), g("bps"), g("cnsEps"), g("per"), g("pbr")
    tgt = num((j.get("consensusInfo") or {}).get("priceTargetMean")) or None
    # 같은 업종 회사들의 PER·PBR 중앙값 (지나친 값은 뺌)
    pp, pb, names = [], [], []
    for x in (j.get("industryCompareInfo") or [])[:7]:
        c = x.get("itemCode")
        if not c or c == code:
            continue
        try:
            k = _infos(_integ(c).get("totalInfos"))
        except Exception:  # noqa: BLE001
            continue
        v, b = num(k.get("per")), num(k.get("pbr"))
        if v and 0 < v <= 60:
            pp.append(v)
        if b and 0 < b <= 15:
            pb.append(b)
        names.append(x.get("stockName"))
    peer_per, peer_pbr = _med(pp), _med(pb)
    e = ceps if ceps and ceps > 0 else eps
    m = []
    if e and e > 0 and peer_per:
        m.append({"k": "per", "label": "업종 PER", "v": e * peer_per,
                  "note": f"{'올해 예상' if e == ceps else '최근'} EPS {e:,.0f}원 × 같은 업종 PER 중앙값 {peer_per:.1f}배"})
    if bps and bps > 0 and peer_pbr:
        m.append({"k": "pbr", "label": "업종 PBR", "v": bps * peer_pbr,
                  "note": f"BPS {bps:,.0f}원 × 같은 업종 PBR 중앙값 {peer_pbr:.2f}배"})
    if e and e > 0 and bps and bps > 0:
        roe = e / bps
        m.append({"k": "srim", "label": "S-RIM", "v": bps * roe / 0.08,
                  "note": f"BPS {bps:,.0f}원 × ROE {roe * 100:.1f}% ÷ 요구수익률 8%"})
    if tgt:
        m.append({"k": "tgt", "label": "증권사 목표가", "v": tgt, "note": f"증권사 목표주가 평균 {tgt:,.0f}원"})
    fair = _med([x["v"] for x in m])
    return {"fair": round(fair) if fair else None, "methods": m, "eps": eps, "bps": bps, "cnsEps": ceps,
            "per": per, "pbr": pbr, "peerPer": peer_per, "peerPbr": peer_pbr, "peers": names[:6],
            "loss": bool(eps is not None and eps <= 0)}


def fair(symbol):
    def run():
        try:
            if symbol.endswith((".KS", ".KQ")):
                return _fair_kr(symbol[:6])
        except Exception:  # noqa: BLE001
            return None
        return None
    return cached(("fair", symbol), 3600 * 6, run)


# ───────── 네이버: 종목 뉴스·공시 (추천 근거용) ─────────
GOOD_WORDS = ("수주", "공급계약", "계약 체결", "계약체결", "흑자", "최대 실적", "사상 최대", "사상최대", "역대 최대",
              "서프라이즈", "상회", "호실적", "호조", "급증", "목표가 상향", "목표주가 상향", "상향", "자사주", "소각",
              "배당 확대", "증액", "신고가", "승인", "허가", "특허", "협약", "파트너십", "수출", "신제품", "출시",
              "수혜", "반등", "성장", "호재", "돌파", "선정", "기대감", "강세", "급등", "매수 의견", "실적 개선", "턴어라운드",
              "증가", "↑", "늘었")
BAD_WORDS = ("하향", "적자", "손실", "하회", "쇼크", "제재", "입찰제한", "참가자격 제한", "소송", "유상증자", "횡령",
             "배임", "리콜", "압수수색", "조사", "악재", "급락", "부진", "둔화", "우려", "철회", "취소", "불확실",
             "경고", "상장폐지", "감자", "전환사채", "리스크", "위기", "급감", "역성장", "약세", "투자주의", "투자경고",
             "가격제한폭 확대요건 도달(하락)", "불성실공시", "거래정지", "실적 감소", "매도 의견",
             "감소", "↓", "늦춰", "지연", "감익", "축소", "급제동", "뚝", "밀리", "뺏기", "못 피", "타격", "추락")


def _tone(title, body=""):
    # 제목 신호를 본문보다 2배로 본다. "A지만 B" 제목은 뒤쪽(B)이 핵심이다
    if "지만" in title:
        title = title.split("지만")[-1]
    g = 2 * sum(w in title for w in GOOD_WORDS) + sum(w in body for w in GOOD_WORDS)
    b = 2 * sum(w in title for w in BAD_WORDS) + sum(w in body for w in BAD_WORDS)
    return "good" if g > b else "bad" if b > g else "neutral"


def _news_items(raw):
    out = []
    for grp in raw or []:
        for it in grp.get("items", []) if isinstance(grp, dict) else []:
            title = html.unescape(it.get("titleFull") or it.get("title") or "").strip()
            body = html.unescape(it.get("body") or "").strip()
            dt = str(it.get("datetime") or "")
            out.append({
                "kind": "news", "title": title, "body": body[:160], "source": it.get("officeName") or "",
                "date": f"{dt[:4]}-{dt[4:6]}-{dt[6:8]}" if len(dt) >= 8 else "",
                "ts": dt[:12],
                "url": it.get("mobileNewsUrl") or "", "tone": _tone(title, body),
            })
    return out


def _stock_news(symbol):
    items = []
    if symbol.endswith((".KS", ".KQ")):
        code = symbol[:6]
        try:
            items += _news_items(get_json(f"https://m.stock.naver.com/api/news/stock/{code}?pageSize=15",
                                          "https://m.stock.naver.com/"))
        except Exception:  # noqa: BLE001
            pass
        try:
            for d in get_json(f"https://m.stock.naver.com/api/stock/{code}/disclosure?pageSize=10",
                              "https://m.stock.naver.com/") or []:
                title = html.unescape(d.get("title") or "")
                title = re.sub(r"^\S+\(주\)\s*|^\S+\s+(?=\()", "", title).strip() or title
                items.append({
                    "kind": "disclosure", "title": title, "body": "", "source": "공시",
                    "date": str(d.get("datetime") or "")[:10],
                    "ts": re.sub(r"\D", "", str(d.get("datetime") or ""))[:12],
                    "url": f"https://m.stock.naver.com/domestic/stock/{code}/disclosure/{d.get('disclosureId')}",
                    "tone": _tone(title),
                })
        except Exception:  # noqa: BLE001
            pass
    else:
        rc = _us_code(symbol.replace("-", "."))
        if rc:
            try:
                items += _news_items(get_json(f"https://api.stock.naver.com/news/stock/{rc}?pageSize=15"))
            except Exception:  # noqa: BLE001
                pass
    items.sort(key=lambda x: x["date"], reverse=True)
    return {"symbol": symbol, "items": items, "fetchedAt": int(time.time())}


def stock_news(symbol):
    return cached(("news", symbol), 180, lambda: _stock_news(symbol))  # 긴급 알림용으로 3분


def tm_news(symbol):
    """내일투자종목용: 최근 3일 뉴스·공시의 호재/악재 개수와 대표 제목"""
    def run():
        try:
            items = _stock_news(symbol)["items"]
        except Exception:  # noqa: BLE001
            return None
        cut = (dt.datetime.now(KST) - dt.timedelta(days=3)).strftime("%Y-%m-%d")
        # 종목 뉴스 목록에 섞여 오는 시장 전체 기사는 빼고, 제목에 종목 이름이 들어간 뉴스와 공시만 셈
        try:
            nm = re.sub(r"\s|\(주\)|우$", "", _integ(symbol[:6]).get("stockName") or "") if symbol.endswith((".KS", ".KQ")) else ""
        except Exception:  # noqa: BLE001
            nm = ""
        own = lambda x: x["kind"] == "disclosure" or not nm or nm in re.sub(r"\s", "", x["title"])  # noqa: E731
        rec = [x for x in items if x.get("date", "") >= cut and own(x)]
        # 전날 정규장 마감(평일 15:30) 뒤에 나온 공시·뉴스 = 밤사이·새벽 소식
        c = dt.datetime.now(KST).replace(hour=15, minute=30, second=0, microsecond=0)
        if c > dt.datetime.now(KST):
            c -= dt.timedelta(days=1)
        while c.weekday() >= 5:
            c -= dt.timedelta(days=1)
        oc = c.strftime("%Y%m%d%H%M")
        ov = [x for x in rec if x.get("ts", "") >= oc]
        good = [x for x in rec if x["tone"] == "good"]
        bad = [x for x in rec if x["tone"] == "bad"]
        pick = lambda L: sorted(L, key=lambda x: (x["kind"] == "disclosure", x["date"]), reverse=True)[:2]  # noqa: E731
        return {"n": len(rec), "g": len(good), "b": len(bad),
                "gd": sum(x["kind"] == "disclosure" for x in good), "bd": sum(x["kind"] == "disclosure" for x in bad),
                "good": [{"t": x["title"][:60], "k": x["kind"], "d": x["date"]} for x in pick(good)],
                "bad": [{"t": x["title"][:60], "k": x["kind"], "d": x["date"]} for x in pick(bad)],
                "ov": [{"t": x["title"][:60], "k": x["kind"], "tone": x["tone"], "ts": x.get("ts", "")} for x in
                       sorted(ov, key=lambda x: (x["tone"] != "neutral", x["kind"] == "disclosure", x.get("ts", "")), reverse=True)[:4]],
                "og": sum(x["tone"] == "good" for x in ov), "ob": sum(x["tone"] == "bad" for x in ov),
                "ogd": sum(x["tone"] == "good" and x["kind"] == "disclosure" for x in ov),
                "obd": sum(x["tone"] == "bad" and x["kind"] == "disclosure" for x in ov)}
    return cached(("tmnews", symbol), 600, run)


# ───────── 등락률 순위: 오늘 오른 이유 (최근 뉴스·공시에서 근거를 골라 요약) ─────────
RISE_CATS = [
    ("수주·공급계약", r"수주|공급계약|공급 계약|계약 체결|납품|판매계약"),
    ("실적 개선", r"흑자 ?전환|영업이익.{0,8}(증가|급증|개선)|순이익.{0,8}(증가|급증)|매출.{0,6}(증가|최대|성장)|호실적|어닝 ?서프|실적 개선|사상 최대"),
    ("인수·합병·지분 변화", r"인수|합병|M&A|지분 ?취득|최대주주|경영권|공개매수"),
    ("신약·임상·허가", r"임상|FDA|허가|신약|기술이전|기술수출|품목"),
    ("정책·정부 발표", r"정부|정책|규제|법안|지원책|예산|권고|대통령|국회|행정명령"),
    ("주주환원·증자", r"무상증자|자사주|배당|주주환원|액면분할"),
    ("신기술·신사업", r"개발|특허|양산|신제품|공개|상용화|진출|협약|MOU|파트너"),
    ("테마 동반 상승", r"테마|관련주|동반|수혜|급등주|일제히"),
]
RISE_UP = r"급등|상한가|강세|신고가|폭등|치솟|껑충|급상승|오름세|상승|뛰|들썩"
# 하락 이유용
FALL_CATS = [
    ("증자·주식 물량 부담", r"유상증자|전환사채|CB|BW|신주인수권|블록딜|대량 ?매도|오버행|보호예수|지분 ?매각"),
    ("실적 부진", r"적자|영업손실|어닝 ?쇼크|실적 ?부진|감소|하회|역성장|컨센서스 하회"),
    ("악재 공시·사건", r"거래정지|상장폐지|관리종목|횡령|배임|소송|압수수색|검찰|기소|제재|리콜|화재|사고|불성실"),
    ("수주·계약 차질", r"계약 ?해지|해지|취소|무산|지연|철회|중단"),
    ("임상·허가 실패", r"임상.{0,6}(실패|중단|미달)|허가 ?(거절|반려)|CRL"),
    ("정책·규제 우려", r"규제 ?(강화|우려)|관세|수출 ?(통제|제한)|제재|반덤핑|세무조사|조사 착수"),
    ("차익실현·고평가", r"차익 ?실현|고평가|과열|목표가 ?(하향|낮)|투자의견 ?하향|매도 ?의견"),
    ("테마 동반 하락", r"(테마|관련주|업종).{0,10}(약세|하락|급락)|동반 ?(하락|약세|급락)|일제히 (하락|급락|약세)|투심 ?악화"),
]
PX_NOISE = r"가격제한폭|확대요건|변동성 ?완화|VI ?발동|공매도 ?과열|단기과열|투자(주의|경고|위험)|시장경보|조회공시|현저한 ?시황변동|주가 ?급변"
FALL_DN = r"급락|하한가|약세|신저가|폭락|추락|하락|떨어|미끄러|곤두박질|(?<!우)뚝"


def _rise_why(code, name, down=False):
    items = []
    for suf in (".KS", ".KQ"):
        got = stock_news(code + suf)["items"]
        if got:
            items = got
            break
    today = dt.datetime.now(KST).date()
    scored = []
    for it in items:
        try:
            age = (today - dt.date.fromisoformat(it["date"][:10])).days
        except ValueError:
            age = 9
        if age > 4:
            continue
        text = it["title"] + " " + it.get("body", "")
        sc = (3 if age <= 1 else 1) + (3 if name and name in it["title"] else 1 if name and name in text else 0)
        same, other, CATS = (FALL_DN, RISE_UP, FALL_CATS) if down else (RISE_UP, r"급락|하락 전환|폭락|약세", RISE_CATS)
        sc += 2 if re.search(same, it["title"]) else 0
        sc += 2 if it["kind"] == "disclosure" else 0
        sc -= 3 if re.search(other, it["title"]) and not re.search(same, it["title"]) else 0
        cats = [c for c, rx in CATS if re.search(rx, it["title"])] or [c for c, rx in CATS if re.search(rx, text)]
        # 하락 이유: 제목에 하락·악재 신호가 있고 호재 낱말이 없어야 근거로 인정
        hit = bool(re.search(same, it["title"]) or [c for c, rx in CATS if re.search(rx, it["title"])])
        if down and re.search(RISE_UP + "|" + "|".join(GOOD_WORDS), it["title"]) and not re.search(FALL_DN, it["title"]):
            hit = False
        if re.search(PX_NOISE, it["title"]):
            hit, sc = False, sc - 5  # 가격이 움직인 '결과'로 나오는 자동 공시는 이유가 아님
        if down and not hit:
            cats, sc = [], sc - 5
        scored.append({**it, "score": sc + len(cats), "cats": cats, "age": age, "match": hit})
    scored.sort(key=lambda x: (-x["score"], x["age"]))
    top = scored[:4]
    cnt = {}
    for i, it in enumerate(top):
        for c in it["cats"]:
            cnt[c] = cnt.get(c, 0) + (3 - min(i, 2))
    cats = sorted(cnt, key=lambda c: -cnt[c])[:2]
    if down and not (top and top[0]["match"]):
        cats = []  # 하락 근거가 되는 기사가 없음 → 특별한 이유 없음
    return {"code": code, "name": name, "cats": cats, "items": top, "noReason": bool(down and not (top and top[0]["match"])),
            "fetchedAt": int(time.time())}


def rise_why(code, name, down=False):
    return cached(("rise_why", code, down), 300, lambda: _rise_why(code, name, down))


# ───────── 조정이유분석: 왜 내렸는지 + 일시적 조정인지 하락추세인지 (바닥다지기종목 화면의 종목찾기) ─────────
DW_WARN = r"투자경고|투자위험|투자주의|매매거래정지|단기과열|공매도 ?과열"
DW_OK = r"자기 ?(전환사채|신주인수권|사채|주식)|만기 ?전 ?취득|소각"  # 물량이 줄어드는 공시 → 악재 아님
DW_SUPPLY = r"추가상장|유상증자|전환청구|전환사채|신주인수권|주식매수선택권 ?행사|보호예수|의무보유|블록딜|대량 ?매도|처분"


def _index_daily(market):
    def load():
        n = dt.datetime.now(KST)
        a = (n - dt.timedelta(days=30)).strftime("%Y%m%d")
        r = get_json(f"https://api.stock.naver.com/chart/domestic/index/{market}/day?startDateTime={a}0000&endDateTime={n.strftime('%Y%m%d')}2359", "https://m.stock.naver.com/") or []
        return [[x["localDate"], x["closePrice"]] for x in r if x.get("closePrice")]
    return cached(("idxd", market), 120, load) or []


def _chg_on(b, day):
    """그 날짜의 전날 종가 대비 등락률(%)"""
    k = next((i for i, x in enumerate(b or []) if x[0] == day), 0)
    return (b[k][1] / b[k - 1][1] - 1) * 100 if k else None


def _dip_why(code):
    mk = {r["code"]: r for r in (cached(("kr_market_rows",), 60, _kr_market_rows) or {}).get("rows") or []}
    r = mk.get(code)
    bars = lambda c: cached(("uwd", c), 300, lambda: _uw_daily(c))  # noqa: E731
    b = bars(code)
    if not r or not b or len(b) < 6:
        return {"error": "시세 자료가 부족해 분석할 수 없습니다 (거래정지·신규상장 종목일 수 있습니다)"}
    name, c, v = r["name"], [x[1] for x in b], [x[2] for x in b]
    i = len(c) - 1
    d = (c[i] / c[i - 1] - 1) * 100
    w = c[-20:]
    hi = max(w)
    n = len(w) - 1 - max(k for k, x in enumerate(w) if x == hi)
    drop = (c[i] / hi - 1) * 100
    # 분석할 날: 오늘(마지막 거래일) 내렸으면 그날, 아니면 고점 뒤 가장 많이 내린 날
    ref = i
    if d >= 0 and n:
        ref = min(range(i - n + 1, i + 1), key=lambda k: c[k] / c[k - 1])
    day, rd = b[ref][0], (c[ref] / c[ref - 1] - 1) * 100
    out = {"code": code, "symbol": r["symbol"], "name": name, "market": r["market"], "close": c[i], "lastDay": b[i][0], "d": round(d, 2), "drop": round(drop, 1),
           "n": n, "hi": hi, "hiDay": b[i - n][0], "day": day, "rd": round(rd, 2), "h1": b[i][3], "l1": b[i][4], "fetchedAt": int(time.time())}
    out["down"] = rd < 0 and (d < 0 or drop <= -3)
    # ── 비교: 시장·업종
    ind = kr_ind_map()
    sec = ind.get(code)
    peers = sorted((x for x in mk.values() if x["code"] != code and sec and ind.get(x["code"]) == sec), key=lambda x: -(x["mcap"] or 0))[:10]
    with ThreadPoolExecutor(max_workers=8) as ex:
        fnews, fwhy, fflow, ffin = ex.submit(stock_news, r["symbol"]), ex.submit(rise_why, code, name, True), ex.submit(kr_flow, code), ex.submit(_bs_fin, code)
        pc = [x for x in ex.map(lambda x: _chg_on(bars(x["code"]), day), peers) if x is not None]

        def res(f, z):
            try:
                return f.result() or z
            except Exception:  # noqa: BLE001
                return z
        news, why, flow, (fin, finok) = res(fnews, {}), res(fwhy, {}), res(fflow, []), res(ffin, ({}, False))
    ix = _chg_on(_index_daily(r["market"]), day)
    sc = sorted(pc)[len(pc) // 2] if len(pc) >= 3 else None
    pdn = sum(x < 0 for x in pc)
    out.update(idx=round(ix, 2) if ix is not None else None, sec=sec, secChg=round(sc, 2) if sc is not None else None, secN=len(pc), secDn=pdn)
    # ── 이유 (근거가 확실한 순서)
    R = []
    today = dt.datetime.now(KST).date()

    def age(x):
        try:
            return (today - dt.date.fromisoformat(x["date"][:10])).days
        except ValueError:
            return 99
    items = news.get("items") or []
    # 회사 자체 악재: 제목에 종목 이름(앞 3글자)이 있는 뉴스·공시만. 급등 경고(거래정지 예고 등)와 자기 사채 취득은 악재가 아니라 뺌
    own = []
    for x in why.get("items") or []:
        ti = x["title"]
        if not x.get("match") or re.search(DW_WARN + "|" + DW_OK, ti) or (x["kind"] != "disclosure" and name[:3] not in ti):
            continue
        cs = [k for k, rx in FALL_CATS if re.search(rx, ti)]
        if re.search(r"(주식|지분).{0,6}(매도|처분|매각)", ti):
            cs.insert(0, "증자·주식 물량 부담")
        own.append({**x, "cats": cs})
    for x in own[:2]:
        R.append({"k": "news", "t": (x["cats"] or ["하락 기사"])[0], "w": x["title"], "url": x.get("url"), "date": x["date"][5:], "src": x.get("source")})
    seen = {x["title"] for x in own}
    sup = next((x for x in items if x["kind"] == "disclosure" and age(x) <= 7 and x["title"] not in seen and re.search(DW_SUPPLY, x["title"]) and not re.search(DW_OK, x["title"])), None)
    if sup:
        R.append({"k": "supply", "t": "주식 물량 부담", "w": sup["title"] + " — 새로 풀리는 주식이 매물이 될 수 있음", "url": sup.get("url"), "date": sup["date"][5:], "src": "공시"})
    warn = next((x for x in items if x["kind"] == "disclosure" and age(x) <= 7 and re.search(DW_WARN, x["title"])), None)
    if warn:
        R.append({"k": "warn", "t": "거래소 시장경보", "w": warn["title"] + " — 단기 급등 종목에 붙는 경고로 매수세가 줄어들 수 있음", "url": warn.get("url"), "date": warn["date"][5:], "src": "공시"})
    if ix is not None and ix <= -.7:
        R.append({"k": "market", "t": "시장 전체 하락", "w": f"{'코스닥' if r['market'] == 'KOSDAQ' else '코스피'} 지수가 같은 날 {-ix:.2f}% 내림"})
    if sc is not None and sc <= -1 and pdn >= len(pc) * .6:
        R.append({"k": "sector", "t": "업종 동반 하락", "w": f"{sec} 업종 큰 종목 {len(pc)}개 중 {pdn}개가 내림 (보통 {-sc:.1f}% 하락)"})
    fl = next((x for x in flow if x.get("date") == day), None)
    tv = c[ref] * v[ref] / 1e8
    if fl and tv:
        eok = {k: fl[k] * fl["close"] / 1e8 for k in ("frgn", "organ", "indiv")}
        out["flow"] = {k: round(x, 1) for k, x in eok.items()}
        S = [(nm, eok[k]) for k, nm in (("frgn", "외국인"), ("organ", "기관")) if eok[k] < 0 and -eok[k] >= max(1, tv * .03)]
        if S:
            R.append({"k": "flow", "t": "·".join(x[0] for x in S) + " 매도", "w": " · ".join(f"{a} {x:,.0f}억" if abs(x) >= 10 else f"{a} {x:,.1f}억" for a, x in S) + f" 순매도 (그날 거래대금 {tv:,.0f}억의 {-sum(x for _, x in S) / tv * 100:.0f}%)"})
    if ref >= 20:
        pre = (max(c[max(0, ref - 5):ref]) / c[max(0, ref - 20)] - 1) * 100
        if pre >= 25:
            R.append({"k": "profit", "t": "급등 뒤 차익실현", "w": f"내리기 전 약 한 달 동안 {pre:.0f}% 올라 이익을 챙기려는 매물이 나오기 쉬운 자리 (가격 흐름으로 추정)"})
    out["reasons"] = R
    # ── 거래량
    av = sum(v[max(0, ref - 5):ref]) / max(1, min(5, ref))
    vr = v[ref] / av if av else None
    live = _krx_open_now() and b[ref][0] == dt.datetime.now(KST).strftime("%Y%m%d")
    out["vr"] = None if live or vr is None else round(vr, 2)
    # ── 실적
    a, p, s, sp = fin.get("opNow"), fin.get("opPrev"), fin.get("salesNow"), fin.get("salesPrev")
    op4 = fin.get("op4")
    grade = ("none" if op4 is None or a is None else "good" if finok else "bad" if op4 <= 0 or a <= 0 or (p and p > 0 and a < p * .7) else "mid")
    out["fin"] = {"grade": grade, "op4": op4, "opNow": a, "opPrev": p, "salesNow": s, "salesPrev": sp, "roe": fin.get("roe"), "debt": fin.get("debt")}
    # ── 추세 점검 → 판정
    if i < 80:
        out.update(verdict="short", checks=[])
        return out
    m20, m60, mp = sum(w) / 20, sum(c[-60:]) / 60, sum(c[i - 79:i - 19]) / 60
    serious = [x for x in own if set(x["cats"]) & {"증자·주식 물량 부담", "실적 부진", "악재 공시·사건", "수주·계약 차질", "임상·허가 실패"}]
    out["checks"] = [
        {"ok": m60 > mp, "t": "60일 평균선이 오르는 중" if m60 > mp else "60일 평균선이 내려가는 중"},
        {"ok": m20 > m60, "t": "20일선이 60일선 위" if m20 > m60 else "20일선이 60일선 아래"},
        {"ok": c[i] >= m60 * .97, "t": f"주가가 60일선보다 {abs(c[i] / m60 - 1) * 100:.1f}% {'위' if c[i] >= m60 else '아래'}"},
        {"ok": None if grade == "none" else grade == "good", "t": {"good": "실적 좋음", "mid": "실적은 흑자지만 크게 늘지 않음", "bad": "실적 부진", "none": "실적 자료 없음"}[grade]},
        {"ok": not serious, "t": "회사 자체의 큰 악재 뉴스 없음" if not serious else "회사 자체 악재 뉴스 있음"},
        *([{"ok": out["vr"] < 1.5, "t": f"내린 날 거래량이 직전 5일 평균의 {out['vr']:.1f}배" + ("" if out["vr"] < 1.5 else " (매물이 많이 나옴)")}] if out["vr"] is not None else [])]
    up = m60 > mp and m20 > m60 and c[i] >= m60 * .97
    out.update(m20=round(m20), m60=round(m60), trend="up" if up else "down" if m20 < m60 and c[i] < m60 else "mid")
    out["verdict"] = ("down" if out["trend"] == "down" else "mid" if out["trend"] == "mid" or serious else "temp" if grade == "good" else "tempx")
    return out


def dip_why(code):
    return cached(("dip_why", code), 120, lambda: _dip_why(code)) or {"error": "분석 자료를 불러오지 못했습니다"}


def _next_check(r, b, now):
    """시작가보다 5% 이상 내려 마감한 날의 다음 장 점검. st: wait(다음 장 대기) / up(전날 고가 위 = 조정 끝 신호) / mid / low(전날 저가 아래 = 더 조정).
    과거 1년여 상승 추세 종목 4,704번: 다음날 전날 고가를 넘은 797번은 5일 안에 2% 넘게 더 내린 비율이 30%(전체 67%). 다만 그때 사서 그날 이익은 46% → 매수 신호로 쓰지 않음"""
    if not r or not r.get("price") or not b or len(b) < 21:
        return None
    today, td = now.strftime("%Y%m%d"), r.get("tday") or b[-1][0]
    k, live = len(b) - 1, td > b[-1][0]
    if b[-1][0] == today and now.hour * 60 + now.minute < 940:   # 오늘 장이 끝나기 전이면 전날이 기준
        k, live = k - 1, True
    day, c, _, h, l, o = b[k]
    if not o or not h or not l or c > o * .95 or c > max(x[1] for x in b[k - 19:k + 1]) * .97:
        return None
    p = r["price"]
    return {"day": day, "h": h, "l": l, "st": "wait" if not live else "up" if p > h else "low" if p < l else "mid"}


def dip_states(codes):
    """우상향관리종목의 '일시적조정상태' 버튼용. 조정이유분석과 같은 판정을 써서 버튼과 팝업 내용이 어긋나지 않게 함"""
    mk = {r["code"]: r for r in (cached(("kr_market_rows",), 60, _kr_market_rows) or {}).get("rows") or []}

    def one(c):
        try:
            p = _from_open(mk.get(c), c)
        except Exception:  # noqa: BLE001
            p = {}
        try:
            o = dip_why(c)
        except Exception:  # noqa: BLE001
            o = {"error": "x"}
        if o.get("error"):
            return c, {"temp": False, **p} if p else None
        # 하루 살짝 내린 것은 빼고, 최근 고점보다 3% 이상 내려온 경우만
        return c, {**p, "temp": bool(o["down"] and o["drop"] <= -3 and o["verdict"] in ("temp", "tempx")), "verdict": o["verdict"], "drop": o["drop"], "n": o["n"], "d": o["d"],
                   "nx": _next_check(mk.get(c), cached(("uwd", c), 300, lambda: _uw_daily(c)), dt.datetime.now(KST)) if o["verdict"] in ("temp", "tempx") else None}
    with ThreadPoolExecutor(max_workers=5) as ex:
        return {"rows": {c: v for c, v in ex.map(one, codes) if v}}


# ───────── 기업 개요 3줄 (관심종목 호재·악재 팝업용) ─────────
def _kr_brief(code):
    url = f"https://navercomp.wisereport.co.kr/v2/company/c1010001.aspx?cmp_cd={code}"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=12) as r:
            raw = r.read()
    except Exception:  # noqa: BLE001
        return {"code": code, "summary": [], "wics": None, "sector": None}
    try:
        text = raw.decode("cp949")
    except UnicodeDecodeError:
        text = raw.decode("utf-8", "ignore")
    i = text.find('id="cmp_comment"')
    if i < 0:
        i = text.find("cmp_comment")
    block = text[i:i + 4000] if i >= 0 else ""
    lines = [re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", m))).strip()
             for m in re.findall(r'<li class="dot_cmp"[^>]*>(.*?)</li>', block, re.S)]
    wics = re.search(r"WICS\s*:\s*([^<]+)<", text)
    sec = re.search(r"(?:KOSPI|KOSDAQ)\s*:\s*(?:코스피|코스닥)?\s*([^<]+)<", text)
    return {"code": code, "summary": [x for x in lines if x][:3],
            "wics": html.unescape(wics.group(1)).strip() if wics else None,
            "sector": html.unescape(sec.group(1)).strip() if sec else None}


def kr_brief(code):
    return cached(("kr_brief2", code), 86400, lambda: _kr_brief(code))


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


# ───────── 네이버: 국내 업종별 등락 ─────────
# 주요 테마: (표시 이름, 네이버 테마 번호들). 여러 개면 종목 수로 가중 평균한다
KR_THEMES = [("바이오", (241, 172)), ("방산", (144,)), ("조선", (30,)), ("자동차", (159,)),
             ("전력", (123,)), ("로봇", (505,)), ("2차전지", (64,)), ("원자력", (205,)),
             ("해운", (36,)), ("반도체 소재·부품", (14,))]
# 네이버 "업종"에서 가져오는 주요 테마: (표시 이름, 네이버 업종 번호들)
KR_THEMES_IND = [("반도체", (278,)), ("소프트웨어", (287,)), ("가스유틸리티", (312,))]


def _grp(g):
    return {
        "no": g.get("no"), "name": g.get("name"), "chg": num(g.get("changeRate")),
        "count": g.get("totalCount") or 0, "rise": g.get("riseCount") or 0,
        "fall": g.get("fallCount") or 0, "steady": g.get("steadyCount") or 0,
    }


def _kr_themes(ind_rows=()):
    by_no = {}
    for page in (1, 2, 3):
        try:
            d = get_json(f"https://m.stock.naver.com/api/stocks/theme?page={page}&pageSize=100",
                         "https://m.stock.naver.com/")
        except Exception:  # noqa: BLE001
            break
        for g in d.get("groups", []):
            by_no[g.get("no")] = _grp(g)
        if page * 100 >= (d.get("totalCount") or 0):
            break
    ind_by_no = {g["no"]: g for g in ind_rows}
    out = []
    srcs = [(name, nos, by_no) for name, nos in KR_THEMES] + [(name, nos, ind_by_no) for name, nos in KR_THEMES_IND]
    for name, nos, pool in srcs:
        gs = [pool[n] for n in nos if n in pool]
        cnt = sum(g["count"] for g in gs)
        if not gs or not cnt:
            continue
        out.append({
            "name": name, "chg": round(sum(g["chg"] * g["count"] for g in gs) / cnt, 2), "count": cnt,
            "rise": sum(g["rise"] for g in gs), "fall": sum(g["fall"] for g in gs),
            "steady": sum(g["steady"] for g in gs), "src": " + ".join(g["name"] for g in gs),
        })
    out.sort(key=lambda r: r["chg"], reverse=True)
    return out


def _kr_industry():
    d = get_json("https://m.stock.naver.com/api/stocks/industry?page=1&pageSize=100", "https://m.stock.naver.com/")
    rows = [_grp(g) for g in d.get("groups", []) if g.get("name")]
    rows.sort(key=lambda r: r["chg"], reverse=True)
    return {"rows": rows, "themes": _kr_themes(rows), "status": d.get("marketStatus"), "fetchedAt": int(time.time())}


def kr_industry():
    return cached(("kr_industry",), 300, _kr_industry)


# 업종 이름이 길거나 찾기 어려운 것 → 짧은 표시 이름
IND_ALIAS = {"반도체와반도체장비": "반도체"}
# 거래량 그래프의 주요 테마 = '국내 업종별 등락' 주요 테마와 같은 목록 (KR_THEMES + KR_THEMES_IND)
def _vol_pinned():
    return [(n, "theme", nos) for n, nos in KR_THEMES] + [(n, "industry", nos) for n, nos in KR_THEMES_IND]


def _kr_theme_groups():
    out = []
    for page in (1, 2, 3, 4):
        try:
            d = get_json(f"https://m.stock.naver.com/api/stocks/theme?page={page}&pageSize=100",
                         "https://m.stock.naver.com/")
        except Exception:  # noqa: BLE001
            break
        out += [_grp(g) for g in d.get("groups", []) if g.get("name")]
        if page * 100 >= (d.get("totalCount") or 0):
            break
    return out


def _group_members(kind, no, per):
    """업종/테마 구성 종목 중 거래대금 상위 per종목 (100종목 넘는 그룹은 다음 쪽까지 읽어 대형주가 빠지지 않게)"""
    rows = []
    for page in (1, 2, 3):
        try:
            d = get_json(f"https://m.stock.naver.com/api/stocks/{kind}/{no}?page={page}&pageSize=100",
                         "https://m.stock.naver.com/")
        except Exception:  # noqa: BLE001
            break
        rows += [s for s in d.get("stocks", []) if s.get("stockEndType") == "stock"]
        if page * 100 >= (d.get("totalCount") or 0):
            break
    rows.sort(key=lambda s: num(s.get("accumulatedTradingValue")), reverse=True)
    return [{"code": s["itemCode"], "name": s.get("stockName"), "vol": num(s.get("accumulatedTradingVolume")),
             "tv": num(s.get("accumulatedTradingValue")),
             "date": str(s.get("localTradedAt") or "")[:10].replace("-", "")} for s in rows[:per]]


def _vol_rows(groups, lists):
    """groups: [{no, name, chg, count}], lists: 그룹별 대표 종목 → 거래량 등락 행 (오늘 거래량 합 vs 전일 거래량 합)"""
    codes = sorted({m["code"] for ms in lists for m in ms})
    flows = dict(zip(codes, _pool.map(kr_flow, codes)))
    out = []
    for g, ms in zip(groups, lists):
        today = prev = 0.0
        used = []
        for m in ms:
            f = flows.get(m["code"]) or []
            p = next((r["volume"] for r in f if r["date"] and m["date"] and r["date"] < m["date"]), None)
            if not p or not m["vol"]:
                continue
            today += m["vol"]
            prev += p
            used.append(m["name"])
        if not prev:
            continue
        out.append({"no": g["no"], "name": IND_ALIAS.get(g["name"], g["name"]), "chg": round((today / prev - 1) * 100, 1),
                    "vol": today, "prev": prev, "priceChg": g.get("chg"), "count": g.get("count"), "stocks": used})
    return out


def _kr_industry_volume(kind="industry", per=5):
    """업종(테마)별 거래량 등락: 그룹마다 거래대금 상위 per종목의 오늘 거래량 합 vs 전일 거래량 합"""
    groups = kr_industry()["rows"] if kind == "industry" else _kr_theme_groups()
    out = _vol_rows(groups, list(_pool.map(lambda g: _group_members(kind, g["no"], per), groups)))
    out.sort(key=lambda r: r["chg"], reverse=True)
    if not out:
        return {"error": "업종별 거래량을 불러오지 못했습니다"}
    return {"kind": kind, "rows": out, "per": per, "status": kr_industry().get("status"), "fetchedAt": int(time.time())}


def _kr_pinned_volume(per=5):
    ind = kr_industry()
    price = {t["name"]: t for t in ind.get("themes", [])}
    specs = _vol_pinned()
    jobs = [(kind, no) for _, kind, nos in specs for no in nos]
    got = dict(zip(jobs, _pool.map(lambda j: _group_members(j[0], j[1], per), jobs)))
    groups, lists = [], []
    for name, kind, nos in specs:
        seen, ms = set(), []
        for no in nos:  # 번호가 여러 개면 합쳐서 거래대금 상위 per종목
            for m in got.get((kind, no)) or []:
                if m["code"] not in seen:
                    seen.add(m["code"])
                    ms.append(m)
        ms.sort(key=lambda m: m["tv"], reverse=True)
        p = price.get(name) or {}
        groups.append({"no": nos[0], "name": name, "chg": p.get("chg"), "count": p.get("count"), "pinKind": kind})
        lists.append(ms[:per])
    rows = _vol_rows(groups, lists)
    kinds = {g["name"]: g["pinKind"] for g in groups}
    for r in rows:
        r["pinKind"] = kinds.get(r["name"])
    rows.sort(key=lambda r: r["chg"], reverse=True)
    return rows


def kr_industry_volume(kind="industry"):
    kind = "theme" if kind == "theme" else "industry"
    d = cached(("kr_industry_volume", kind), 300, lambda: _kr_industry_volume(kind))
    if isinstance(d, dict) and not d.get("error"):
        d = {**d, "pinned": cached(("kr_pinned_volume",), 300, _kr_pinned_volume) or []}
    return d


# ───────── Yahoo: 간밤 미국 시장 레이더 (지수·기술주·섹터·매크로) ─────────
US_NIGHT = {
    "index": [("^GSPC", "S&P 500"), ("^IXIC", "나스닥"), ("^DJI", "다우"), ("^SOX", "필라델피아 반도체"),
              ("^RUT", "러셀 2000"), ("^VIX", "VIX 공포지수")],
    "tech": [("NVDA", "엔비디아"), ("AAPL", "애플"), ("MSFT", "마이크로소프트"), ("GOOGL", "알파벳"),
             ("AMZN", "아마존"), ("META", "메타"), ("TSLA", "테슬라"), ("AVGO", "브로드컴"),
             ("TSM", "TSMC"), ("AMD", "AMD"), ("MU", "마이크론"), ("PLTR", "팔란티어")],
    "sector": [("XLK", "기술"), ("XLC", "커뮤니케이션"), ("XLY", "경기소비재"), ("XLF", "금융"),
               ("XLV", "헬스케어"), ("XLI", "산업재"), ("XLE", "에너지"), ("XLB", "소재"),
               ("XLP", "필수소비재"), ("XLU", "유틸리티"), ("XLRE", "부동산")],
    "macro": [("^TNX", "미 10년물 금리"), ("KRW=X", "원/달러 환율"), ("DX-Y.NYB", "달러 인덱스"),
              ("CL=F", "WTI 유가"), ("GC=F", "금"), ("BTC-USD", "비트코인")],
    # 보유종목 매도 알림용 선행지표 (교육자료: 나스닥 선물·유럽 증시)
    "lead": [("NQ=F", "나스닥 선물"), ("YM=F", "다우 선물"), ("ES=F", "S&P500 선물"), ("^GDAXI", "독일 DAX"), ("^FTSE", "영국 FTSE")],
    # 내일투자종목 아침 판단용: 아시아·유럽 지수
    "world": [("^N225", "일본 니케이"), ("^HSI", "홍콩 항셍"), ("000001.SS", "중국 상해"), ("^TWII", "대만 가권"),
              ("^STOXX50E", "유로스톡스50")],
    # 쉽게 보는 시장: 미국 테마 섹터 (대표 ETF·종목 평균 등락)
    "theme": [("XLU", "유틸리티 ETF"), ("GRID", "스마트그리드 ETF"), ("GEV", "GE버노바"), ("VRT", "버티브"),
              ("AIQ", "AI ETF"), ("PLTR", "팔란티어"), ("ORCL", "오라클"),
              ("URA", "우라늄 ETF"), ("NLR", "원전 ETF"), ("CCJ", "카메코"), ("OKLO", "오클로"), ("SMR", "뉴스케일"),
              ("XPH", "제약 ETF"), ("LLY", "일라이릴리"), ("PFE", "화이자"), ("XBI", "바이오 ETF"),
              ("LIT", "2차전지 ETF"), ("ALB", "앨버말"), ("QS", "퀀텀스케이프")],
}


def _us_quote(sym):
    try:
        raw = get_yahoo("/v8/finance/chart/"
                       + urllib.parse.quote(sym) + "?range=1d&interval=1d")
        meta = raw["chart"]["result"][0].get("meta", {})
    except Exception:  # noqa: BLE001
        return None
    # range=1d 의 chartPreviousClose = 직전 거래일 종가 (24시간 거래되는 환율·코인도 야후 기준과 일치)
    price = meta.get("regularMarketPrice")
    prev = meta.get("chartPreviousClose") or meta.get("previousClose")
    if not price or not prev:
        return None
    reg = (meta.get("currentTradingPeriod") or {}).get("regular") or {}
    now = time.time()
    return {
        "price": price, "prev": prev, "chg": price / prev - 1 if prev else 0,
        "time": meta.get("regularMarketTime"),
        "open": bool(reg.get("start") and reg["start"] <= now < reg.get("end", 0)),
    }


def _lithium():
    """탄산리튬 가격 (CNY/톤, Trading Economics 공개 페이지) — 2차전지 참고용. 일·월·연 변동률과 2017년 이후 최고·최저"""
    try:
        req = urllib.request.Request("https://tradingeconomics.com/commodity/lithium",
                                     headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36"})
        with urllib.request.urlopen(req, timeout=15) as r:
            s = r.read().decode("utf-8", "replace")
    except Exception:  # noqa: BLE001
        return None
    m = re.search(r"Lithium [a-z ]{2,40}?(?:to|at) ([\d,.]+) CNY/T on ([A-Za-z]+ \d+, \d{4})"
                  r"(?:, (up|down) ([\d.]+)% from the previous day)?", s)
    if not m:
        return None
    price = float(m.group(1).replace(",", ""))
    day = float(m.group(4)) * (-1 if m.group(3) == "down" else 1) if m.group(4) else 0.0
    mm = re.search(r"past month, Lithium(?:&#39;|')s price has (risen|fallen|increased|decreased) ([\d.]+)%", s)
    yy = re.search(r"(up|down) ([\d.]+)% compared to the same time last year", s)
    hl = re.search(r"([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+2017 - \d{4}\s+CNY/T", re.sub(r"<[^>]+>", " ", s))
    sg = lambda w: -1 if w in ("fallen", "decreased", "down") else 1
    fx = _us_quote("CNY=X")  # 달러/위안 → 달러 환산
    return {"price": price, "usd": round(price / fx["price"]) if fx else None, "day": day, "date": m.group(2),
            "month": float(mm.group(2)) * sg(mm.group(1)) if mm else None,
            "year": float(yy.group(2)) * sg(yy.group(1)) if yy else None,
            "high": float(hl.group(3)) if hl else None, "low": float(hl.group(4)) if hl else None,
            "unit": "CNY/T", "source": "Trading Economics"}


def _us_night():
    out = {}
    out["lithium"] = cached(("lithium",), 1800, _lithium)  # 30분
    for grp, items in US_NIGHT.items():
        quotes = list(_pool.map(lambda x: _us_quote(x[0]), items))
        out[grp] = [{"symbol": s, "name": n, **q} for (s, n), q in zip(items, quotes) if q]
    ref = next((x for x in out["index"] if x["symbol"] == "^GSPC"), None)
    out["marketTime"] = ref and ref["time"]
    out["open"] = bool(ref and ref["open"])
    out["fetchedAt"] = int(time.time())
    if len(out["index"]) < 4 or len(out["macro"]) < 4:
        return None  # 연결 실패: 저장하지 않음
    out["lithium"] = out["lithium"] or (_keep.get("us_night") or {}).get("lithium")
    return keep("us_night", out)


# ───────── 미국 연장 거래(프리·애프터·주간거래) 실시간: 지수는 연장 거래가 없어 대표 ETF로 대신 ─────────
# 나스닥 → QQQ, 필라델피아 반도체 → SOXX, S&P500 → SPY. 등락률은 직전 정규장 종가 대비
US_EXT = [("QQQ.O", "^IXIC", "나스닥(QQQ)"), ("SOXX.O", "^SOX", "필라델피아 반도체(SOXX)"), ("SPY", "^GSPC", "S&P500(SPY)"), ("DIA", "^DJI", "다우(DIA)"),
          ("SKHY.O", "SKHY", "SK하이닉스 ADR(SKHY)")]  # SK하이닉스 미국 상장 ADR
_US_SES = {"PRE_MARKET": "프리마켓", "AFTER_MARKET": "애프터마켓", "DAY_MARKET": "주간거래", "DAYTIME_MARKET": "주간거래"}


def _signed(v, cmp):
    v = num(v)
    if v is None:
        return None
    return -abs(v) if (cmp or {}).get("name") in ("FALLING", "LOWER_LIMIT") else abs(v)


def _us_ext():
    out = {}
    codes = [c for c, _, _ in US_EXT]
    try:
        d = get_json("https://polling.finance.naver.com/api/realtime/worldstock/stock/" + ",".join(codes))
        rows = {x.get("reutersCode"): x for x in (d or {}).get("datas", [])}
    except Exception:  # noqa: BLE001
        rows = {}
    for code, idx, name in US_EXT:
        x = rows.get(code)
        if not x and code == "SPY":
            x = rows.get("SPY.K")
        if not x:
            continue
        o = x.get("overMarketPriceInfo") or {}
        ses = o.get("tradingSessionType")
        out[idx] = {
            "etf": code.split(".")[0], "name": name, "price": num(x.get("closePrice")),
            "regOpen": x.get("marketStatus") == "OPEN",
            "reg": _signed(x.get("fluctuationsRatio"), x.get("compareToPreviousPrice")),
            "ext": _signed(o.get("fluctuationsRatio"), o.get("compareToPreviousPrice")) if o.get("overPrice") else None,
            "extPrice": num(o.get("overPrice")), "ses": _US_SES.get(ses, ses or ""),
            "extOpen": o.get("overMarketStatus") == "OPEN", "time": o.get("localTradedAt") or x.get("localTradedAt"),
        }
    try:   # 다우 정규장은 ETF 대신 실제 지수로
        x = get_json("https://polling.finance.naver.com/api/realtime/worldstock/index/.DJI")["datas"][0]
        if num(x.get("closePrice")):
            out["^DJI"] = {**out.get("^DJI", {"ext": None, "extOpen": False, "ses": ""}), "index": num(x["closePrice"]),
                           "reg": _signed(x.get("fluctuationsRatio"), x.get("compareToPreviousPrice")), "regOpen": x.get("marketStatus") == "OPEN"}
    except Exception:  # noqa: BLE001
        pass
    return {"rows": out, "fetchedAt": int(time.time())}


def us_ext():
    return cached(("us_ext",), 20, _us_ext)


def us_night():
    r = cached(("us_night",), 60, _us_night)  # 선행지표: 1분
    if r is None and _keep.get("us_night"):
        r = {**_keep["us_night"], "open": False, "stale": True}
    return r or {"error": "미국 지표를 불러오지 못했습니다"}


# ───────── 주요 일정·발표 결과 (미국·한국 경제지표, 금리 결정, 미국 대형주 실적) ─────────
TE = "https://tradingeconomics.com/"
# (페이지, 행 제목, 이름, 나라, 해석 종류)
ECON = [
    ("united-states/interest-rate", r"Interest Rate Decision", "미국 기준금리 결정(FOMC)", "US", "rate"),
    ("united-states/inflation-cpi", r"Inflation Rate YoY", "미국 소비자물가(CPI)", "US", "infl"),
    ("united-states/core-inflation-rate", r"Core Inflation Rate YoY", "미국 근원 소비자물가", "US", "infl"),
    ("united-states/producer-price-inflation-mom", r"^PPI MoM", "미국 생산자물가(PPI, 전월비)", "US", "infl"),
    ("united-states/core-pce-price-index-annual-change", r"Core PCE", "미국 근원 PCE 물가", "US", "infl"),
    ("united-states/unemployment-rate", r"Unemployment Rate", "미국 실업률", "US", "unemp"),
    ("united-states/non-farm-payrolls", r"Non Farm Payrolls", "미국 비농업 신규고용", "US", "job"),
    ("united-states/jobless-claims", r"Initial Jobless Claims", "미국 신규 실업수당 청구", "US", "unemp"),
    ("united-states/gdp-growth", r"QoQ", "미국 GDP 성장률", "US", "grow"),
    ("united-states/retail-sales", r"Retail Sales MoM", "미국 소매판매(전월비)", "US", "grow"),
    ("united-states/business-confidence", r"ISM Manufacturing PMI", "미국 ISM 제조업지수", "US", "grow"),
    ("south-korea/interest-rate", r"Interest Rate Decision", "한국은행 기준금리 결정", "KR", "rate"),
    ("south-korea/inflation-cpi", r"Inflation Rate YoY", "한국 소비자물가", "KR", "infl"),
    ("south-korea/gdp-growth", r"QoQ", "한국 GDP 성장률", "KR", "grow"),
    ("japan/interest-rate", r"Interest Rate Decision", "일본은행 기준금리 결정", "JP", "boj"),
]
_ev_pool = ThreadPoolExecutor(max_workers=3)
_ev_next = {}  # 페이지별 다음에 다시 읽을 시각


def _strip(h):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", h))).strip()


def _econ_page(item):
    """지표 페이지의 일정표 → [{id, ts, name, ref, actual, prev, cons}]. 평소 6시간, 발표 직후엔 2분마다 다시 읽음"""
    path, pat, name, ctry, kind = item
    now, old = time.time(), _keep.get("ev:" + path) or []
    if now < _ev_next.get(path, 0):
        return old
    _ev_next[path] = now + 300
    try:
        page = get_text(TE + path, 20)
    except Exception:  # noqa: BLE001
        return old
    rows = []
    for rid, body in re.findall(r"(?s)<tr data-id=\"(\d+)\" class='an-estimate-row'[^>]*>(.*?)</tr>", page):
        td = [_strip(x) for x in re.findall(r"(?s)<td[^>]*>(.*?)</td>", body)]
        if len(td) < 7 or not re.search(pat, td[2]):
            continue
        try:
            t = dt.datetime.strptime(td[0] + " " + td[1], "%Y-%m-%d %I:%M %p").replace(tzinfo=dt.timezone.utc).timestamp()
        except ValueError:
            continue
        rows.append({"id": "te" + rid, "ts": int(t), "name": name, "ref": td[3], "country": ctry, "kind": kind,
                     "actual": td[4], "prev": td[5], "cons": td[6]})
    if not rows:
        return old
    waiting = any(r["ts"] <= now < r["ts"] + 6 * 3600 and not r["actual"] for r in rows)
    due = min([r["ts"] for r in rows if r["ts"] > now], default=now + 21600)
    _ev_next[path] = now + 110 if waiting else min(now + 21600, due + 20)
    return rows if rows == old else keep("ev:" + path, rows)


def _et(y, m, d, hh, mm):
    """미국 동부시간 → epoch (서머타임: 3월 둘째 일요일 ~ 11월 첫째 일요일)"""
    a = dt.date(y, 3, 8)
    a += dt.timedelta(days=(6 - a.weekday()) % 7)
    b = dt.date(y, 11, 1)
    b += dt.timedelta(days=(6 - b.weekday()) % 7)
    off = -4 if a <= dt.date(y, m, d) < b else -5
    return int(dt.datetime(y, m, d, hh, mm, tzinfo=dt.timezone(dt.timedelta(hours=off))).timestamp())


def _mcap(t):
    m = re.match(r"\$([\d.]+)([MBT])", t)
    return float(m.group(1)) * {"M": 1e6, "B": 1e9, "T": 1e12}[m.group(2)] if m else 0


def _earnings():
    """미국 대형주 실적 발표 일정·결과 (시가총액 1천억 달러 이상 + 화면에서 쓰는 주요 종목)"""
    try:
        page = get_text(TE + "united-states/earnings", 20)
    except Exception:  # noqa: BLE001
        return None
    ko = {s: n for g in ("tech", "theme") for s, n in US_NIGHT[g]}
    ko.update({"ADBE": "어도비", "COST": "코스트코", "NFLX": "넷플릭스", "INTC": "인텔", "QCOM": "퀄컴", "ASML": "ASML", "JPM": "JP모건",
               "NKE": "나이키", "FDX": "페덱스", "CRM": "세일즈포스", "AMAT": "어플라이드머티리얼즈", "LRCX": "램리서치", "SNPS": "시놉시스"})
    today, day, out = dt.datetime.now(dt.timezone.utc).date(), None, []
    for tr in re.findall(r"(?s)<tr[^>]*>.*?</tr>", page):
        h = re.match(r"(?:Mon|Tues|Wednes|Thurs|Fri|Satur|Sun)day (\w{3})\w* (\d+)", _strip(tr))
        if h:
            mon = "JanFebMarAprMayJunJulAugSepOctNovDec".find(h.group(1)) // 3 + 1
            day = min((dt.date(y, mon, int(h.group(2))) for y in (today.year - 1, today.year, today.year + 1)
                       if mon and not (mon == 2 and h.group(2) == "29" and y % 4)), key=lambda x: abs((x - today).days), default=None)
            continue
        sym = re.search(r"data-symbol='([\w.\-]+):US'", tr)
        td = [_strip(x) for x in re.findall(r"(?s)<td[^>]*>(.*?)</td>", tr)]
        if not sym or not day or len(td) < 11:
            continue
        t = sym.group(1)
        if _mcap(td[8]) < 1e11 and t not in ko:
            continue
        am = td[10] == "AM"
        nm = ko.get(t) or re.sub(r"\s+\S+:US$", "", td[1])
        out.append({"id": f"er{t}{day}", "ts": _et(day.year, day.month, day.day, 8 if am else 16, 0 if am else 5), "name": f"{nm} 실적 발표",
                    "ref": "장 시작 전" if am else "장 마감 후", "country": "US", "kind": "eps", "sym": t,
                    "actual": td[2], "cons": td[3], "prev": td[4]})
    return out or None


def _talks():
    """연준 의장 연설·FOMC 의사록 등 (Forex Factory 이번 주 일정, 중요도 높음만)"""
    out = []
    for x in get_json("https://nfs.faireconomy.media/ff_calendar_thisweek.json") or []:
        t = x.get("title") or ""
        if x.get("country") != "USD" or not re.search(r"Fed Chair|FOMC (Meeting Minutes|Press Conference)|President .*Speaks", t):
            continue
        nm = "FOMC 의사록 공개" if "Minutes" in t else "연준 의장 기자회견" if "Press" in t else "연준 의장 연설" if "Fed Chair" in t else "미국 대통령 연설"
        ts = int(dt.datetime.fromisoformat(x["date"]).timestamp())
        out.append({"id": f"ff{ts}{nm}", "ts": ts, "name": nm, "ref": "", "country": "US", "kind": "talk", "actual": "", "cons": "", "prev": ""})
    return out


def _safe(key, ttl, fn):
    def load():
        try:
            return fn()
        except Exception:  # noqa: BLE001
            return None
    r = cached((key,), ttl, load)
    if r is None:
        return _keep.get(key) or []
    if _keep.get(key) != r:
        keep(key, r)
    return r


def _events():
    now = time.time()
    rows = [r for p in _ev_pool.map(_econ_page, ECON) for r in p]
    rows += _safe("earnings", 1200, _earnings) + _safe("talks", 10800, _talks)
    rows = [r for r in rows if now - 4 * 86400 < r["ts"] < now + 14 * 86400]
    rows.sort(key=lambda r: r["ts"])
    return {"rows": rows, "fetchedAt": int(now)}


def events():
    return cached(("events",), 60, _events)


# ───────── 방송·통신사·유튜브 증시 속보 ─────────
YT = "https://www.youtube.com/feeds/videos.xml?channel_id="
FEEDS = [
    ("연합뉴스", "통신사", "https://www.yna.co.kr/rss/economy.xml"), ("연합뉴스", "통신사", "https://www.yna.co.kr/rss/market.xml"),
    ("연합뉴스", "통신사", "https://www.yna.co.kr/rss/international.xml"),
    ("연합뉴스TV", "TV", "https://www.yonhapnewstv.co.kr/category/news/economy/feed/"),
    ("SBS", "TV", "https://news.sbs.co.kr/news/SectionRssFeed.do?sectionId=02"),
    ("한국경제", "신문", "https://www.hankyung.com/feed/finance"), ("매일경제", "신문", "https://www.mk.co.kr/rss/50200011/"),
    ("한국경제TV", "유튜브", YT + "UCF8AeLlUbEpKju6v1H6p8Eg"), ("SBS Biz", "유튜브", YT + "UCbMjg2EvXs_RUGW-KrdM3pw"),
    ("연합뉴스TV", "유튜브", YT + "UCTHCOPwqNfZ0uiKOvFyhGwg"), ("YTN", "유튜브", YT + "UChlgI3UHCOnwUGzWzbJ3H5w"),
]
NEWS_FLASH = re.compile(r"속보|긴급|특보|\[[12]보\]")
NEWS_TOPIC = re.compile(r"증시|코스피|코스닥|나스닥|뉴욕증시|다우|S&P|환율|국채|금리|연준|FOMC|한은|금통위|물가|CPI|PCE|고용|실업|관세|반도체|엔비디아|삼성전자|하이닉스|"
                        r"테슬라|실적|영업이익|수출|유가|호르무즈|공습|휴전|선전포고|디폴트|신용등급|셧다운|공매도|사이드카|서킷")
# 속보 표시가 없어도 바로 알릴 만한 일
NEWS_STRONG = re.compile(r"서킷브레이커 ?발동|사이드카 ?발동|기준금리.{0,14}(인상|인하|동결)(?!.{0,6}(전망|가능|기대|우려|시사|여부|할까|\?))|"
                         r"신용등급.{0,8}(강등|하향)|(삼성전자|SK하이닉스|엔비디아).{0,20}(잠정실적|영업이익.{0,12}조)")
NEWS_BIG = re.compile(r"(엔비디아|삼성전자|SK하이닉스|테슬라|코스피|코스닥|나스닥|뉴욕증시)[^…]{0,22}?(폭락|급락|급등|폭등|쇼크|사이드카|서킷브레이커|제출 ?연기|회계부정|파산)")
NEWS_SKIP = re.compile(r"#Shorts|^\[표\]|차트 분석|부고|인사\]|운세|날씨|호우|폭우|대설|한파|지진|헤드라인|다시보기|풀영상|\bLIVE\b|라이브|전문가|투자 ?노하우")


def _feed(f):
    src, kind, url = f
    try:
        x = get_text(url, 10)
    except Exception:  # noqa: BLE001
        return []
    out = []
    for it in re.findall(r"(?s)<(?:item|entry)\b.*?</(?:item|entry)>", x)[:40]:
        g = lambda p: (re.search(p, it) or [None, ""])[1]  # noqa: E731
        title = _strip(html.unescape(re.sub(r"<!\[CDATA\[|\]\]>", "", g(r"(?s)<title[^>]*>(.*?)</title>"))))
        when = g(r"<(?:pubDate|published)>(.*?)</(?:pubDate|published)>").strip()
        link = g(r"(?s)<link>(.*?)</link>") or g(r'<link[^>]*href="([^"]+)"')
        link = html.unescape(re.sub(r"<!\[CDATA\[|\]\]>", "", link)).strip()
        try:
            t = dt.datetime.fromisoformat(when) if when[:2] == "20" else email.utils.parsedate_to_datetime(re.sub(r"(\+\d\d):(\d\d)$", r"\1\2", when))
            ts = int(t.timestamp())
        except (ValueError, TypeError):
            continue
        if title and link.startswith("http"):
            out.append({"title": title, "src": src, "kind": kind, "url": link, "ts": ts})
    return out


def _sim(a, b):
    g = lambda t: {t[i:i + 2] for i in range(len(t) - 1)}  # noqa: E731
    c = lambda t: re.sub(r"[^가-힣A-Za-z0-9]|속보|긴급|특보", "", t)  # noqa: E731
    x, y = g(c(a)), g(c(b))
    return len(x & y) / max(1, min(len(x), len(y)))


def _market_news():
    now, seen, out = time.time(), [], []
    rows = [r for p in _pool.map(_feed, FEEDS) for r in p if now - 86400 < r["ts"] <= now + 600]
    if not rows:
        return None
    for r in sorted(rows, key=lambda r: -r["ts"]):
        t = r["title"]
        if NEWS_SKIP.search(t) or not NEWS_TOPIC.search(t) or any(_sim(t, q) > .5 for q in seen):
            continue
        seen.append(t)
        big = NEWS_BIG.search(t)
        r["topic"] = f"{big[1]} {big[2][-2:]}" if big else None
        r["urgent"] = bool(big or NEWS_FLASH.search(t) or NEWS_STRONG.search(t))
        r["tone"] = _tone(t)
        out.append(r)
    return {"rows": out[:60], "sources": len({r["src"] + r["kind"] for r in rows}), "fetchedAt": int(now)}


def market_news():
    return cached(("market_news",), 90, _market_news) or {"error": "뉴스를 불러오지 못했습니다"}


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


# ───────── 내일투자종목알림 리포트 → 한글 문서(HWPX)로 '문서\0내일의투자종목알림' 폴더에 저장 ─────────
def _docs_dir():
    """Windows '문서' 폴더 (OneDrive 등으로 옮겨져 있어도 실제 위치)"""
    try:
        import ctypes
        buf = ctypes.create_unicode_buffer(260)
        if ctypes.windll.shell32.SHGetFolderPathW(None, 5, None, 0, buf) == 0 and buf.value:
            return buf.value
    except Exception:  # noqa: BLE001
        pass
    return os.path.join(os.path.expanduser("~"), "Documents")


TM_DIR = r"C:\Users\user\Documents\0내일의투자종목알림"  # 사용자가 정한 리포트 저장 폴더
_HX = ('xmlns:ha="http://www.hancom.co.kr/hwpml/2011/app" xmlns:hp="http://www.hancom.co.kr/hwpml/2011/paragraph" '
       'xmlns:hs="http://www.hancom.co.kr/hwpml/2011/section" xmlns:hc="http://www.hancom.co.kr/hwpml/2011/core" '
       'xmlns:hh="http://www.hancom.co.kr/hwpml/2011/head" xmlns:hpf="http://www.hancom.co.kr/schema/2011/hpf" '
       'xmlns:opf="http://www.idpf.org/2007/opf/"')
_LANGS = ("HANGUL", "LATIN", "HANJA", "JAPANESE", "OTHER", "SYMBOL", "USER")
# 글자 모양: 0 본문 · 1 제목 · 2 소제목 · 3 작은 회색 · 4 빨강 굵게 · 5 파랑 · 6 굵게
_CHARS = [(1000, "#000000", False), (1800, "#000000", True), (1250, "#1F2937", True), (900, "#64748B", False),
          (1050, "#DC2626", True), (950, "#2563EB", False), (1050, "#000000", True)]


def _hx_header():
    fonts = "".join(f'<hh:fontface lang="{l}" fontCnt="1"><hh:font id="0" face="맑은 고딕" type="TTF" isEmbedded="0"/></hh:fontface>' for l in _LANGS)
    per = lambda tag, v: f'<hh:{tag} ' + " ".join(f'{l.lower()}="{v}"' for l in _LANGS) + "/>"  # noqa: E731
    chars = ""
    for i, (h, col, b) in enumerate(_CHARS):
        chars += (f'<hh:charPr id="{i}" height="{h}" textColor="{col}" shadeColor="none" useFontSpace="0" useKerning="0" symMark="NONE" borderFillIDRef="1">'
                  + per("fontRef", 0) + per("ratio", 100) + per("spacing", 0) + per("relSz", 100) + per("offset", 0)
                  + ("<hh:bold/>" if b else "")
                  + '<hh:underline type="NONE" shape="SOLID" color="#000000"/><hh:strikeout shape="NONE" color="#000000"/>'
                  '<hh:outline type="NONE"/><hh:shadow type="NONE" color="#B2B2B2" offsetX="10" offsetY="10"/></hh:charPr>')
    side = lambda n: f'<hh:{n} type="NONE" width="0.1 mm" color="#000000"/>'  # noqa: E731
    paras = ""
    for i, (al, prev, nxt) in enumerate([("JUSTIFY", 0, 0), ("CENTER", 0, 600), ("LEFT", 1200, 300), ("LEFT", 0, 0)]):
        left = 1400 if i == 3 else 0
        paras += (f'<hh:paraPr id="{i}" tabPrIDRef="0" condense="0" fontLineHeight="0" snapToGrid="1" suppressLineNumbers="0" checked="0">'
                  f'<hh:align horizontal="{al}" vertical="BASELINE"/><hh:heading type="NONE" idRef="0" level="0"/>'
                  '<hh:breakSetting breakLatinWord="KEEP_WORD" breakNonLatinWord="KEEP_WORD" widowOrphan="0" keepWithNext="0" keepLines="0" pageBreakBefore="0" lineWrap="BREAK"/>'
                  '<hh:autoSpacing eAsianEng="0" eAsianNum="0"/>'
                  f'<hh:margin><hc:intent value="0" unit="HWPUNIT"/><hc:left value="{left}" unit="HWPUNIT"/><hc:right value="0" unit="HWPUNIT"/>'
                  f'<hc:prev value="{prev}" unit="HWPUNIT"/><hc:next value="{nxt}" unit="HWPUNIT"/></hh:margin>'
                  '<hh:lineSpacing type="PERCENT" value="160" unit="HWPUNIT"/>'
                  '<hh:border borderFillIDRef="1" offsetLeft="0" offsetRight="0" offsetTop="0" offsetBottom="0" connect="0" ignoreMargin="0"/></hh:paraPr>')
    return ('<?xml version="1.0" encoding="UTF-8" standalone="yes" ?>'
            f'<hh:head {_HX} version="1.4" secCnt="1">'
            '<hh:beginNum page="1" footnote="1" endnote="1" pic="1" tbl="1" equation="1"/><hh:refList>'
            f'<hh:fontfaces itemCnt="7">{fonts}</hh:fontfaces>'
            '<hh:borderFills itemCnt="1"><hh:borderFill id="1" threeD="0" shadow="0" centerLine="NONE" breakCellSeparateLine="0">'
            '<hh:slash type="NONE" Crooked="0" isCounter="0"/><hh:backSlash type="NONE" Crooked="0" isCounter="0"/>'
            + side("leftBorder") + side("rightBorder") + side("topBorder") + side("bottomBorder")
            + '<hh:diagonal type="SOLID" width="0.1 mm" color="#000000"/></hh:borderFill></hh:borderFills>'
            f'<hh:charProperties itemCnt="{len(_CHARS)}">{chars}</hh:charProperties>'
            '<hh:tabProperties itemCnt="1"><hh:tabPr id="0" autoTabLeft="0" autoTabRight="0"/></hh:tabProperties>'
            f'<hh:paraProperties itemCnt="4">{paras}</hh:paraProperties>'
            '<hh:styles itemCnt="1"><hh:style id="0" type="PARA" name="바탕글" engName="Normal" paraPrIDRef="0" charPrIDRef="0" nextStyleIDRef="0" langID="1042" lockForm="0"/></hh:styles>'
            '</hh:refList><hh:compatibleDocument targetProgram="HWP201X"><hh:layoutCompatibility/></hh:compatibleDocument>'
            '<hh:docOption><hh:linkinfo path="" pageInherit="0" footnoteInherit="0"/></hh:docOption></hh:head>')


def _hx_section(paras):
    """paras: [(문단모양, [(글자모양, 글), ...]), ...]"""
    sec_pr = ('<hp:secPr id="" textDirection="HORIZONTAL" spaceColumns="1134" tabStop="8000" tabStopVal="4000" tabStopUnit="HWPUNIT" '
              'outlineShapeIDRef="0" memoShapeIDRef="0" textVerticalWidthHead="0" masterPageCnt="0">'
              '<hp:grid lineGrid="0" charGrid="0" wonggojiFormat="0"/><hp:startNum pageStartsOn="BOTH" page="0" pic="0" tbl="0" equation="0"/>'
              '<hp:visibility hideFirstHeader="0" hideFirstFooter="0" hideFirstMasterPage="0" border="SHOW_ALL" fill="SHOW_ALL" hideFirstPageNum="0" hideFirstEmptyLine="0" showLineNumber="0"/>'
              '<hp:lineNumberShape restartType="0" countBy="0" distance="0" startNumber="0"/>'
              '<hp:pagePr landscape="WIDELY" width="59528" height="84186" gutterType="LEFT_ONLY">'
              '<hp:margin header="2835" footer="2835" gutter="0" left="5669" right="5669" top="4252" bottom="4252"/></hp:pagePr>'
              '<hp:pageBorderFill type="BOTH" borderFillIDRef="1" textBorder="PAPER" headerInside="0" footerInside="0" fillArea="PAPER">'
              '<hp:offset left="1417" right="1417" top="1417" bottom="1417"/></hp:pageBorderFill></hp:secPr>'
              '<hp:ctrl><hp:colPr id="" type="NEWSPAPER" layout="LEFT" colCount="1" sameSz="1" sameGap="0"/></hp:ctrl>')
    out = []
    for n, (pp, runs) in enumerate(paras):
        body = "".join(f'<hp:run charPrIDRef="{c}"><hp:t>{html.escape(str(t), quote=False)}</hp:t></hp:run>' for c, t in runs if t != "")
        if not body:
            body = '<hp:run charPrIDRef="0"/>'
        if n == 0:
            body = f'<hp:run charPrIDRef="0">{sec_pr}</hp:run>' + body
        out.append(f'<hp:p id="{n}" paraPrIDRef="{pp}" styleIDRef="0" pageBreak="0" columnBreak="0" merged="0">{body}</hp:p>')
    return f'<?xml version="1.0" encoding="UTF-8" standalone="yes" ?><hs:sec {_HX}>' + "".join(out) + "</hs:sec>"


def _hwpx_bytes(title, paras):
    """한글 문서(HWPX) 내용을 바이트로 만든다 (파일 저장·내려받기 공용)"""
    import io
    import zipfile
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(zipfile.ZipInfo("mimetype"), "application/hwp+zip", compress_type=zipfile.ZIP_STORED)
        d = zipfile.ZIP_DEFLATED
        z.writestr("version.xml", '<?xml version="1.0" encoding="UTF-8" standalone="yes" ?><hv:HCFVersion xmlns:hv="http://www.hancom.co.kr/hwpml/2011/version" '
                   'tagetApplication="WORDPROCESSOR" major="5" minor="1" micro="0" buildNumber="1" os="1" xmlVersion="1.4" application="Hancom Office Hangul" appVersion="12, 0, 0, 0 WIN32LEWindows_10"/>', d)
        z.writestr("META-INF/container.xml", '<?xml version="1.0" encoding="UTF-8" standalone="yes" ?><ocf:container xmlns:ocf="urn:oasis:names:tc:opendocument:xmlns:container" '
                   'xmlns:hpf="http://www.hancom.co.kr/schema/2011/hpf"><ocf:rootfiles><ocf:rootfile full-path="Contents/content.hpf" media-type="application/hwpml-package+xml"/>'
                   '</ocf:rootfiles></ocf:container>', d)
        z.writestr("META-INF/manifest.xml", '<?xml version="1.0" encoding="UTF-8" standalone="yes" ?><odf:manifest xmlns:odf="urn:oasis:names:tc:opendocument:xmlns:manifest:1.0"/>', d)
        z.writestr("Contents/content.hpf", f'<?xml version="1.0" encoding="UTF-8" standalone="yes" ?><opf:package {_HX} version="" unique-identifier="" id="">'
                   f'<opf:metadata><opf:title>{html.escape(title)}</opf:title><opf:language>ko</opf:language></opf:metadata>'
                   '<opf:manifest><opf:item id="header" href="Contents/header.xml" media-type="application/xml"/>'
                   '<opf:item id="section0" href="Contents/section0.xml" media-type="application/xml"/>'
                   '<opf:item id="settings" href="settings.xml" media-type="application/xml"/></opf:manifest>'
                   '<opf:spine><opf:itemref idref="header" linear="yes"/><opf:itemref idref="section0" linear="yes"/></opf:spine></opf:package>', d)
        z.writestr("Contents/header.xml", _hx_header(), d)
        z.writestr("Contents/section0.xml", _hx_section(paras), d)
        z.writestr("settings.xml", '<?xml version="1.0" encoding="UTF-8" standalone="yes" ?><ha:HWPApplicationSetting xmlns:ha="http://www.hancom.co.kr/hwpml/2011/app" '
                   'xmlns:config="urn:oasis:names:tc:opendocument:xmlns:config:1.0"><ha:CaretPosition listIDRef="0" paraIDRef="0" pos="0"/></ha:HWPApplicationSetting>', d)
        z.writestr("Preview/PrvText.txt", "\r\n".join("".join(t for _, t in runs) for _, runs in paras)[:2000], d)
    return buf.getvalue()


def _write_hwpx(path, title, paras):
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(_hwpx_bytes(title, paras))
    os.replace(tmp, path)


def build_tm_doc(body):
    """화면에서 보낸 내일투자종목 순위 → (제목, 문단들, 파일 이름)"""
    day = str(body.get("day") or "")
    if not re.fullmatch(r"20\d{6}", day):
        raise ValueError("날짜가 잘못되었습니다")
    rows = [r for r in (body.get("rows") or []) if isinstance(r, dict)][:200]
    wd = "월화수목금토일"[dt.date(int(day[:4]), int(day[4:6]), int(day[6:])).weekday()]
    made = str(body.get("made") or "")[:20]
    title = f"내일투자종목알림 리포트 {int(day[:4])}년 {int(day[4:6])}월 {int(day[6:])}일({wd})"
    num = lambda v, f="{:,.0f}": (f.format(v) if isinstance(v, (int, float)) else "-")  # noqa: E731
    pct = lambda v: (f"{v:+.2f}%" if isinstance(v, (int, float)) else "-")  # noqa: E731
    sg = lambda v: (f"{v:+d}" if isinstance(v, int) else "-")  # noqa: E731
    P = [(1, [(1, title)]),
         (1, [(3, f"{made} 작성 · 국내 관심종목 {len(rows)}종목 · 주가 레이더")])]
    c = body.get("ctx") or {}
    if c:
        P.append((0, [(6, "해외 선행지표  "), (0, f"나스닥 선물 {pct(c.get('nqf'))} · 나스닥 {pct(c.get('nq'))} · 필라델피아 반도체 {pct(c.get('sox'))}"
                                               + (f" · 시나리오: {c.get('sc')}" if c.get("sc") else ""))]))
    P.append((2, [(2, "■ 내일 상승 기대 TOP 10")]))
    for i, r in enumerate(rows[:10]):
        P.append((0, [(4, f"{i + 1}위  "), (6, str(r.get("name", ""))), (3, f"  {r.get('sec') or ''}"),
                      (0, f"  ·  {r.get('total')}점 {r.get('grade') or ''}  ·  {num(r.get('price'))}원 {pct(r.get('chgPct'))}")]))
    P.append((2, [(2, "■ 전체 순위와 근거")]))
    for i, r in enumerate(rows):
        p = r.get("P") or {}
        P.append((2, [(4, f"{i + 1}위  "), (6, f"{r.get('name', '')} ({r.get('code', '')})"), (3, f"   {r.get('sec') or ''}"),
                      (4, f"   {r.get('total')}점 "), (0, r.get("grade") or "")]))
        if r.get("memo"):
            P.append((3, [(3, f"주요 제품·특징: {r['memo']}")]))
        vx = r.get("vx")
        P.append((3, [(0, f"현재가 {num(r.get('price'))}원  {pct(r.get('chgPct'))}" + (f"  ·  거래량 20일 평균의 {vx:.1f}배" if isinstance(vx, (int, float)) else ""))]))
        P.append((3, [(3, f"점수: 캔들 {sg(p.get('candle'))} · 거래량 {sg(p.get('vol'))} · 추세 {sg(p.get('trend'))} · 주도주 {sg(p.get('lead'))} · 선행지표 {sg(p.get('pre'))} · 수급 {sg(p.get('flow'))}")]))
        if r.get("why"):
            P.append((3, [(0, "근거: " + " · ".join(map(str, r["why"])))]))
        if r.get("minus"):
            P.append((3, [(5, "주의: " + " · ".join(map(str, r["minus"])))]))
    P.append((0, [(3, "")]))
    P.append((0, [(3, "점수: 캔들(최대 25)·거래량(최대 20)·추세(최대 15)·시장 주도주(최대 20)·해외 선행지표(±15)·외국인·기관 수급(±10). "
                      "정보 제공용이며 다음날 상승을 보장하지 않습니다.")]))
    return title, P, f"내일투자종목알림_{day[:4]}-{day[4:6]}-{day[6:]}({wd}).hwpx"


def save_tm_report(body):
    """내일투자종목 리포트 → TM_DIR 폴더에 내일투자종목알림_YYYY-MM-DD(요일).hwpx 로 저장"""
    title, P, name = build_tm_doc(body)
    os.makedirs(TM_DIR, exist_ok=True)
    path = os.path.join(TM_DIR, name)
    _write_hwpx(path, title, P)
    return {"ok": True, "path": path, "file": name}


def build_free_doc(body):
    """화면이 직접 짠 보고서(상승 후보 보고서 등) → (제목, 문단들, 파일 이름)
    paras: [[문단모양 0~3, [[글자모양 0~6, 글], ...]], ...]"""
    title = str(body.get("title") or "주가 레이더 보고서")[:120]
    P = []
    for item in (body.get("paras") or [])[:3000]:
        try:
            pp, runs = item
            pp = int(pp) if int(pp) in (0, 1, 2, 3) else 0
            P.append((pp, [(int(c) if int(c) in range(len(_CHARS)) else 0, str(t)[:2000]) for c, t in runs][:40]))
        except (TypeError, ValueError):
            continue
    if not P:
        raise ValueError("보고서 내용이 비어 있습니다")
    name = re.sub(r'[\\/:*?"<>|]+', "_", str(body.get("file") or title))[:120]
    return title, P, name if name.endswith(".hwpx") else name + ".hwpx"


HOLD_FILE = os.path.join(ROOT, "hold.json")  # 보유종목 저장 (브라우저를 바꾸거나 다시 켜도 그대로)


def load_hold():
    try:
        with open(HOLD_FILE, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) and isinstance(d.get("hold"), list) else {"hold": None, "at": 0}
    except (OSError, ValueError):
        return {"hold": None, "at": 0}


def save_hold(body):
    hold, at = body.get("hold"), body.get("at")
    if not isinstance(hold, list) or not isinstance(at, (int, float)):
        raise ValueError("보유종목 형식이 맞지 않습니다")
    cur = load_hold()
    if cur.get("at", 0) > at:  # 더 새것이 이미 저장돼 있으면 덮어쓰지 않음
        return cur
    tmp = HOLD_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"hold": hold, "at": at}, f, ensure_ascii=False)
    os.replace(tmp, HOLD_FILE)
    return {"hold": hold, "at": at}


JUMP_LOG_FILE = os.path.join(ROOT, "jump_log.json")  # 순간변동알림 기록 (계속 보관)
_jump_log_lock = threading.Lock()


def load_jump_log():
    try:
        with open(JUMP_LOG_FILE, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, list) else []
    except FileNotFoundError:
        return []


def add_jump_log(body):
    """알린 종목을 기록에 더함. 여러 화면에서 같은 순간을 보내면(같은 종목 15초 안) 하나로 합침"""
    new = []
    for r in (body.get("rows") if isinstance(body, dict) else None) or []:
        try:
            if not re.fullmatch(r"[0-9A-Z]{6}\.K[SQ]", str(r["symbol"])):
                continue
            new.append({"t": int(r["t"]), "symbol": str(r["symbol"]), "name": str(r.get("name") or "")[:40], "ind": str(r.get("ind") or "")[:30],
                        "d": round(float(r["d"]), 2), "from": num(r.get("from")), "price": num(r.get("price")),
                        "chgPct": round(float(r.get("chgPct") or 0), 2), "ses": str(r.get("ses") or "")[:5],
                        "secs": int(r.get("secs") or 10), "voice": bool(r.get("voice"))})
        except (KeyError, TypeError, ValueError):
            continue
    with _jump_log_lock:
        rows = load_jump_log()   # 파일이 깨져 읽지 못하면 오류 → 덮어쓰지 않음
        for r in new:
            same = next((x for x in reversed(rows[-400:]) if x["symbol"] == r["symbol"] and abs(x["t"] - r["t"]) <= 15), None)
            if same:
                v = same["voice"] or r["voice"]
                if abs(r["d"]) > abs(same["d"]):
                    same.update(r)
                same["voice"] = v
            else:
                rows.append(r)
        if new:
            rows.sort(key=lambda r: r["t"])
            tmp = JUMP_LOG_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(rows, f, ensure_ascii=False)
            os.replace(tmp, JUMP_LOG_FILE)
    return {"ok": True, "n": len(rows)}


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
    def end_headers(self):
        if self.path == "/index.html":  # 화면을 고치면 새로고침 때 바로 반영
            self.send_header("Cache-Control", "no-cache")
        super().end_headers()

    def __init__(self, *a, **kw):
        super().__init__(*a, directory=ROOT, **kw)

    def log_message(self, fmt, *args):
        if "/api/" in str(args[0] if args else ""):
            return
        super().log_message(fmt, *args)

    def _json(self, obj, code=200):
        if (code == 200 and isinstance(obj, dict) and "rows" in obj and "day" not in obj
                and urllib.parse.urlparse(self.path).path in DAY_PATHS):
            obj = {**obj, "day": _latest_day()}  # 화면 제목 옆 날짜(요일) 표시용: 이 순위가 어느 거래일 것인지
        if code == 200 and urllib.parse.urlparse(self.path).path in EXCL_PATHS:
            try:
                obj = _drop_excl(obj, _kr_excl())
            except Exception:  # noqa: BLE001
                pass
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
        if u.path == "/api/hold":
            return self._json(load_hold())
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
            if u.path == "/api/kr/div-dates":
                syms = [s.strip() for s in (qs.get("symbols", [""])[0]).split(",") if re.fullmatch(r"\d{6}\.K[SQ]", s.strip())][:40]
                return self._json({"rows": dict(zip(syms, _pool.map(div_recs, syms)))})
            if u.path == "/api/kr/tmnews":
                syms = [s.strip() for s in (qs.get("symbols", [""])[0]).split(",") if SYMBOL_RE.match(s.strip())][:80]
                return self._json({"rows": dict(zip(syms, _pool.map(tm_news, syms)))})
            if u.path == "/api/fair":
                syms = [s.strip() for s in (qs.get("symbols", [""])[0]).split(",") if SYMBOL_RE.match(s.strip())][:80]
                return self._json({"rows": dict(zip(syms, _pool.map(fair, syms)))})
            if u.path == "/api/chart":
                s = qs.get("symbol", [""])[0].strip()
                if not SYMBOL_RE.match(s):
                    return self._json({"error": "잘못된 종목 코드"}, 400)
                per = qs.get("period", [""])[0]
                if per in PERIODS:
                    return self._json(fetch_chart(s, *PERIODS[per]))
                return self._json(fetch_chart(s))
            if u.path == "/api/news":
                s = qs.get("symbol", [""])[0].strip()
                if not SYMBOL_RE.match(s):
                    return self._json({"error": "잘못된 종목 코드"}, 400)
                return self._json(stock_news(s))
            if u.path == "/api/kr/rise-why":
                c = qs.get("code", [""])[0].strip()
                if not CODE_RE.match(c):
                    return self._json({"error": "잘못된 종목 코드"}, 400)
                return self._json(rise_why(c, qs.get("name", [""])[0].strip()[:40], qs.get("dir", [""])[0] == "down"))
            if u.path == "/api/kr/brief":
                c = qs.get("code", [""])[0].strip()
                if not CODE_RE.match(c):
                    return self._json({"error": "잘못된 종목 코드"}, 400)
                return self._json(kr_brief(c))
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
            if u.path == "/api/kr/search":
                q = qs.get("q", [""])[0].strip()[:30]
                if not q:
                    return self._json({"rows": []})
                d = cached(("kr_search", q), 86400, lambda: get_json(
                    "https://ac.stock.naver.com/ac?target=stock&q=" + urllib.parse.quote(q), "https://m.stock.naver.com/"))
                rows = [{"symbol": it["code"] + (".KS" if it.get("typeCode") == "KOSPI" else ".KQ"), "name": it["name"]}
                        for it in (d or {}).get("items", [])
                        if it.get("nationCode") == "KOR" and it.get("typeCode") in ("KOSPI", "KOSDAQ") and CODE_RE.match(it.get("code", ""))]
                return self._json({"rows": rows[:10]})
            if u.path == "/api/kr/live":
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:300]
                return self._json(kr_live(codes))
            if u.path == "/api/kr/sobujang":
                return self._json(kr_sobujang(qs.get("group", ["반도체"])[0]))
            if u.path == "/api/kr/screen":
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:300]
                return self._json(kr_screen(codes))
            if u.path == "/api/kr/sec5":  # 섹터별상위5분석
                return self._json(kr_sec5())
            if u.path == "/api/kr/sector":
                return self._json(kr_sector(qs.get("group", ["반도체"])[0]))
            if u.path == "/api/kr/excl":  # 메뉴 목록에서 뺄 종목코드 (화면에서 직접 고르는 추천 목록용)
                return self._json({"codes": sorted(_kr_excl()), "minPrice": KR_MIN_PRICE})
            if u.path == "/api/kr/trade-top":
                return self._json(kr_trade_top(qs.get("market", ["all"])[0]))
            if u.path == "/api/kr/volume-top":
                return self._json(kr_volume_top(qs.get("market", ["all"])[0]))
            if u.path == "/api/kr/spikes":
                return self._json(kr_spikes())
            if u.path == "/api/nq-live":
                return self._json(nq_live())
            if u.path == "/api/kr/watch-rank":
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:400]
                return self._json(kr_watch_rank(codes, qs.get("market", ["all"])[0], qs.get("candle", ["0"])[0] == "1",
                                                qs.get("reg", ["0"])[0] == "1"))
            if u.path == "/api/kr/nxt":
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:300]
                return self._json(kr_nxt_universe(codes))
            if u.path == "/api/kr/chg100":
                b = qs.get("date", [""])[0]
                return self._json(kr_chg100(b if re.fullmatch(r"\d{8}", b or "") else None))
            if u.path == "/api/kr/finder":
                return self._json(kr_finder_pool(qs.get("market", ["all"])[0]))
            if u.path == "/api/kr/ohlc":  # 순위표 캔들 실시간 갱신용 (정규장 시·고·저·현재가)
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:400]
                m = _ohlc_map(codes, qs.get("live", [""])[0] == "1")
                if qs.get("reg", [""])[0] == "1" and not _krx_open_now():
                    m = _ohlc_reg(m)
                return self._json({"rows": m, "fetchedAt": int(time.time()), "open": _krx_open_now()})
            if u.path == "/api/kr/jump":  # 순간변동알림: 실시간 감시 값
                return self._json(kr_jump())
            if u.path == "/api/jump-log":  # 순간변동알림: 저장된 알림 기록
                return self._json({"rows": load_jump_log()})
            if u.path == "/api/kr/low3m":  # 최저가근접순위: 관심종목의 3개월 최저가
                syms = [x for x in qs.get("syms", [""])[0].split(",") if re.match(r"^[0-9A-Z]{6}\.(KS|KQ)$", x)][:300]
                if qs.get("all", [""])[0] == "1":
                    return self._json(kr_low3m_all(qs.get("market", ["all"])[0]))
                return self._json(kr_low3m(syms))
            if u.path == "/api/kr/pullback":  # 조정받은종목순위 (최근 5거래일 고점 대비 하락)
                syms = [x for x in qs.get("syms", [""])[0].split(",") if re.match(r"^[0-9A-Z]{6}\.(KS|KQ)$", x)][:300]
                return self._json(kr_pullback(qs.get("market", ["all"])[0], syms=syms or None))
            if u.path == "/api/kr/long-pick":  # 장기보유 추천
                syms = [x for x in qs.get("syms", [""])[0].split(",") if re.match(r"^[0-9A-Z]{6}\.(KS|KQ)$", x)][:300]
                return self._json(kr_long_pick(syms or None))
            if u.path == "/api/kr/swing":  # 조정폭높은순위 (하루 ±8% 이상 움직인 횟수)
                return self._json(kr_swing())
            if u.path == "/api/kr/upwatch":  # 우상향관리종목
                mine = [c for c in qs.get("mine", [""])[0].split(",") if CODE_RE.match(c)][:50]
                return self._json(kr_upwatch(mine, qs.get("force", [""])[0] == "1"))
            if u.path == "/api/kr/dip-states":  # 우상향관리종목 › 일시적조정상태 버튼
                cs = [c for c in dict.fromkeys(qs.get("codes", [""])[0].upper().split(",")) if CODE_RE.match(c)][:200]
                return self._json(dip_states(cs))
            if u.path == "/api/kr/dip-why":  # 바닥다지기종목 › 조정이유분석
                c = qs.get("code", [""])[0].upper()
                return self._json(dip_why(c) if CODE_RE.match(c) else {"error": "국내 종목 코드가 아닙니다"})
            if u.path == "/api/kr/bottom":  # 바닥다지기종목
                return self._json(kr_bottom(qs.get("force", [""])[0] == "1"))
            if u.path == "/api/kr/uw-alert":  # 우상향관리종목 급락·반등 알림
                return self._json(kr_uw_alert([c for c in dict.fromkeys(qs.get("codes", [""])[0].upper().split(",")) if CODE_RE.match(c)][:200]))
            if u.path == "/api/kr/up-periods":  # 우상향관리종목 › 종목 찾기
                c = qs.get("code", [""])[0].upper()
                return self._json(kr_up_periods(c) if CODE_RE.match(c) else {"error": "국내 종목 코드가 아닙니다"})
            if u.path == "/api/kr/day10":  # 우상향관리종목 › 10일주가 버튼
                c = qs.get("code", [""])[0].upper()
                return self._json(kr_day10(c) if CODE_RE.match(c) else {"error": "국내 종목 코드가 아닙니다"})
            if u.path == "/api/kr/pchart":  # 기간별 그래프 (1일~3년)
                per = qs.get("per", ["m3"])[0]
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:40]
                return self._json(kr_pchart(codes, per if per in PC_PER else "m3"))
            if u.path == "/api/kr/uptrend":  # 장기보유 추천 › 우상향우수종목
                syms = [x for x in qs.get("syms", [""])[0].split(",") if re.match(r"^[0-9A-Z]{6}\.(KS|KQ)$", x)][:300]
                return self._json(kr_uptrend(syms or None, qs.get("down", [""])[0] == "1"))
            if u.path == "/api/kr/leaders":  # 최근 5거래일 시장 주도주 (거래대금 상위30 중 +2% 출현 횟수)
                return self._json(kr_leaders())
            if u.path == "/api/kr/candle50":  # 정규장 캔들순위50
                return self._json(kr_candle50(qs.get("market", ["all"])[0]))
            if u.path == "/api/kr/candle-pool":  # 정규장 캔들챠트순위100
                return self._json(kr_candle_pool(qs.get("market", ["all"])[0], qs.get("src", ["all"])[0]))
            if u.path == "/api/kr/chg-top":
                return self._json(kr_chg_top(qs.get("market", ["all"])[0]))
            if u.path == "/api/kr/inv-rank":
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:200]
                return self._json(kr_inv_rank(codes))
            if u.path == "/api/kr/frgn-top":
                return self._json(kr_frgn_top())
            if u.path == "/api/kr/foreign-rank":
                return self._json(kr_foreign_rank())
            if u.path == "/api/kr/nxtclose":  # NXT종가추천: NXT 저녁장 1분봉
                mk, dy = qs.get("market", ["all"])[0], qs.get("day", [""])[0]
                dy = dy if re.fullmatch(r"20\d{6}", dy) else None  # 지난 거래일 다시 보기용
                return self._json(cached(("kr_nxt_close", mk, dy), 50, lambda: kr_nxt_close(mk, dy)))
            if u.path == "/api/kr/nxtrank":  # NXT등락순위50
                mk = qs.get("market", ["all"])[0]
                return self._json(cached(("kr_nxt_rank", mk), 8 if _nxt_session_now() else 30, lambda: kr_nxt_rank(mk)))
            if u.path == "/api/kr/venue":  # 거래 시장 구분: KRX 만 / KRX+NXT(넥스트레이드)
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:200]
                return self._json({"rows": kr_venue(codes)})
            if u.path == "/api/kr/spark":  # 종목명 옆 실선 그래프 (시작가 기준선)
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:40]
                return self._json(kr_spark(codes))
            if u.path == "/api/kr/tick":  # 30초봉용 실시간 현재가 (3초 캐시)
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:50]
                return self._json(cached(("kr_tick", ",".join(codes)), 3, lambda: _kr_quote(codes)))
            if u.path == "/api/kr/quote":
                codes = [c for c in qs.get("codes", [""])[0].split(",") if CODE_RE.match(c)][:200]
                return self._json(kr_quote(codes))
            if u.path == "/api/kr/pulse":
                return self._json(kr_pulse())
            if u.path == "/api/kr/sor":  # SOR종가추천: NXT 아침장
                mk = qs.get("market", ["all"])[0]
                return self._json(cached(("kr_sor", mk), 8 if _nxt_session_now() == "pre" else 20, lambda: kr_sor(mk)))
            if u.path == "/api/carry":
                return self._json(kr_carry())
            if u.path == "/api/ai-status":
                return self._json(ai_status())
            if u.path == "/api/us/movers":
                return self._json(us_movers())
            if u.path == "/api/kr/industry":
                return self._json(kr_industry())
            if u.path == "/api/kr/industry-volume":
                return self._json(kr_industry_volume(qs.get("kind", ["industry"])[0]))
            if u.path == "/api/us/ext":  # 미국 연장 거래 실시간 (QQQ·SOXX·SPY)
                return self._json(us_ext())
            if u.path == "/api/us/night":
                return self._json(us_night())
            if u.path == "/api/events":
                return self._json(events())
            if u.path == "/api/market-news":
                return self._json(market_news())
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
        if u.path not in ("/api/chat", "/api/tm-report", "/api/hwpx", "/api/hold", "/api/jump-log"):
            return self._json({"error": "없는 주소입니다"}, 404)
        n = int(self.headers.get("Content-Length") or 0)
        if n > 2_000_000:
            return self._json({"error": "요청이 너무 큽니다"}, 413)
        try:
            body = json.loads(self.rfile.read(n) or b"{}")
        except ValueError:
            return self._json({"error": "잘못된 요청"}, 400)
        if u.path == "/api/jump-log":
            try:
                return self._json(add_jump_log(body))
            except (ValueError, OSError) as e:
                return self._json({"error": f"알림 기록을 저장하지 못했습니다 ({e})"}, 500)
        if u.path == "/api/hold":
            try:
                d = save_hold(body)
            except ValueError as e:
                return self._json({"error": str(e)}, 400)
            return self._json({"ok": True, "at": d["at"]})
        if u.path == "/api/hwpx":  # 보고서 → 한글 문서(HWPX) 내용을 돌려줌: 화면에서 저장 위치를 골라 저장
            try:
                title, P, name = build_tm_doc(body) if body.get("kind") == "tm" else build_free_doc(body)
                data = _hwpx_bytes(title, P)
            except (ValueError, TypeError) as e:
                return self._json({"error": f"한글 문서를 만들지 못했습니다 ({e})"}, 400)
            self.send_response(200)
            self.send_header("Content-Type", "application/hwp+zip")
            self.send_header("Content-Disposition", "attachment; filename*=UTF-8''" + urllib.parse.quote(name))
            self.send_header("X-File-Name", urllib.parse.quote(name))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return None
        if u.path == "/api/tm-report":  # 내일투자종목 리포트 → 한글 문서 저장
            try:
                return self._json(save_tm_report(body))
            except (ValueError, OSError) as e:
                return self._json({"error": f"리포트를 저장하지 못했습니다 ({e})"}, 400)
        st = ai_status()
        if not st["available"]:
            return self._json({"error": st["reason"]}, 503)
        q = str(body.get("question", "")).strip()[:1000]
        if not q:
            return self._json({"error": "질문을 입력하세요"}, 400)
        return self._json(ai_chat(q, body.get("history"), body.get("context")))


# ───────── 섹터별상위5분석 '매수추천점수순위' → 매일 06:30 한글 문서(HWPX)로 저장 ─────────
BUY_DIR = r"C:\Users\user\Documents\0매수추천순위알림"  # 사용자가 정한 저장 폴더
BUY_AT = (6, 30)  # 매일 이 시각(한국 시각) 이후 그날 파일이 없으면 만듦


def _buy_rank(d):
    """매수 추천 종목만 모아 점수 순 (여러 섹터에 겹치면 한 번만, 속한 섹터는 모두)"""
    m = {}
    for x in d.get("sectors", []):
        for c in x["stocks"]:
            if c.get("verdict") != "매수 추천":
                continue
            o = m.get(c["code"])
            if not o:
                m[c["code"]] = {"c": c, "xs": [x]}
            else:
                o["xs"].append(x)
                if c["score"] > o["c"]["score"]:
                    o["c"] = c
    L = list(m.values())
    L.sort(key=lambda o: (-o["c"]["score"], -(o["c"].get("tv") or 0)))
    for o in L:
        o["xs"].sort(key=lambda x: x["rank"])
    return L


def build_buy_doc(now=None):
    now = now or dt.datetime.now(KST)
    d = _kr_sec5()  # 보고서는 캐시 대신 새로 분석
    if not d or d.get("error"):
        raise RuntimeError((d or {}).get("error") or "섹터 분석 실패")
    L = _buy_rank(d)
    fairs = dict(zip([o["c"]["symbol"] for o in L], _pool.map(lambda o: fair(o["c"]["symbol"]), L)))
    wd = "월화수목금토일"[now.weekday()]
    title = f"매수추천점수순위 {now.year}년 {now.month}월 {now.day}일({wd})"
    eok = lambda v: ("-" if v is None else (f"{v / 10000:,.2f}조" if abs(v) >= 10000 else f"{v:,.0f}억"))  # noqa: E731
    pc = lambda v: ("-" if v is None else f"{v * 100:+.0f}%")  # noqa: E731
    P = [(1, [(1, title)]),
         (1, [(3, f"{now:%H:%M} 작성 · 업종·테마 {d['total']}개 섹터의 상위 5종목 중 '매수 추천' {len(L)}종목 · 주가 레이더 섹터별상위5분석")])]
    top = sorted(d["sectors"], key=lambda x: x["rank"])
    P.append((0, [(6, "섹터 상승률 상위  "), (0, " · ".join(f"{x['rank']}위 {x['name']} {x['chg']:+.2f}%" for x in top[:5]))]))
    P.append((0, [(6, "섹터 상승률 하위  "), (0, " · ".join(f"{x['rank']}위 {x['name']} {x['chg']:+.2f}%" for x in top[-5:]))]))
    P.append((2, [(2, "■ 매수추천점수 TOP 10")]))
    for i, o in enumerate(L[:10]):
        c = o["c"]
        P.append((0, [(4, f"{i + 1}위  "), (6, c["name"]), (3, f"  {', '.join(x['name'] for x in o['xs'])}"),
                      (0, f"  ·  {c['score']}점  ·  {c['price']:,.0f}원 {c['chgPct']:+.2f}%")]))
    P.append((2, [(2, "■ 전체 순위와 근거")]))
    for i, o in enumerate(L):
        c, f = o["c"], o["c"].get("fin") or {}
        P.append((2, [(4, f"{i + 1}위  "), (6, f"{c['name']} ({c['code']} · {'코스피' if c['market'] == 'KOSPI' else '코스닥'})"),
                      (4, f"   {c['score']}점"), (3, f"  (거래 {c['sv']} + 실적 {c['sf']})")]))
        P.append((3, [(3, "섹터: " + " · ".join(f"{x['name']}(상승률 {x['rank']}위 {x['chg']:+.2f}%)" for x in o["xs"]))]))
        tv = c.get("tv") or 0
        P.append((3, [(0, f"현재가 {c['price']:,.0f}원  {c['chgPct']:+.2f}%  ·  거래대금 {eok(tv / 100)}")]))
        P.append((3, [(0, f"실적: 최근 4분기 영업이익 {eok(f.get('op4'))} · 영업이익 증가 {pc(c.get('opG'))} · 매출 증가 {pc(c.get('salesG'))}"
                          + (f" · ROE {f['roe']:.1f}%" if f.get("roe") is not None else "")
                          + (f" · 부채비율 {f['debt']:,.0f}%" if f.get("debt") is not None else ""))]))
        fv = fairs.get(c["symbol"]) or {}
        if fv.get("fair") and c.get("price"):
            g = c["price"] / fv["fair"] - 1
            st = "크게 고평가" if g >= .3 else "고평가" if g >= .1 else "적정" if g > -.1 else "저평가" if g > -.3 else "크게 저평가"
            P.append((3, [(5, f"적정주가 {fv['fair']:,.0f}원 → 지금 {st} {g * 100:+.0f}%")]))
        if c.get("why"):
            P.append((3, [(0, "근거: " + " · ".join(map(str, c["why"])))]))
    P.append((0, [(3, "")]))
    P.append((0, [(3, "점수: 거래(업종 안 거래대금 순위·등락, 40점) + 실적(최근 4분기 영업이익 흑자, 전년 같은 분기 대비 영업이익·매출 증가, ROE, 부채비율, 60점). "
                      "70점 이상이면서 흑자인 종목을 '매수 추천'으로 표시합니다. 시세는 전 거래일 마감 기준이며, 규칙으로 고른 목록일 뿐 투자 권유가 아닙니다.")]))
    return title, P, f"매수추천점수순위_{now:%Y-%m-%d}({wd}).hwpx"


def save_buy_report(now=None):
    now = now or dt.datetime.now(KST)
    title, P, name = build_buy_doc(now)
    os.makedirs(BUY_DIR, exist_ok=True)
    path = os.path.join(BUY_DIR, name)
    _write_hwpx(path, title, P)
    print(f"[매수추천점수순위] 저장 → {path}")
    return path


def _buy_report_due(now):
    if (now.hour, now.minute) < BUY_AT:
        return False
    wd = "월화수목금토일"[now.weekday()]
    return not os.path.exists(os.path.join(BUY_DIR, f"매수추천점수순위_{now:%Y-%m-%d}({wd}).hwpx"))


def main():
    try:
        sys.stdout.reconfigure(errors="replace")
    except (AttributeError, ValueError):
        pass
    srv = ThreadingHTTPServer(("0.0.0.0" if LAN else "127.0.0.1", PORT), Handler)

    def chg_loop():  # 등락률 100위 기록: 10분마다 확인
        while True:
            chg_job_kick()
            time.sleep(600)
    threading.Thread(target=chg_loop, daemon=True).start()

    def sor_loop():  # NXT 아침장(08:00~08:50) 30초마다 시세 표본 → SOR종가추천용 1분봉
        while True:
            try:
                _sor_tick()
            except Exception:  # noqa: BLE001
                pass
            time.sleep(30)
    threading.Thread(target=sor_loop, daemon=True).start()

    def jump_loop():  # 순간변동알림: 08:00~20:00 5초마다 전 종목 시세 표본
        while True:
            try:
                _jump_tick()
            except Exception:  # noqa: BLE001
                pass
            time.sleep(5)
    threading.Thread(target=jump_loop, daemon=True).start()

    def ua_loop():  # 우상향관리종목 급락·반등 감시: 08:00~20:00 5초마다
        while True:
            try:
                _ua_tick()
            except Exception as e:  # noqa: BLE001
                print("uw-alert", e)
            time.sleep(5)
    threading.Thread(target=ua_loop, daemon=True).start()

    def buy_report_loop():  # 매일 06:30 매수추천점수순위 한글 보고서 (그 시각에 꺼져 있었으면 켜진 뒤 바로)
        fail = 0
        while True:
            try:
                if time.time() >= fail and _buy_report_due(dt.datetime.now(KST)):
                    save_buy_report()
            except Exception as e:  # noqa: BLE001
                print(f"[매수추천점수순위] 저장 실패: {e}")
                fail = time.time() + 600  # 실패하면 10분 뒤 다시
            time.sleep(30)
    threading.Thread(target=buy_report_loop, daemon=True).start()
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
