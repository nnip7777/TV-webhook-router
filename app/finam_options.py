"""Finam Trade API WebSocket client for live option orders.

Push-only (user requirement: no polling):
  ORDERS      — account order status / fills
  QUOTES      — option theoretical price + IV (quote.option.*)
  ORDER_BOOK  — L2 for the3-line mini-book

State is served by GET /api/admin/options; Telegram notifications fire on
every theoretical-price change and on executions (via set_notifier).
"""
import asyncio
import datetime
import json
import os
import threading
import time
import urllib.request
from typing import Any, Callable, Dict, List, Optional

from settings import FINAM_ACCOUNT_ID

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SECRET_PATH = os.path.join(ROOT, 'broker', 'finam', 'tradeapi.secret')
API_BASE = 'https://api.finam.ru'
WS_URL = 'wss://api.finam.ru:443/ws'

_LIVE_STATUSES = ('ORDER_STATUS_NEW', 'ORDER_STATUS_PARTIALLY_FILLED')

_lock = threading.Lock()
_state: Dict[str, Any] = {
    'connected': False,
    'lastError': '',
    'updatedAt': 0.0,
    'orders': {},       # orderId -> order dict (option orders only)
    'optionSymbols': {},  # symbol -> True (classified via GetAsset)
    'quotes': {},       # symbol -> quote dict
    'books': {},        # symbol -> {'bids': {px: size}, 'asks': {px: size}, 'ts': str}
    'fills': [],        # fill events, newest first (capped)
}
_notifier: Optional[Callable[[str], None]] = None
_last_theo: Dict[str, str] = {}   # symbol -> last THEORETICAL price seen (dedupe TG)


def set_notifier(fn: Callable[[str], None]) -> None:
    global _notifier
    _notifier = fn


def get_state() -> Dict[str, Any]:
    """Snapshot for /api/admin/options (option orders only, sorted lists)."""
    with _lock:
        quotes = {s: dict(q) for s, q in _state['quotes'].items()}
        books: Dict[str, Any] = {}
        for sym, b in _state['books'].items():
            bids = sorted(((float(p), sz) for p, sz in b['bids'].items()), reverse=True)[:3]
            asks = sorted((float(p), sz) for p, sz in b['asks'].items())[:3]
            books[sym] = {'bids': bids, 'asks': asks, 'ts': b.get('ts', '')}
        return {
            'connected': _state['connected'],
            'lastError': _state['lastError'],
            'updatedAt': _state['updatedAt'],
            'orders': [dict(o) for o in _state['orders'].values()],
            'quotes': quotes,
            'books': books,
            'fills': list(_state['fills'])[:10],
        }


def _touch() -> None:
    _state['updatedAt'] = time.time()


def _notify(text: str) -> None:
    if _notifier:
        try:
            _notifier(text)
        except Exception:
            pass


def _read_secret() -> str:
    with open(SECRET_PATH) as f:
        return f.read().strip()


def _http_json(url: str, body: Optional[dict] = None, token: str = '', timeout: int = 15) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    headers = {'Content-Type': 'application/json'} if data is not None else {}
    if token:
        headers['Authorization'] = token
    req = urllib.request.Request(url, data=data, headers=headers,
                                 method='POST' if data is not None else 'GET')
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def _auth() -> str:
    """secret key -> access key (JWT)."""
    d = _http_json(f'{API_BASE}/v1/sessions', {'secret': _read_secret()})
    tok = d.get('token') or ''
    if not tok:
        raise RuntimeError('finam auth: empty token')
    return tok


def _is_option_asset(symbol: str, token: str) -> bool:
    import urllib.parse
    q = urllib.parse.quote(symbol, safe='')
    try:
        d = _http_json(f'{API_BASE}/v1/assets/{q}?account_id={FINAM_ACCOUNT_ID}', token=token)
    except Exception:
        return False
    return bool(d.get('option_details')) or str(d.get('type', '')).upper() == 'OPTIONS'


def _f(v: Any, default: float = 0.0) -> float:
    try:
        if isinstance(v, dict):
            v = v.get('value')
        return float(v)
    except (TypeError, ValueError):
        return default


def _apply_orders(orders: List[dict]) -> None:
    """Merge account orders; keep option ones; fire TG on executions."""
    tg_msgs: List[str] = []
    with _lock:
        option_syms = _state['optionSymbols']
        known = dict(_state['orders'])
        for raw in orders:
            oid = str(raw.get('orderId') or '')
            od = raw.get('order') or {}
            sym = str(od.get('symbol') or '')
            if not oid or not sym:
                continue
            if sym not in option_syms:
                continue  # not (yet) classified as option — caller classifies live ones
            prev = known.get(oid)
            executed = _f(raw.get('executedQuantity'))
            status = str(raw.get('status') or '')
            entry = {
                'orderId': oid,
                'symbol': sym,
                'side': str(od.get('side') or ''),
                'type': str(od.get('type') or ''),
                'limit': _f(od.get('limitPrice')),
                'initial': _f(raw.get('initialQuantity')),
                'executed': executed,
                'remaining': _f(raw.get('remainingQuantity')),
                'status': status,
                'transactAt': str(raw.get('transactAt') or ''),
            }
            known[oid] = entry
            # Execution event: executed quantity grew (canceled has no fill TG).
            if prev is not None and executed > prev.get('executed', 0.0) \
                    and status != 'ORDER_STATUS_CANCELED':
                base = sym.split('@', 1)[0]
                tg_msgs.append(
                    f"✅ Исполнен {base} "
                    f"{od.get('side', '').replace('SIDE_', '')} "
                    f"{executed:g}/{entry['initial']:g} @ {entry['limit']:g}"
                )
                _state['fills'].insert(0, {
                    'symbol': sym, 'qty': executed, 'total': entry['initial'],
                    'limit': entry['limit'], 'at': time.strftime('%H:%M:%S'),
                })
                del _state['fills'][10:]
            elif prev is None and status == 'ORDER_STATUS_FILLED':
                # Filled before WHR saw it — record silently, no TG.
                _state['fills'].insert(0, {
                    'symbol': sym, 'qty': executed, 'total': entry['initial'],
                    'limit': entry['limit'], 'at': time.strftime('%H:%M:%S'),
                })
                del _state['fills'][10:]
        # Drop option orders that disappeared from the account list entirely.
        live_ids = {str(o.get('orderId') or '') for o in orders}
        for oid in list(known):
            if oid not in live_ids:
                known.pop(oid, None)
        _state['orders'] = known
        _touch()
    for m in tg_msgs:
        _notify(m)


def _apply_quote(symbol: str, quote: dict) -> None:
    opt = quote.get('option') or {}
    theo = quote.get('theoreticalPrice') or opt.get('theoreticalPrice') or {}
    iv = opt.get('impliedVolatility') or {}
    q = {
        'symbol': symbol,
        'theo': _f(theo),
        'iv': _f(iv),
        'bid': _f(quote.get('bid')),
        'bidSize': _f(quote.get('bidSize')),
        'ask': _f(quote.get('ask')),
        'askSize': _f(quote.get('askSize')),
        'last': _f(quote.get('last')),
        'close': _f(quote.get('close')),
        'oi': _f(quote.get('openInterest') or opt.get('openInterest')),
        'timestamp': str(quote.get('timestamp') or ''),
    }
    if q['theo'] <= 0:
        return
    theo_s = f"{q['theo']:g}"
    prev_s = _last_theo.get(symbol)
    with _lock:
        _state['quotes'][symbol] = q
        _touch()
    if prev_s is None:
        _last_theo[symbol] = theo_s   # first sight: baseline, no TG
        return
    if prev_s != theo_s:
        _last_theo[symbol] = theo_s
        base = symbol.split('@', 1)[0]
        _notify(f"ТЕО {base} {prev_s} -> {theo_s}")


def _apply_book(symbol: str, rows: List[dict], snapshot: bool) -> None:
    with _lock:
        b = _state['books'].get(symbol)
        if b is None or snapshot:
            b = {'bids': {}, 'asks': {}, 'ts': ''}
            _state['books'][symbol] = b
        for r in rows:
            px = r.get('price')
            px_s = px.get('value') if isinstance(px, dict) else str(px or '')
            if not px_s:
                continue
            buy = r.get('buySize')
            sell = r.get('sellSize')
            action = str(r.get('action') or '')
            ts = str(r.get('timestamp') or '')
            if buy is not None:
                size = _f(buy)
                if action == 'ACTION_REMOVE' or size <= 0:
                    b['bids'].pop(px_s, None)
                else:
                    b['bids'][px_s] = size
            if sell is not None:
                size = _f(sell)
                if action == 'ACTION_REMOVE' or size <= 0:
                    b['asks'].pop(px_s, None)
                else:
                    b['asks'][px_s] = size
            if ts:
                b['ts'] = ts
        _touch()


def _payload(env: dict) -> dict:
    pl = env.get('payload')
    if isinstance(pl, str):
        try:
            return json.loads(pl)
        except Exception:
            return {}
    return pl or {}


async def _ws_session() -> None:
    import websockets

    jwt = await asyncio.to_thread(_auth)
    known_symbols: Dict[str, bool] = {}  # symbol -> is option (per session)
    subscribed: set = set()

    async def ensure_subscriptions(ws, orders: List[dict]) -> None:
        for raw in orders:
            od = raw.get('order') or {}
            sym = str(od.get('symbol') or '')
            if not sym or sym in known_symbols:
                continue
            is_opt = await asyncio.to_thread(_is_option_asset, sym, jwt)
            known_symbols[sym] = is_opt
            if not is_opt:
                continue
            with _lock:
                _state['optionSymbols'][sym] = True
            for st, data in (
                ('QUOTES', {'symbols': [sym]}),
                ('ORDER_BOOK', {'symbol': sym}),
            ):
                if (st, sym) in subscribed:
                    continue
                await ws.send(json.dumps({
                    'action': 'SUBSCRIBE', 'type': st, 'data': data, 'token': jwt,
                }))
                subscribed.add((st, sym))
                await asyncio.sleep(0.25)

    async with websockets.connect(WS_URL, additional_headers={'Authorization': jwt},
                                  open_timeout=15, ping_interval=30) as ws:
        # Wait for handshake before subscribing (subscribing too early = silence).
        while True:
            env = json.loads(await asyncio.wait_for(ws.recv(), timeout=15))
            if env.get('type') == 'EVENT' and \
                    (env.get('event_info') or {}).get('event') == 'HANDSHAKE_SUCCESS':
                break
            if env.get('type') == 'ERROR':
                raise RuntimeError(f"finam ws handshake: {env}")

        with _lock:
            _state['connected'] = True
            _state['lastError'] = ''
            _touch()

        await ws.send(json.dumps({
            'action': 'SUBSCRIBE', 'type': 'ORDERS',
            'data': {'account_id': str(FINAM_ACCOUNT_ID)}, 'token': jwt,
        }))

        while True:
            env = json.loads(await asyncio.wait_for(ws.recv(), timeout=60))
            etype = env.get('type')
            if etype == 'EVENT':
                ev = (env.get('event_info') or {}).get('event')
                if ev == 'CONNECTION_CLOSED':
                    raise RuntimeError('finam ws closed by server')
                continue
            if etype == 'ERROR':
                with _lock:
                    _state['lastError'] = json.dumps(env, ensure_ascii=False)[:300]
                    _touch()
                continue
            if etype != 'DATA':
                continue
            st = env.get('subscription_type')
            pl = _payload(env)
            if st == 'ORDERS':
                orders = pl.get('orders') or []
                await ensure_subscriptions(ws, orders)
                _apply_orders(orders)
            elif st == 'QUOTES':
                for q in pl.get('quote') or []:
                    sym = str(q.get('symbol') or '')
                    if sym:
                        _apply_quote(sym, q)
            elif st == 'ORDER_BOOK':
                for ob in pl.get('orderBook') or pl.get('order_book') or []:
                    sym = str(ob.get('symbol') or '')
                    if sym:
                        _apply_book(sym, ob.get('rows') or [],
                                    bool(pl.get('isDataSnapshot') or ob.get('isDataSnapshot')))


def run_loop() -> None:
    """Daemon thread entry: connect forever with backoff."""
    backoff = 2.0
    while True:
        started = time.time()
        try:
            asyncio.run(_ws_session())
        except Exception as e:
            with _lock:
                _state['connected'] = False
                _state['lastError'] = str(e)[:300]
                _touch()
            # Long healthy session → reset backoff.
            if time.time() - started > 120:
                backoff = 2.0
            time.sleep(backoff)
            backoff = min(backoff * 2, 30.0)
        else:
            time.sleep(2.0)


# --- MOEX session status via Finam Schedule API (broker cards) ---
_schedule_lock = threading.Lock()
_schedule_cache: Dict[str, Any] = {'at': 0.0, 'sessions': []}
_SCHEDULE_TTL = 3600.0
_TRADING_TYPES = ('EARLY_TRADING', 'CORE_TRADING', 'LATE_TRADING')
_MSK = datetime.timezone(datetime.timedelta(hours=3))


def _fetch_schedule() -> List[dict]:
    import urllib.parse
    jwt = _auth()
    # Venue-level FORTS schedule (all MOEX derivatives share session times).
    sym = urllib.parse.quote('SF645BO7@RTSX', safe='')
    d = _http_json(f'{API_BASE}/v1/assets/{sym}/schedule', token=jwt)
    return list(d.get('sessions') or [])


def _iso_to_msk(s: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(str(s).replace('Z', '+00:00')).astimezone(_MSK)


def get_moex_session() -> Dict[str, str]:
    """Live MOEX session status + hours string (cache1h, stale-on-error).

    Status is always computed from the API schedule (weekend special
    sessions show open when the exchange opens them). Weekend day windows
    are appended to the hours string when present in the rolling ~72h
    horizon; otherwise those days simply have no suffix.
    """
    with _schedule_lock:
        stale = time.time() - float(_schedule_cache['at'] or 0) > _SCHEDULE_TTL
        if stale:
            try:
                _schedule_cache['sessions'] = _fetch_schedule()
                _schedule_cache['at'] = time.time()
            except Exception:
                if not _schedule_cache['sessions']:
                    raise
                # Refresh failed: keep stale data, retry in60s.
                _schedule_cache['at'] = time.time() - _SCHEDULE_TTL + 60
    sessions = _schedule_cache['sessions']

    now = datetime.datetime.now(_MSK)
    status = 'closed'
    trading: List[tuple] = []
    all_dates: set = set()
    for s in sessions:
        i = s.get('interval') or {}
        try:
            st = _iso_to_msk(i['start_time'])
            en = _iso_to_msk(i['end_time'])
        except Exception:
            continue
        all_dates.add(st.date())
        all_dates.add(en.date())
        if s.get('type') in _TRADING_TYPES:
            trading.append((st, en))
            if st <= now < en:
                status = 'open'

    if not trading:
        return {'status': status, 'hours': '', 'source': 'finam-schedule'}

    parts = [f"{min(x[0] for x in trading).strftime('%H:%M')}-"
             f"{max(x[1] for x in trading).strftime('%H:%M')}"]
    for day_abbr, ru in (('Sat', 'сб'), ('Sun', 'вс')):
        day_windows = [(st, en) for st, en in trading if st.strftime('%a') == day_abbr]
        if day_windows:
            parts.append(f"{ru} {min(w[0] for w in day_windows).strftime('%H:%M')}-"
                         f"{max(w[1] for w in day_windows).strftime('%H:%M')}")
        else:
            # Day visible in horizon but no trading session → definitely off.
            horizon_days = {d.strftime('%a') for d in all_dates}
            if day_abbr in horizon_days:
                parts.append(f"{ru} off")
    return {'status': status, 'hours': ' · '.join(parts), 'source': 'finam-schedule'}


def warm_schedule() -> None:
    try:
        get_moex_session()
    except Exception:
        pass
