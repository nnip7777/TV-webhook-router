"""Economic-event lightbulb badges for admin mapping rows.

Sources (free, no keys; verified live 2026-12-16):
  ForexFactory  https://nfs.faireconomy.media/ff_calendar_thisweek.json
                 — USD macro calendar, horizon = current week (rolls Sunday).
  Nasdaq        https://api.nasdaq.com/api/calendar/earnings?date=YYYY-MM-DD
                 — earnings dates (AMD), one call per day, browser UA required.

Hourly daemon refreshes the source data (config/events_cache.json survives
restarts); badge level/days are computed live at API time from cached event
timestamps so digits stay accurate between refetches.
"""
import json
import threading
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

from settings import ROOT, env_path

CACHE_PATH = env_path('WEBHOOK_ROUTER_EVENTS_CACHE_PATH', 'config/events_cache.json', ROOT)
REFRESH_INTERVAL = 3600
UA = ('Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/124.0 Safari/537.36')
FF_URL = 'https://nfs.faireconomy.media/ff_calendar_thisweek.json'
NASDAQ_URL = 'https://api.nasdaq.com/api/calendar/earnings?date={}'

# ticker -> kind: 'macro' = USD High/Medium; 'gas' = macro + Natural Gas*
# reports (any impact); 'amd' = Nasdaq earnings only.
EVENT_MAP = {
    'NATURALGASNGUSDT.P': 'gas',
    'SP500USDT.P': 'macro',
    'XAUTUSDT.P': 'macro',
    'GC1!': 'macro',
    'FF1!': 'macro',
    'AMDUSUSDT.P': 'amd',
}
MACRO_TICKERS = [t for t, k in EVENT_MAP.items() if k in ('macro', 'gas')]
GAS_TICKER = 'NATURALGASNGUSDT.P'
AMD_TICKER = 'AMDUSUSDT.P'

_MSK = timezone(timedelta(hours=3))
_lock = threading.Lock()
_state: Dict[str, Any] = {'events': {}, 'fetchedAt': '', 'error': ''}

# Short Russian descriptions for common calendar titles (checked in order,
# more specific first). Fallback: generic US-macro label.
_RU_RULES = [
    ('natural gas storage', 'Запасы природного газа (EIA)'),
    ('crude oil inventories', 'Запасы сырой нефти (EIA)'),
    ('core retail sales', 'Розничные продажи, базовый компонент (м/м)'),
    ('retail sales', 'Розничные продажи (м/м)'),
    ('core cpi', 'Индекс потребительских цен, базовый'),
    ('cpi', 'Индекс потребительских цен (CPI)'),
    ('core ppi', 'Индекс цен производителей, базовый'),
    ('ppi', 'Индекс цен производителей (PPI)'),
    ('non-farm payrolls', 'Занятость вне сельского хозяйства (NFP)'),
    ('nonfarm', 'Занятость вне сельского хозяйства (NFP)'),
    ('unemployment claims', 'Заявки по безработице'),
    ('jobless claims', 'Заявки по безработице'),
    ('unemployment rate', 'Уровень безработицы'),
    ('average earnings', 'Средняя заработная плата'),
    ('adp', 'Занятость в частном секторе (ADP)'),
    ('fomc member', 'Выступление чиновника ФРС'),
    ('fomc', 'Решение ФРС (ставка/заявление)'),
    ('fed chair', 'Выступление главы ФРС'),
    ('interest rate decision', 'Решение по ключевой ставке'),
    ('official bank rate', 'Решение по ключевой ставке'),
    ('monetary policy', 'Денежно-кредитная политика (заявление)'),
    ('gdp', 'ВВП'),
    ('philly fed', 'Индекс Филадельфийского ФРС'),
    ('empire state', 'Индекс ФРС (Нью-Йорк)'),
    ('flash manufacturing pmi', 'PMI производственный (предварительный)'),
    ('flash services pmi', 'PMI сферы услуг (предварительный)'),
    ('manufacturing pmi', 'PMI производственный'),
    ('services pmi', 'PMI сферы услуг'),
    ('building permits', 'Разрешения на строительство'),
    ('housing starts', 'Начало строительства жилья'),
    ('pending home sales', 'Продажи жилья в ожидании'),
    ('nahb', 'Индекс строителей жилья NAHB'),
    ('consumer confidence', 'Доверие потребителей'),
    ('consumer sentiment', 'Настроение потребителей'),
    ('industrial production', 'Промышленное производство'),
    ('capacity utilization', 'Загрузка производственных мощностей'),
    ('business inventories', 'Запасы предприятий'),
    ('trade balance', 'Торговый баланс'),
    ('import prices', 'Цены импортёров'),
    ('current account', 'Текущий счёт платёжного баланса'),
    ('tic long', 'Покупки долгосрочных активов США (TIC)'),
    ('unit labor', 'Издержки на труд'),
]


def describe_event(title: str, source: str = '') -> str:
    """Brief Russian description for a calendar event title."""
    if source == 'nasdaq':
        return 'Квартальный отчёт о прибыли (earnings)'
    t = str(title or '').lower()
    for key, ru in _RU_RULES:
        if key in t:
            return ru
    return 'Экономическое событие США'


def _http_json(url: str, timeout: int = 20) -> Any:
    last: Exception = RuntimeError('no attempt')
    for attempt in range(2):
        if attempt:
            time.sleep(1.0)
        try:
            req = urllib.request.Request(url, headers={'User-Agent': UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:
            last = e
    raise last


def _iso(s: str) -> datetime:
    return datetime.fromisoformat(str(s).replace('Z', '+00:00'))


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def _fetch_ff() -> Dict[str, List[dict]]:
    """ForexFactory week calendar -> {ticker: [event...]}."""
    items = _http_json(FF_URL)
    out: Dict[str, List[dict]] = {t: [] for t in MACRO_TICKERS}
    for it in items:
        if it.get('country') != 'USD':
            continue
        title = str(it.get('title') or '')
        impact = str(it.get('impact') or '')
        is_gas_report = 'Natural Gas' in title
        macro = impact in ('High', 'Medium')
        if not macro and not is_gas_report:
            continue
        try:
            ts = _iso_utc(_iso(it['date']))
        except Exception:
            continue
        ev = {
            'ts': ts,
            'title': title,
            'impact': impact,
            'forecast': str(it.get('forecast') or ''),
            'previous': str(it.get('previous') or ''),
            'source': 'ff',
        }
        for t in MACRO_TICKERS:
            if EVENT_MAP[t] == 'macro' or macro or is_gas_report:
                # macro tickers get all High/Medium; gas also gets gas reports
                if EVENT_MAP[t] == 'macro' and not macro:
                    continue
                out[t].append(ev)
    for t in out:
        out[t].sort(key=lambda e: e['ts'])
    return out


def _fetch_amd() -> List[dict]:
    """Nasdaq earnings calendar, today..+6d (UTC-date window covers ET)."""
    base = (datetime.now(timezone.utc) - timedelta(days=1)).date()
    out: List[dict] = []
    for i in range(8):  # ET today..+6 always inside an8-day UTC window
        day = (base + timedelta(days=i)).isoformat()
        try:
            data = _http_json(NASDAQ_URL.format(day), timeout=15)
        except Exception:
            continue
        rows = ((data or {}).get('data') or {}).get('rows') or []
        for row in rows:
            if str(row.get('symbol') or '').upper() != 'AMD':
                continue
            t = str(row.get('time') or '')
            if t == 'time-pre-market':
                wall, label = datetime(12, 0), 'pre-market'
            elif t == 'time-after-market':
                wall, label = datetime(21, 0), 'after-market'
            else:
                wall, label = datetime(14, 0), ''
            d = datetime.fromisoformat(day)
            ts = _iso_utc(d.replace(hour=wall.hour, minute=wall.minute, tzinfo=_MSK))
            eps = str(row.get('epsForecast') or '')
            out.append({
                'ts': ts,
                'title': 'AMD earnings' + (f' ({label})' if label else ''),
                'impact': 'High',
                'forecast': f'EPS {eps}' if eps else '',
                'previous': '',
                'source': 'nasdaq',
            })
    out.sort(key=lambda e: e['ts'])
    return out


def _save_cache() -> None:
    try:
        CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
        CACHE_PATH.write_text(json.dumps(_state, ensure_ascii=False))
    except Exception:
        pass


def _load_cache() -> None:
    global _state
    try:
        if CACHE_PATH.exists():
            data = json.loads(CACHE_PATH.read_text())
            if isinstance(data, dict) and isinstance(data.get('events'), dict):
                with _lock:
                    _state = data
    except Exception:
        pass


def _refresh_once() -> None:
    with _lock:
        empty = not _state['events']
    if empty:
        # Fresh process (or prior clobber): restore cache before merging, so a
        # failed fetch never overwrites good data with an empty state.
        _load_cache()
    errors: List[str] = []
    ff_events: Dict[str, List[dict]] = {}
    amd_events: List[dict] = []
    ff_ok = amd_ok = False
    try:
        ff_events = _fetch_ff()
        ff_ok = True
    except Exception as e:
        errors.append(f'ff: {e}')
    try:
        amd_events = _fetch_amd()
        amd_ok = True
    except Exception as e:
        errors.append(f'amd: {e}')
    with _lock:
        if ff_ok:
            for t, evs in ff_events.items():
                _state['events'][t] = evs
        if amd_ok:
            _state['events'][AMD_TICKER] = amd_events
        _state['fetchedAt'] = _iso_utc(datetime.now(timezone.utc))
        _state['error'] = '; '.join(errors)[:300]
        _save_cache()


def run_loop() -> None:
    """Daemon thread: load cache, refresh immediately, then hourly."""
    _load_cache()
    while True:
        try:
            _refresh_once()
        except Exception as e:
            with _lock:
                _state['error'] = str(e)[:300]
        time.sleep(REFRESH_INTERVAL)


def get_events_state() -> Dict[str, Any]:
    """Live level/days/events per mapped ticker (past events dropped)."""
    with _lock:
        snapshot = {t: list(evs) for t, evs in _state['events'].items()}
        fetched_at = _state.get('fetchedAt', '')
        error = _state.get('error', '')
    now = datetime.now(timezone.utc)
    out: Dict[str, Any] = {'fetchedAt': fetched_at, 'error': error}
    for ticker in EVENT_MAP:
        evs = []
        for e in snapshot.get(ticker, []):
            try:
                ts = _iso(e['ts'])
            except Exception:
                continue
            if ts <= now:
                continue
            ev = dict(e)
            ev['ru'] = describe_event(ev.get('title', ''), ev.get('source', ''))
            evs.append(ev)
        evs.sort(key=lambda e: e['ts'])
        level, days, nearest = 0, None, ''
        if evs:
            hours = (_iso(evs[0]['ts']) - now).total_seconds() / 3600.0
            if hours <= 6:
                level = 4
            elif hours <= 24:
                level = 3
            elif hours <= 48:
                level = 2
            elif hours <= 120:
                level = 1
            if level > 0:
                days = int(hours // 24)
            nearest = (f"{evs[0]['title']} · "
                       f"{_iso(evs[0]['ts']).astimezone(_MSK).strftime('%Y-%m-%d %H:%M')} MSK")
        out[ticker] = {'level': level, 'days': days, 'nearest': nearest, 'events': evs}
    return out
