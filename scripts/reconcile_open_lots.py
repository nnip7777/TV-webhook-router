#!/opt/webhook-router/.venv/bin/python3
"""Re-read ALL exchange trades and rebuild open_lots (bingx).

Wipe symbol's fills+lots, then re-import fill history in7-day chunks through
the existing canonical path (_normalize_broker_fill_row + _import_normalized_fills
+ _apply_fill_to_positions) — same ids/dedupe as the regular sync, so future
incremental syncs stay consistent.

Usage:
  reconcile_open_lots.py --symbol NCCO7241NATGAS2USD-USDT
  reconcile_open_lots.py --all
"""
import argparse
import sqlite3
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'app'))

from settings import ANALYTICS_DB_PATH  # noqa: E402
from bingx_adapter import BingXBroker  # noqa: E402
from analytics import (  # noqa: E402
    _DB_LOCK,
    _db,
    _import_normalized_fills,
    _normalize_broker_fill_row,
    _set_sync_state,
    open_lot_entry_fees,
)
from datetime import datetime  # noqa: E402
from zoneinfo import ZoneInfo  # noqa: E402

_LOCAL = ZoneInfo('Europe/Moscow')
_CHUNK_MS = 7 * 24 * 3600 * 1000
_MAX_WINDOW_MS = 90 * 24 * 3600 * 1000


def _symbols_with_lots(broker: str) -> list:
    conn = sqlite3.connect(f'file:{ANALYTICS_DB_PATH}?mode=ro', uri=True)
    try:
        rows = conn.execute(
            'SELECT DISTINCT symbol FROM open_lots WHERE broker=?', (broker,)
        ).fetchall()
    finally:
        conn.close()
    return [r[0] for r in rows]


def _min_opened_ms(broker: str, symbol: str) -> int:
    conn = sqlite3.connect(f'file:{ANALYTICS_DB_PATH}?mode=ro', uri=True)
    try:
        row = conn.execute(
            'SELECT MIN(opened_at) FROM open_lots WHERE broker=? AND symbol=?',
            (broker, symbol),
        ).fetchone()
    finally:
        conn.close()
    now_ms = int(time.time() * 1000)
    floor_ms = now_ms - _MAX_WINDOW_MS
    if row and row[0]:
        try:
            t = datetime.fromisoformat(str(row[0]))
            if t.tzinfo is None:
                t = t.replace(tzinfo=ZoneInfo('UTC'))
            return max(int(t.timestamp() * 1000) - 24 * 3600 * 1000, floor_ms)
        except Exception:
            pass
    return floor_ms


def _fetch_all_normalized(b: BingXBroker, symbol: str, start_ms: int, end_ms: int) -> list:
    """Fetch fills newest→oldest in7d chunks; stop after2 consecutive empties
    (API retention/no-activity — old stale lots then SKIP safely, no wipe)."""
    out, seen = [], set()
    e = end_ms
    empty_streak = 0
    while e > start_ms:
        s = max(e - _CHUNK_MS, start_ms)
        r = b.get_all_fill_orders(symbol, s, e)
        if r.get('code') not in (0, '0', None):
            raise RuntimeError(f"fills API: code={r.get('code')} msg={r.get('msg')}")
        rows = ((r.get('data') or {}).get('fill_orders') or [])
        for row in rows:
            fill = _normalize_broker_fill_row('bingx', row, default_symbol=symbol, default_venue='swap')
            if not fill:
                continue
            fid = fill.get('fill_id') or ''
            if fid in seen:
                continue
            seen.add(fid)
            out.append(fill)
        empty_streak = empty_streak + 1 if not rows else 0
        if empty_streak >= 2:
            break
        e = s
        time.sleep(5.0)  # fills endpoint rate limit is tight
    out.sort(key=lambda f: str(f.get('observed_at') or ''))
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--broker', default='bingx')
    ap.add_argument('--symbol')
    ap.add_argument('--all', action='store_true')
    args = ap.parse_args()
    if str(args.broker).lower() != 'bingx':
        print('only bingx is implemented')
        return 2
    symbols = [args.symbol] if args.symbol else (_symbols_with_lots(args.broker) if args.all else [])
    if not symbols:
        print('pass --symbol SYM or --all')
        return 2

    b = BingXBroker()
    # Exchange truth for the final cross-check (one call).
    pos_resp = b.get_positions() or {}
    exch = {}
    for p in pos_resp.get('data') or []:
        try:
            amt = float(p.get('positionAmt') or 0)
        except (TypeError, ValueError):
            continue
        if amt:
            exch.setdefault(str(p.get('symbol')), {})[str(p.get('positionSide'))] = amt

    now_ms = int(time.time() * 1000)
    rc = 0
    for sym in symbols:
        try:
            fills = _fetch_all_normalized(b, sym, _min_opened_ms(args.broker, sym), now_ms)
        except Exception as ex:
            print(f'{sym}: SKIP (fetch failed, lots untouched) — {ex}')
            rc = 1
            continue
        if not fills:
            print(f'{sym}: SKIP (no fills returned — lots untouched)')
            rc = 1
            continue
        try:
            with _DB_LOCK:
                with _db() as conn:
                    before = conn.execute(
                        'SELECT COUNT(*) AS n FROM open_lots WHERE broker=? AND symbol=?',
                        (args.broker, sym),
                    ).fetchone()['n']
                    conn.execute('DELETE FROM open_lots WHERE broker=? AND symbol=?', (args.broker, sym))
                    conn.execute('DELETE FROM fills WHERE broker=? AND symbol=?', (args.broker, sym))
                    imported, skipped = _import_normalized_fills(conn, args.broker, fills)
                    _set_sync_state(
                        conn, f'{args.broker}:{sym}',
                        last_synced_at=datetime.now(_LOCAL).isoformat(),
                        last_imported=int(imported),
                    )
        except Exception as ex:
            print(f'{sym}: FAILED (rolled back) — {ex}')
            rc = 1
            continue
        # Post-check vs exchange.
        lots_l = open_lot_entry_fees(args.broker, sym, 'buy')
        conn = sqlite3.connect(f'file:{ANALYTICS_DB_PATH}?mode=ro', uri=True)
        try:
            qty = dict(conn.execute(
                'SELECT side, COALESCE(SUM(remaining_qty),0) FROM open_lots WHERE broker=? AND symbol=? GROUP BY side',
                (args.broker, sym),
            ).fetchall())
        finally:
            conn.close()
        exp = exch.get(sym, {})
        ok_l = abs(float(qty.get('buy', 0)) - float(exp.get('LONG', 0))) < 1e-3
        ok_s = abs(float(qty.get('sell', 0)) - float(exp.get('SHORT', 0))) < 1e-3
        flag = 'OK' if (ok_l and ok_s) else 'MISMATCH!'
        if flag != 'OK':
            rc = 1
        print(
            f'{sym}: fills={len(fills)} imported={imported} skipped={skipped} lots_before={before} | '
            f'lots buy_qty={qty.get("buy",0)} sell_qty={qty.get("sell",0)} | '
            f'exch LONG={exp.get("LONG",0)} SHORT={exp.get("SHORT",0)} | fees_buy={lots_l:.6f} | {flag}'
        )
        time.sleep(2.0)
    return rc


if __name__ == '__main__':
    sys.exit(main())
