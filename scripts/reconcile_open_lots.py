#!/opt/webhook-router/.venv/bin/python3
"""Re-read ALL bingx trades from the exchange and rebuild open_lots (CLI).

Thin wrapper over analytics.reconcile_exchange_fills — same logic as the
«Перечитать сделки с биржи» button on the effectiveness page.

Usage:
  reconcile_open_lots.py --symbol NCCO7241NATGAS2USD-USDT
  reconcile_open_lots.py --all
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'app'))

from analytics import reconcile_exchange_fills  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--broker', default='bingx')
    ap.add_argument('--symbol', help='single symbol to rebuild')
    ap.add_argument('--all', action='store_true', help='all symbols that have lots')
    args = ap.parse_args()
    symbols = [args.symbol] if args.symbol else None  # None = all with lots
    try:
        lines = reconcile_exchange_fills(args.broker, symbols=symbols)
    except Exception as ex:
        print(f'FAILED: {ex}')
        return 1
    rc = 0
    for line in lines:
        print(line)
        if 'MISMATCH' in line or 'FAILED' in line or 'SKIP (fetch' in line:
            rc = 1
    return rc


if __name__ == '__main__':
    sys.exit(main())
