#!/usr/bin/env python3
"""Tests for Bybit/BingX cross-margin flip decision helpers."""
from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'app'))

from execution import (  # noqa: E402
    _bingx_position_upnl,
    _parse_taker_rate_pct,
    bingx_cross_symbols,
    fetch_taker_fee_rate_pct,
    flip_close_net_pnl,
    flip_close_should_keep,
    position_funding_pnl,
    should_keep_opposite_on_cross,
)


class ShouldKeepOppositeOnCrossTest(unittest.TestCase):
    def test_net_loss_keeps(self):
        self.assertTrue(should_keep_opposite_on_cross(-1.5))
        self.assertTrue(should_keep_opposite_on_cross(-0.01))

    def test_net_profit_closes(self):
        self.assertFalse(should_keep_opposite_on_cross(1.2))
        self.assertFalse(should_keep_opposite_on_cross(0.0))

    def test_unknown_fails_toward_close(self):
        self.assertFalse(should_keep_opposite_on_cross(None))
        self.assertFalse(should_keep_opposite_on_cross('abc'))
        self.assertFalse(should_keep_opposite_on_cross(''))


class ParseTakerRateTest(unittest.TestCase):
    def test_bingx_data_fields(self):
        payload = {'data': {'takerCommissionRate': '0.0005', 'makerCommissionRate': '0.0002'}}
        self.assertAlmostEqual(_parse_taker_rate_pct('bingx', payload), 0.05, places=9)

    def test_bybit_list_symbol_match(self):
        payload = {'result': {'list': [
            {'symbol': 'XAUTUSDT', 'takerFeeRate': '0.001', 'makerFeeRate': '0.00036'},
        ]}}
        self.assertAlmostEqual(_parse_taker_rate_pct('bybit', payload, 'XAUTUSDT'), 0.1, places=9)
        self.assertIsNone(_parse_taker_rate_pct('bybit', payload, 'BTCUSDT'))

    def test_bad_payload_none(self):
        self.assertIsNone(_parse_taker_rate_pct('bingx', None))
        self.assertIsNone(_parse_taker_rate_pct('bybit', {}))


class FlipCloseNetPnlTest(unittest.TestCase):
    """net = upnl − entry fees already paid − notional × taker fee rate%."""

    def setUp(self):
        self._saved = {}
        for k in ('BINGX_FLIP_FEE_RATE_PCT', 'BYBIT_FLIP_FEE_RATE_PCT', 'FLIP_FEE_RATE_PCT'):
            self._saved[k] = os.environ.pop(k, None)
        import execution as ex
        self._cache_backup = dict(ex._FEE_RATE_CACHE)
        self._path_backup = ex.FEE_RATE_PATH
        ex._FEE_RATE_CACHE.clear()
        # Isolate disk store so tests never read/write production fee_rates.json
        self._tmp_fee = Path(ROOT) / 'data' / 'fee_rates_test_tmp.json'
        if self._tmp_fee.exists():
            self._tmp_fee.unlink()
        ex.FEE_RATE_PATH = self._tmp_fee

    def tearDown(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        import execution as ex
        ex._FEE_RATE_CACHE.clear()
        ex._FEE_RATE_CACHE.update(self._cache_backup)
        ex.FEE_RATE_PATH = self._path_backup
        if self._tmp_fee.exists():
            try:
                self._tmp_fee.unlink()
            except Exception:
                pass

    def test_settings_fallback_when_exchange_unavailable(self):
        os.environ['BINGX_FLIP_FEE_RATE_PCT'] = '0.1'
        # client without get_commission_rate → force fail path via bad client
        class BadClient:
            def get_commission_rate(self):
                raise RuntimeError('down')
        net = flip_close_net_pnl(
            0.3, entry_fees=0.2, notional=200.0,
            broker='bingx', client=BadClient(),
        )
        self.assertEqual(net['feeSource'], 'settings')
        self.assertAlmostEqual(net['feeRatePct'], 0.1, places=9)
        self.assertAlmostEqual(net['exitFeeEst'], 0.2, places=9)
        self.assertAlmostEqual(net['netPnl'], -0.1, places=9)
        self.assertTrue(should_keep_opposite_on_cross(net['netPnl']))

    def test_exchange_taker_rate_used(self):
        class OkBingX:
            def get_commission_rate(self):
                return {'data': {'takerCommissionRate': '0.0005'}}
        net = flip_close_net_pnl(
            1.0, entry_fees=0.0, notional=1000.0,
            broker='bingx', client=OkBingX(),
        )
        # 0.05% of 1000 = 0.5
        self.assertEqual(net['feeSource'], 'exchange')
        self.assertAlmostEqual(net['feeRatePct'], 0.05, places=9)
        self.assertAlmostEqual(net['exitFeeEst'], 0.5, places=9)
        self.assertAlmostEqual(net['netPnl'], 0.5, places=9)

    def test_explicit_rate_skips_fetch(self):
        net = flip_close_net_pnl(1.0, 0, 100.0, broker='bingx', fee_rate_pct=0.2, fee_source='test')
        self.assertAlmostEqual(net['exitFeeEst'], 0.2, places=9)
        self.assertEqual(net['feeSource'], 'test')

    def test_no_fees_matches_upnl(self):
        net = flip_close_net_pnl(0.5, 0, 0, 'bingx')
        self.assertAlmostEqual(net['netPnl'], 0.5, places=9)
        self.assertAlmostEqual(net['exitFeeEst'], 0.0, places=9)

    def test_bad_inputs_zero(self):
        net = flip_close_net_pnl(None, None, None, '')
        self.assertIsNone(net['netPnl'])
        self.assertIsNone(net['decisionPnl'])
        self.assertTrue(net['upnlUnknown'])
        self.assertFalse(should_keep_opposite_on_cross(net['netPnl']))

    def test_unknown_upnl_with_exit_fee_closes(self):
        # Unknown upnl must not become 0.0 → netPnl=−exit → keep would be wrong;
        # unknown fails toward close (netPnl None → helper False).
        net = flip_close_net_pnl(None, 0, 100.0, fee_rate_pct=0.2, fee_source='test')
        self.assertTrue(net['upnlUnknown'])
        self.assertIsNone(net['netPnl'])
        self.assertFalse(should_keep_opposite_on_cross(net['netPnl']))

    def test_zero_upnl_is_known(self):
        net = flip_close_net_pnl(0.0, 0, 100.0, fee_rate_pct=0.2, fee_source='test')
        self.assertFalse(net['upnlUnknown'])
        self.assertAlmostEqual(net['decisionPnl'], -0.2, places=9)
        self.assertTrue(should_keep_opposite_on_cross(net['netPnl']))

    def test_net_gate_keeps_when_entry_fees_tip_to_loss(self):
        # SP500 2026-12-10T00:22Z: upnl +0.024, entry 0.0149, exit ≈0.0149.
        # decisionPnl (+0.009) would close; netPnl (−0.006) must KEEP —
        # user rule: all commissions count, never close into a loss.
        net = flip_close_net_pnl(0.024, 0.014912, 29.84759, fee_rate_pct=0.05, fee_source='test')
        self.assertGreater(net['decisionPnl'], 0.0)
        self.assertLess(net['netPnl'], 0.0)
        self.assertTrue(should_keep_opposite_on_cross(net['netPnl']))


class BingxCrossSymbolsTest(unittest.TestCase):
    def test_only_bingx_cross_destinations(self):
        config = {
            'routes': [
                {'destinations': [
                    {'broker': 'bingx', 'symbol': 'BTC-USDT', 'cross': True},
                    {'broker': 'bingx', 'symbol': 'ETH-USDT'},
                    {'broker': 'bybit', 'symbol': 'XAUTUSDT', 'cross': True},
                    {'broker': 'finam', 'symbol': 'GAZP', 'cross': True},
                ]},
                {'destinations': [
                    {'broker': 'bingx', 'symbol': 'ng-usdt', 'cross': True},
                ]},
            ]
        }
        self.assertEqual(bingx_cross_symbols(config), {'BTCUSDT', 'NGUSDT'})

    def test_empty_config(self):
        self.assertEqual(bingx_cross_symbols({}), set())
        self.assertEqual(bingx_cross_symbols(None), set())


class BingxPositionUpnlTest(unittest.TestCase):
    def test_known_keys(self):
        self.assertEqual(_bingx_position_upnl({'unrealizedProfit': -2.5}), -2.5)
        self.assertEqual(_bingx_position_upnl({'unrealisedPnl': '1.25'}), 1.25)
        self.assertEqual(_bingx_position_upnl({'unrealizedPnl': 0}), 0.0)

    def test_unknown_fails_closed(self):
        self.assertIsNone(_bingx_position_upnl({}))
        self.assertIsNone(_bingx_position_upnl(None))
        self.assertIsNone(_bingx_position_upnl({'foo': 1}))


class BingxSetMarginTypeWireEnumTest(unittest.TestCase):
    """BingX marginType API accepts CROSSED, not CROSS (UI/journal may pass CROSS)."""

    def _capture(self, margin_type):
        from bingx_adapter import BingXBroker
        captured = {}
        client = BingXBroker.__new__(BingXBroker)  # skip __init__ (no network/env)
        def _fake_request(method, path, params=None, **kwargs):
            captured['path'] = path
            captured['params'] = params or {}
            return {'code': 0}
        client._request = _fake_request
        client.set_margin_type('NCCO-USDT', margin_type)
        return captured

    def test_cross_maps_to_crosed(self):
        cap = self._capture('CROSS')
        self.assertEqual(cap['params'].get('marginType'), 'CROSSED')

    def test_isolated_unchanged(self):
        cap = self._capture('ISOLATED')
        self.assertEqual(cap['params'].get('marginType'), 'ISOLATED')

    def test_crosed_passthrough(self):
        cap = self._capture('CROSSED')
        self.assertEqual(cap['params'].get('marginType'), 'CROSSED')


FLIP_FLAGS = (
    'FLIP_CLOSE_ONLY_PROFITABLE',
    'FLIP_CLOSE_COUNT_FEES',
    'FLIP_CLOSE_COUNT_FUNDING_PROFIT',
    'FLIP_CLOSE_COUNT_FUNDING_LOSS',
)


class FlipCloseFinalPnlTest(unittest.TestCase):
    """finalPnl gate with Settings FLIP_CLOSE_* flags (default = close only
    profitable: fees in, funding loss in, funding profit as extra)."""

    def setUp(self):
        self._saved = {k: os.environ.pop(k, None) for k in FLIP_FLAGS}

    def tearDown(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def _net(self, upnl, entry=0.0, notional=40.0, **kw):
        kw.setdefault('fee_rate_pct', 0.05)
        kw.setdefault('fee_source', 'test')
        return flip_close_net_pnl(upnl, entry, notional, **kw)

    def test_default_counts_fees_and_funding_loss(self):
        # price 0.10, fees 0.04, funding −0.5 → final −0.44 → keep.
        # Invariant: upnl = price + accrued funding (accrued 0 here → upnl = price).
        net = self._net(0.10, entry=0.02, price_pnl=0.10, settled_funding=-0.5)
        self.assertAlmostEqual(net['finalPnl'], 0.10 - 0.04 - 0.5, places=9)
        self.assertTrue(flip_close_should_keep(net['finalPnl']))

    def test_default_excludes_funding_profit(self):
        # price −0.10, fees 0.04, funding +0.5 → final −0.14 (profit is extra) → keep.
        net = self._net(-0.10, entry=0.02, price_pnl=-0.10, settled_funding=0.5)
        self.assertAlmostEqual(net['finalPnl'], -0.10 - 0.04, places=9)
        self.assertTrue(flip_close_should_keep(net['finalPnl']))
        # With the profit flag ON the same trade closes:
        os.environ['FLIP_CLOSE_COUNT_FUNDING_PROFIT'] = 'true'
        net2 = self._net(-0.10, entry=0.02, price_pnl=-0.10, settled_funding=0.5)
        self.assertGreater(net2['finalPnl'], 0.0)
        self.assertFalse(flip_close_should_keep(net2['finalPnl']))

    def test_funding_loss_flag_off_ignores_loss(self):
        os.environ['FLIP_CLOSE_COUNT_FUNDING_LOSS'] = 'false'
        net = self._net(0.12, entry=0.02, price_pnl=0.10, settled_funding=-0.5)
        self.assertAlmostEqual(net['finalPnl'], 0.10 - 0.04, places=9)
        self.assertFalse(flip_close_should_keep(net['finalPnl']))

    def test_only_profitable_off_closes_at_loss(self):
        net = self._net(-1.0, entry=0.0, price_pnl=-1.0, settled_funding=0.0)
        self.assertLess(net['finalPnl'], 0.0)
        os.environ['FLIP_CLOSE_ONLY_PROFITABLE'] = 'false'
        self.assertFalse(flip_close_should_keep(net['finalPnl']))

    def test_fees_flag_off_excludes_commissions(self):
        os.environ['FLIP_CLOSE_COUNT_FEES'] = 'false'
        net = self._net(0.0, entry=1.0, price_pnl=0.0, settled_funding=0.0)
        self.assertAlmostEqual(net['finalPnl'], 0.0, places=9)

    def test_accrued_derived_from_upnl_minus_price(self):
        # upnl includes accrued funding: 0.30 = price 0.10 + accrued 0.20.
        net = self._net(0.30, entry=0.0, notional=0.0, price_pnl=0.10, settled_funding=0.0)
        self.assertAlmostEqual(net['fundingTotal'], 0.20, places=9)
        # funding profit excluded by default → final = price only (no fees at notional 0).
        self.assertAlmostEqual(net['finalPnl'], 0.10, places=9)

    def test_unknown_upnl_final_still_closes(self):
        net = flip_close_net_pnl(None, 0.0, 40.0, fee_rate_pct=0.05, fee_source='test')
        self.assertIsNone(net['finalPnl'])
        self.assertFalse(flip_close_should_keep(net['finalPnl']))


class PositionFundingLocalTest(unittest.TestCase):
    """Settled funding is read from the local store (0 RTT on the close path)."""

    def setUp(self):
        import sqlite3 as _sqlite3
        from pathlib import Path as _Path
        import analytics
        fd, self.db_path = tempfile.mkstemp(suffix='.sqlite3')
        os.close(fd)
        self._orig_path = analytics.ANALYTICS_DB_PATH
        analytics.ANALYTICS_DB_PATH = _Path(self.db_path)
        conn = _sqlite3.connect(self.db_path)
        conn.executescript(analytics.SCHEMA_SQL)
        conn.execute(
            "INSERT INTO exchange_income(income_id, broker, symbol, income_type, income, asset, trade_id, order_id, observed_at, raw_json) "
            "VALUES ('f1', 'bingx', 'TEST-USDT', 'FUNDING_FEE', -1.5, 'USDT', '', '', '2026-12-10T05:00:00+03:00', '')"
        )
        conn.execute(
            "INSERT INTO exchange_income(income_id, broker, symbol, income_type, income, asset, trade_id, order_id, observed_at, raw_json) "
            "VALUES ('f2', 'bingx', 'TEST-USDT', 'FUNDING_FEE', 0.5, 'USDT', '', '', '2026-12-10T13:00:00+03:00', '')"
        )
        conn.execute(
            "INSERT INTO exchange_income(income_id, broker, symbol, income_type, income, asset, trade_id, order_id, observed_at, raw_json) "
            "VALUES ('f3', 'bingx', 'TEST-USDT', 'REALIZED_PNL', 9.9, 'USDT', '', '', '2026-12-10T13:00:00+03:00', '')"
        )
        conn.commit()
        conn.close()

    def tearDown(self):
        import analytics
        analytics.ANALYTICS_DB_PATH = self._orig_path
        os.unlink(self.db_path)

    def test_local_sum_excludes_other_types(self):
        import analytics
        from datetime import datetime as _dt, timezone as _tz
        since_ms = int(_dt(2026, 12, 10, tzinfo=_tz.utc).timestamp() * 1000)
        total = analytics.sum_funding_income('bingx', 'TEST-USDT', since_ms)
        self.assertAlmostEqual(total, -1.0, places=9)  # −1.5 + 0.5, REALIZED_PNL ignored

    def test_position_funding_reads_local_without_network(self):
        from datetime import datetime as _dt, timezone as _tz
        since_ms = int(_dt(2026, 12, 10, tzinfo=_tz.utc).timestamp() * 1000)
        # Rows exist → no fallback fetch (network would fail/return 0 anyway).
        total = position_funding_pnl('bingx', 'TEST-USDT', since_ms)
        self.assertAlmostEqual(total, -1.0, places=9)

    def test_zero_on_bad_args(self):
        self.assertEqual(position_funding_pnl('', '', 0), 0.0)


if __name__ == '__main__':
    unittest.main()
