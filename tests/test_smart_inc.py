#!/usr/bin/env python3
"""Tests for the smart-inc mode (BingX + Bybit sizing helpers).

Run with the service interpreter:
    .venv/bin/python tests/test_smart_inc.py
"""
from __future__ import annotations

import copy
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'app'))

import analytics  # noqa: E402
import execution  # noqa: E402
from execution import (
    smart_inc_max_multiplier,
    smart_inc_multiplier,
    smart_inc_avg_tol,
    smart_inc_t_step,
    smart_inc_wind_tal,
    smart_inc_wind_multiplier,
    smart_inc_hook_mult,
    smart_inc_effective_tal,
    smart_inc_effective_window,
    rf_smart_inc_window,
    rf_price_outside_window,
    smart_inc_avg_tol_allowed,
    smart_inc_required_add_qty,
    smart_inc_open_qty,
    smart_inc_required_add_usdt,
    smart_inc_tf_minutes,
    cell_open_limit_usdt,
    cap_open_add_to_limit,
    _bingx_order_status,
)  # noqa: E402


class CellOpenLimitTest(unittest.TestCase):
    def test_parse_limit(self):
        self.assertIsNone(cell_open_limit_usdt({}))
        self.assertIsNone(cell_open_limit_usdt({'limit': ''}))
        self.assertIsNone(cell_open_limit_usdt({'limit': '0'}))
        self.assertEqual(cell_open_limit_usdt({'limit': '5000'}), 5000.0)

    def test_off_when_no_limit(self):
        r = cap_open_add_to_limit(1000, 'usdt', 3.5, 0, None)
        self.assertEqual(r['action'], 'ok')
        self.assertEqual(r['qty'], 1000)

    def test_order_within_limit_ok(self):
        # limit 5000, order 3000 → ok (even with existing position)
        r = cap_open_add_to_limit(3000, 'usdt', 3.5, 4000, 5000)
        self.assertEqual(r['action'], 'ok')
        self.assertEqual(r['qty'], 3000)
        self.assertAlmostEqual(r['orderNotional'], 3000.0, places=6)

    def test_order_over_limit_skips(self):
        # limit 5000, order 6000 → skip (no partial cap)
        r = cap_open_add_to_limit(6000, 'usdt', 3.5, 0, 5000)
        self.assertEqual(r['action'], 'skip')
        self.assertEqual(r['reason'], 'limit_reached')
        self.assertAlmostEqual(r['orderNotional'], 6000.0, places=6)

    def test_equal_to_limit_ok(self):
        r = cap_open_add_to_limit(5000, 'usdt', 3.5, 0, 5000)
        self.assertEqual(r['action'], 'ok')

    def test_contracts_over_limit_skips(self):
        # 3000 contracts × mark 2.5 = 7500 > limit 5000 → skip
        r = cap_open_add_to_limit(3000, 'contracts', 2.5, 0, 5000)
        self.assertEqual(r['action'], 'skip')
        self.assertEqual(r['reason'], 'limit_reached')

    def test_contracts_within_limit_ok(self):
        # 1000 × 2.5 = 2500 ≤ 5000 → ok
        r = cap_open_add_to_limit(1000, 'contracts', 2.5, 0, 5000)
        self.assertEqual(r['action'], 'ok')

    def test_contracts_no_mark_allows(self):
        r = cap_open_add_to_limit(100, 'contracts', 0, 0, 5000)
        self.assertEqual(r['action'], 'ok')
        self.assertEqual(r.get('note'), 'no_mark_for_limit')


class SmartIncAvgTolTest(unittest.TestCase):
    def test_empty_is_none(self):
        self.assertIsNone(smart_inc_avg_tol({}))
        self.assertIsNone(smart_inc_avg_tol({'smartIncTol': ''}))
        self.assertIsNone(smart_inc_avg_tol({'smartIncTol': None}))

    def test_positive_float(self):
        self.assertEqual(smart_inc_avg_tol({'smartIncTol': '0.01'}), 0.01)
        self.assertEqual(smart_inc_avg_tol({'smartIncTol': '10'}), 10.0)
        # '%' values are invalid for absolute price steps (footgun: '0.5%' != 0.5 abs).
        self.assertIsNone(smart_inc_avg_tol({'smartIncTol': '10%'}))

    def test_zero_or_invalid(self):
        self.assertIsNone(smart_inc_avg_tol({'smartIncTol': '0'}))
        self.assertIsNone(smart_inc_avg_tol({'smartIncTol': 'abc'}))


class SmartIncTStepTest(unittest.TestCase):
    """Cell tStep is the base for hook tal/w_tal multipliers."""

    def test_tstep_preferred(self):
        self.assertEqual(smart_inc_t_step({'tStep': '0.002', 'smartIncTol': '9'}), 0.002)

    def test_legacy_smartIncTol_fallback(self):
        self.assertEqual(smart_inc_t_step({'smartIncTol': '0.003'}), 0.003)

    def test_empty_none(self):
        self.assertIsNone(smart_inc_t_step({}))
        self.assertIsNone(smart_inc_t_step({'tStep': '0', 'smartIncTol': ''}))


class SmartIncWindTalTest(unittest.TestCase):
    """Cell w_tal / Wind_tal = informational last webhook multiplier."""

    def test_empty_is_none(self):
        self.assertIsNone(smart_inc_wind_tal({}))
        self.assertIsNone(smart_inc_wind_tal({'w_tal': '', 'Wind_tal': ''}))
        self.assertIsNone(smart_inc_wind_tal({'Wind_tal': None}))

    def test_positive_float(self):
        self.assertEqual(smart_inc_wind_tal({'w_tal': '2.5'}), 2.5)
        self.assertEqual(smart_inc_wind_tal({'Wind_tal': '10'}), 10.0)
        # '%' values are invalid for absolute price steps.
        self.assertIsNone(smart_inc_wind_tal({'Wind_tal': '0.005%'}))

    def test_zero_or_invalid(self):
        self.assertIsNone(smart_inc_wind_tal({'w_tal': '0'}))
        self.assertIsNone(smart_inc_wind_tal({'Wind_tal': 'abc'}))


class SmartIncWindMultiplierTest(unittest.TestCase):
    """Webhook w_tal / tal are multipliers from tStep."""

    def test_from_payload(self):
        self.assertEqual(smart_inc_wind_multiplier({'w_tal': 2.5}), 2.5)
        self.assertEqual(smart_inc_hook_mult({'tal': 3}, 'tal'), 3.0)
        # '%' values are invalid for hook multipliers (silent abs conversion).
        self.assertIsNone(smart_inc_hook_mult({'w_tal': '2.5%'}, 'w_tal'))

    def test_missing_or_invalid(self):
        self.assertIsNone(smart_inc_wind_multiplier({}))
        self.assertIsNone(smart_inc_wind_multiplier({'w_tal': None}))
        self.assertIsNone(smart_inc_wind_multiplier({'w_tal': '0'}))
        self.assertIsNone(smart_inc_wind_multiplier({'w_tal': 'abc'}))
        self.assertIsNone(smart_inc_wind_multiplier(None))
        self.assertIsNone(smart_inc_hook_mult({}, 'tal'))


class SmartIncEffectiveWindowTest(unittest.TestCase):
    """Scheme A: tal_eff = hook.tal × tStep; wind = hook.w_tal × tStep."""

    def test_effective_tal(self):
        # tStep=0.002, hook tal=3 → 0.006
        self.assertAlmostEqual(
            smart_inc_effective_tal(0.002, {'tal': 3}), 0.006, places=9)

    def test_effective_window_from_tstep(self):
        # tStep=0.002, hook w_tal=2.5 → 0.005 (each from base)
        self.assertAlmostEqual(
            smart_inc_effective_window(0.002, {'w_tal': 2.5}), 0.005, places=9)

    def test_no_tstep_or_no_mult_is_none(self):
        self.assertIsNone(smart_inc_effective_tal(None, {'tal': 2}))
        self.assertIsNone(smart_inc_effective_tal(0.002, {}))
        self.assertIsNone(smart_inc_effective_window(None, {'w_tal': 2.5}))
        self.assertIsNone(smart_inc_effective_window(0.002, {'w_tal': 0}))
        self.assertIsNone(smart_inc_effective_window(0.002, {}))
        self.assertIsNone(smart_inc_effective_window(0.002, None))
        # mult=1 is valid: equals tStep
        self.assertAlmostEqual(smart_inc_effective_window(0.002, {'w_tal': 1}), 0.002, places=9)
        self.assertAlmostEqual(smart_inc_effective_tal(0.002, {'tal': 1}), 0.002, places=9)


class RfSmartIncWindowTest(unittest.TestCase):
    """alor/finam gate: wind = w_tal × tStep (hook mult wins over cell)."""

    def test_hook_w_tal_times_cell_tstep(self):
        dest = {'tStep': 1.5}
        self.assertAlmostEqual(rf_smart_inc_window(dest, {'w_tal': 3}), 4.5, places=9)

    def test_cell_w_tal_when_no_hook(self):
        dest = {'tStep': 2.0, 'w_tal': 2.5}
        self.assertAlmostEqual(rf_smart_inc_window(dest, {}), 5.0, places=9)
        self.assertAlmostEqual(rf_smart_inc_window(dest, {'w_tal': None}), 5.0, places=9)

    def test_legacy_smart_inc_tol_base(self):
        dest = {'smartIncTol': 0.5, 'w_tal': 4}
        self.assertAlmostEqual(rf_smart_inc_window(dest, {}), 2.0, places=9)

    def test_gate_off_without_tstep_or_w(self):
        self.assertIsNone(rf_smart_inc_window({}, {'w_tal': 3}))
        self.assertIsNone(rf_smart_inc_window({'tStep': 1.5}, {}))
        self.assertIsNone(rf_smart_inc_window({'tStep': 1.5, 'w_tal': 0}, {}))
        self.assertIsNone(rf_smart_inc_window(None, {'w_tal': 2}))


class RfPriceWindowTest(unittest.TestCase):
    """Current price vs LAST FILL (not average): inside → skip, outside → execute."""

    def test_amd_finam_0800_case_must_skip(self):
        # Live bug case: mark=425.97, last_fill=424.22, wind=10 → inside → skip
        self.assertFalse(rf_price_outside_window(425.97, 424.22, 10.0))

    def test_outside_window_executes(self):
        self.assertTrue(rf_price_outside_window(425.97, 400.0, 10.0))
        self.assertTrue(rf_price_outside_window(440.0, 424.22, 10.0))

    def test_boundary_inside_or_equal_skips(self):
        # gap == wind → inside (not strictly outside)
        self.assertFalse(rf_price_outside_window(434.22, 424.22, 10.0))
        self.assertTrue(rf_price_outside_window(434.23, 424.22, 10.0))

    def test_fail_closed_on_missing_data(self):
        self.assertFalse(rf_price_outside_window(None, 424.22, 10.0))
        self.assertFalse(rf_price_outside_window(425.97, None, 10.0))
        self.assertFalse(rf_price_outside_window(425.97, 424.22, None))
        self.assertFalse(rf_price_outside_window('x', 424.22, 10.0))
        self.assertFalse(rf_price_outside_window(0, 0, 10.0))


class SmartIncAvgTolAllowedTest(unittest.TestCase):
    """Gate: avg_tol only when |avg−mark| > effective window (or gate off)."""

    def test_gate_off_always_allowed(self):
        self.assertTrue(smart_inc_avg_tol_allowed(3.50, 3.53, None))
        self.assertTrue(smart_inc_avg_tol_allowed(3.50, 3.53, 0))

    def test_within_window_blocks(self):
        # window=0.005, gap=0.003 → blocked
        self.assertFalse(smart_inc_avg_tol_allowed(3.500, 3.503, 0.005))
        # boundary gap == wind → blocked (only strictly outside runs)
        self.assertFalse(smart_inc_avg_tol_allowed(3.500, 3.505, 0.005))

    def test_outside_window_allows(self):
        # window=0.005, gap=0.006 → allowed (tal still applies after)
        self.assertTrue(smart_inc_avg_tol_allowed(3.500, 3.506, 0.005))

    def test_abs_gap_both_sides(self):
        self.assertFalse(smart_inc_avg_tol_allowed(3.510, 3.508, 0.005))
        self.assertTrue(smart_inc_avg_tol_allowed(3.520, 3.508, 0.005))

    def test_bad_inputs_allow(self):
        # Fail-open: no avg/mark → don't block the rest of smart-inc
        self.assertTrue(smart_inc_avg_tol_allowed(0, 3.5, 0.005))
        self.assertTrue(smart_inc_avg_tol_allowed('x', 3.5, 0.005))


class SmartIncRequiredAddQtyTest(unittest.TestCase):
    """Gas example: P=3.528, tol=0.01 → LONG skip if A≤3.538; SHORT skip if A≥3.518."""

    def test_long_already_in_range_skips(self):
        # A=3.53, P=3.528, tol=0.01 → A ≤ P+tol → 0
        self.assertEqual(
            smart_inc_required_add_qty(10, 3.53, 3.528, 'long', 0.01), 0.0)

    def test_long_needs_add(self):
        # A=3.60, P=3.528, tol=0.01 → need = 10*(3.60-3.528-0.01)/0.01 = 62
        need = smart_inc_required_add_qty(10, 3.60, 3.528, 'long', 0.01)
        self.assertAlmostEqual(need, 62.0, places=6)

    def test_short_already_in_range_skips(self):
        # A=3.52, P=3.528, tol=0.01 → A ≥ P-tol → 0
        self.assertEqual(
            smart_inc_required_add_qty(10, 3.52, 3.528, 'short', 0.01), 0.0)

    def test_short_needs_add(self):
        # A=3.40, P=3.528, tol=0.01 → need = 10*(3.528-0.01-3.40)/0.01 = 118
        need = smart_inc_required_add_qty(10, 3.40, 3.528, 'short', 0.01)
        self.assertAlmostEqual(need, 118.0, places=6)

    def test_gold_tol_10(self):
        # XAU: P=3800, A=3850, tol=10 → need = Q*(3850-3800-10)/10 = 4*Q
        need = smart_inc_required_add_qty(10, 3850, 3800, 'long', 10.0)
        self.assertAlmostEqual(need, 40.0, places=6)

    def test_long_avg_below_mark_outside_tol_catches_up(self):
        # NG1 2026-11-03: A=2.871, P=2.885, tol=0.005, |gap|=0.014 > tol
        # Old one-sided formula returned 0 → hours ×22 = 1100 USDT blow-up.
        need = smart_inc_required_add_qty(17.403, 2.871, 2.885, 'long', 0.005)
        self.assertGreater(need, 0.0)

    def test_short_avg_above_mark_outside_tol_catches_up(self):
        need = smart_inc_required_add_qty(10, 3.60, 3.50, 'short', 0.01)
        self.assertGreater(need, 0.0)

    def test_abs_gap_boundary(self):
        # |A-P| == tol → still in range (float noise: use almostEqual)
        self.assertAlmostEqual(
            smart_inc_required_add_qty(10, 3.538, 3.528, 'long', 0.01), 0.0, places=9)
        self.assertAlmostEqual(
            smart_inc_required_add_qty(10, 3.518, 3.528, 'short', 0.01), 0.0, places=9)

    def test_bad_inputs(self):
        self.assertIsNone(smart_inc_required_add_qty(0, 3.5, 3.528, 'long', 0.01))
        self.assertIsNone(smart_inc_required_add_qty(10, 0, 3.528, 'long', 0.01))
        self.assertIsNone(smart_inc_required_add_qty(10, 3.5, 0, 'long', 0.01))
        self.assertIsNone(smart_inc_required_add_qty(10, 3.5, 3.528, '', 0.01))
        self.assertIsNone(smart_inc_required_add_qty(10, 3.5, 3.528, 'long', None))


class SmartIncOpenQtyTest(unittest.TestCase):
    """need is always contracts; open/add order may be USDT notional."""

    def test_usdt_open_multiplies_by_mark(self):
        # 199.906 contracts @ 3.575 → ~714.66 USDT (bug was quoteOrderQty=199.9)
        self.assertAlmostEqual(smart_inc_open_qty(199.906, 3.575, 'usdt'), 199.906 * 3.575, places=6)

    def test_contracts_open_passthrough(self):
        self.assertEqual(smart_inc_open_qty(199.906, 3.575, 'contracts'), 199.906)

    def test_quote_aliases(self):
        self.assertAlmostEqual(smart_inc_open_qty(10, 2.0, 'quote'), 20.0)
        self.assertAlmostEqual(smart_inc_open_qty(10, 2.0, 'notional'), 20.0)

    def test_zero_mark_falls_back_to_contracts(self):
        self.assertEqual(smart_inc_open_qty(50, 0, 'usdt'), 50.0)

    def test_user_halving_example(self):
        # M=400 USDT, gap=0.04, tol=0.02 → need_contracts * mark = M*(gap/tol-1)=400
        # Q=110.2 contracts @3.63, A=P-0.04, P=3.63, tol=0.02
        Q, P, tol = 110.2, 3.63, 0.02
        A = P - 0.04
        need = smart_inc_required_add_qty(Q, A, P, 'short', tol)
        usdt = smart_inc_open_qty(need, P, 'usdt')
        self.assertAlmostEqual(usdt, 400.0, delta=5.0)


class SmartIncRequiredAddUsdtTest(unittest.TestCase):
    def test_gas_short_usdt_direct(self):
        # live case: Q=156.05, A=3.607, P=3.648, tol=0.016 → ~889.48 USDT
        usdt = smart_inc_required_add_usdt(156.05, 3.607, 3.648, 'short', 0.016)
        self.assertAlmostEqual(usdt, 889.485, places=3)

    def test_in_range_is_zero(self):
        self.assertEqual(smart_inc_required_add_usdt(100, 3.55, 3.56, 'short', 0.02), 0.0)

    def test_halving_from_notional(self):
        # Q*P=400, gap=0.04, tol=0.02 → N=400
        Q, P, tol = 400 / 3.63, 3.63, 0.02
        usdt = smart_inc_required_add_usdt(Q, P - 0.04, P, 'short', tol)
        self.assertAlmostEqual(usdt, 400.0, delta=1.0)

    def test_bad_inputs_none(self):
        self.assertIsNone(smart_inc_required_add_usdt(0, 3.5, 3.6, 'short', 0.01))
        self.assertIsNone(smart_inc_required_add_usdt(10, 3.5, 3.6, 'long', None))


class BingxOrderStatusTest(unittest.TestCase):
    def test_cancelled_british_normalizes(self):
        self.assertEqual(_bingx_order_status({'status': 'CANCELLED'}), 'CANCELED')
        self.assertEqual(_bingx_order_status({'status': 'canceled'}), 'CANCELED')
        self.assertEqual(_bingx_order_status({'status': 'NEW'}), 'NEW')
        self.assertEqual(_bingx_order_status({'status': 'FILLED'}), 'FILLED')


class SmartIncMultiplierTest(unittest.TestCase):
    def setUp(self):
        self._saved = {}
        for k in (
            'BINGX_SMART_INC_MAX_MULTIPLIER', 'BYBIT_SMART_INC_MAX_MULTIPLIER',
            'BINGX_SMART_INC_RESTART_HOURS', 'BYBIT_SMART_INC_RESTART_HOURS',
            'SMART_INC_MAX_MULTIPLIER', 'SMART_INC_RESTART_HOURS',
        ):
            self._saved[k] = os.environ.pop(k, None)

    def tearDown(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def test_no_history_means_start(self):
        self.assertEqual(smart_inc_multiplier(None), 1)

    def test_same_bar_is_zero(self):
        self.assertEqual(smart_inc_multiplier(0), 0)
        self.assertEqual(smart_inc_multiplier(0.99), 0)

    def test_bars_map_to_multiplier(self):
        self.assertEqual(smart_inc_multiplier(1), 1)
        self.assertEqual(smart_inc_multiplier(5), 5)
        self.assertEqual(smart_inc_multiplier(35.9), 35)

    def test_restart_window_resets_to_one(self):
        # default restart bars = 36 when env cleared
        self.assertEqual(smart_inc_multiplier(36), 1)
        self.assertEqual(smart_inc_multiplier(100), 1)

    def test_cap_from_settings(self):
        os.environ['BINGX_SMART_INC_MAX_MULTIPLIER'] = '10'
        try:
            self.assertEqual(smart_inc_max_multiplier('bingx'), 10)
            self.assertEqual(smart_inc_multiplier(25, 'bingx'), 10)
        finally:
            os.environ.pop('BINGX_SMART_INC_MAX_MULTIPLIER', None)

    def test_cap_floor_and_invalid_fallback(self):
        os.environ['BINGX_SMART_INC_MAX_MULTIPLIER'] = '0'
        try:
            self.assertEqual(smart_inc_max_multiplier('bingx'), 1)
        finally:
            os.environ.pop('BINGX_SMART_INC_MAX_MULTIPLIER', None)
        os.environ['BINGX_SMART_INC_MAX_MULTIPLIER'] = 'abc'
        os.environ.pop('SMART_INC_MAX_MULTIPLIER', None)
        try:
            # invalid per-broker + no legacy → field default 36
            self.assertEqual(smart_inc_max_multiplier('bingx'), 36)
        finally:
            os.environ.pop('BINGX_SMART_INC_MAX_MULTIPLIER', None)

    def test_per_broker_keys_independent(self):
        os.environ['BINGX_SMART_INC_MAX_MULTIPLIER'] = '7'
        os.environ['BYBIT_SMART_INC_MAX_MULTIPLIER'] = '3'
        try:
            self.assertEqual(smart_inc_max_multiplier('bingx'), 7)
            self.assertEqual(smart_inc_max_multiplier('bybit'), 3)
        finally:
            os.environ.pop('BINGX_SMART_INC_MAX_MULTIPLIER', None)
            os.environ.pop('BYBIT_SMART_INC_MAX_MULTIPLIER', None)


class SmartIncTfMinutesTest(unittest.TestCase):
    def test_default_is_60(self):
        self.assertEqual(smart_inc_tf_minutes({}), 60)
        self.assertEqual(smart_inc_tf_minutes({'smartIncTf': ''}), 60)
        self.assertEqual(smart_inc_tf_minutes(None), 60)

    def test_valid_values(self):
        for v in (1, 5, 8, 10, 15, 20, 60, 280, 1440):
            self.assertEqual(smart_inc_tf_minutes({'smartIncTf': v}), v)
            self.assertEqual(smart_inc_tf_minutes({'smartIncTf': str(v)}), v)

    def test_invalid_falls_back(self):
        self.assertEqual(smart_inc_tf_minutes({'smartIncTf': 'abc'}), 60)
        self.assertEqual(smart_inc_tf_minutes({'smartIncTf': 0}), 60)


class BarsSinceLastFillTest(unittest.TestCase):
    """Bucketed TF-bar difference against a temp analytics DB."""

    def setUp(self):
        fd, self.db_path = tempfile.mkstemp(suffix='.sqlite3')
        os.close(fd)
        self._orig_path = analytics.ANALYTICS_DB_PATH
        analytics.ANALYTICS_DB_PATH = Path(self.db_path)
        conn = sqlite3.connect(self.db_path)
        conn.executescript(analytics.SCHEMA_SQL)
        conn.commit()
        conn.close()

    def tearDown(self):
        analytics.ANALYTICS_DB_PATH = self._orig_path
        os.unlink(self.db_path)

    def _insert_fill(self, observed_at: str, fill_id: str = 'f1', signal_received_at: str = '', signal_id: str = 'sig1'):
        conn = sqlite3.connect(self.db_path)
        if signal_id and not signal_id.startswith('exchange-sync:'):
            conn.execute(
                'INSERT OR IGNORE INTO signals(signal_id, received_at, origin) VALUES(?, ?, ?)',
                (signal_id, signal_received_at or observed_at, 'webhook'),
            )
        conn.execute(
            'INSERT INTO fills(fill_id, signal_id, execution_id, phase, observed_at, broker, symbol, venue, side, qty, price) '
            'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
            (fill_id, signal_id, 'exec1', 'primary', observed_at, 'bingx', 'TEST-USDT', 'swap', 'buy', 1, 1),
        )
        conn.commit()
        conn.close()

    def test_no_history_returns_none(self):
        self.assertIsNone(analytics.bars_since_last_fill('bingx', 'TEST-USDT', 60))

    def test_missing_args_return_none(self):
        self.assertIsNone(analytics.bars_since_last_fill('', 'TEST-USDT', 60))
        self.assertIsNone(analytics.bars_since_last_fill('bingx', '', 60))
        self.assertIsNone(analytics.bars_since_last_fill('bingx', 'TEST-USDT', 0))

    def test_fill_in_current_bar_is_zero(self):
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc)
        # Align to 15m bucket start so now and fill share the same bar.
        step = 15 * 60
        bucket_start = now.replace(minute=(now.minute // 15) * 15, second=0, microsecond=0)
        self._insert_fill(bucket_start.isoformat())
        got = analytics.bars_since_last_fill('bingx', 'TEST-USDT', 15)
        self.assertEqual(got, 0.0)

    def test_two_bars_ago_is_two(self):
        from datetime import datetime, timedelta, timezone
        now = datetime.now(timezone.utc)
        step = timedelta(minutes=15)
        fill = now - (2 * step) + timedelta(seconds=1)  # still in the bar 2 steps back
        # Truncate fill to its 15m bucket start so bucket index difference is exactly 2
        fill_bucket = fill.replace(minute=(fill.minute // 15) * 15, second=0, microsecond=0)
        # If fill_bucket + 2*step is still <= now's bucket, difference is 2
        self._insert_fill(fill_bucket.isoformat())
        got = analytics.bars_since_last_fill('bingx', 'TEST-USDT', 15)
        want = float(max(0, int(now.timestamp() // (15 * 60)) - int(fill_bucket.timestamp() // (15 * 60))))
        self.assertEqual(got, want)

    def test_delayed_fill_uses_signal_time_not_fill_time(self):
        """Fill executed late into next bar must not same-bar-skip the new-bar signal.

        Absolute 5m buckets: signal A at 13:53 (bucket 13:50), fill delayed to
        13:56 (bucket 13:55), signal B at 13:57 (bucket 13:55).
        Using fill time → same bucket → 0 (wrong skip).
        Using signal A time → different buckets → 1 (correct).
        """
        self._insert_fill(
            observed_at='2026-11-30T13:56:00+00:00',
            signal_received_at='2026-11-30T13:53:00+00:00',
            signal_id='sigA',
            fill_id='fDelayed',
        )
        got = analytics.bars_since_last_fill(
            'bingx', 'TEST-USDT', 5,
            signal_time='2026-11-30T13:57:00+00:00',
        )
        self.assertEqual(got, 1.0)

    def test_same_signal_bar_still_zero(self):
        self._insert_fill(
            observed_at='2026-11-30T13:56:30+00:00',
            signal_received_at='2026-11-30T13:52:00+00:00',
            signal_id='sigA',
            fill_id='f1',
        )
        # Current signal still in same absolute bar as signal A (13:50–13:55)
        got = analytics.bars_since_last_fill(
            'bingx', 'TEST-USDT', 5,
            signal_time='2026-11-30T13:54:00+00:00',
        )
        self.assertEqual(got, 0.0)

    def test_manual_fill_does_not_reset_counter(self):
        """Manual exchange-UI fills (exchange-sync) must not touch WHR's bars."""
        # WHR fill at 13:20 (bucket 13:20)
        self._insert_fill(
            observed_at='2026-11-30T13:20:00+00:00',
            signal_received_at='2026-11-30T13:20:00+00:00',
            signal_id='sigWHR',
            fill_id='fWHR',
        )
        # Manual fill in the CURRENT bar (13:56 → bucket 13:55) via exchange UI
        self._insert_fill(
            observed_at='2026-11-30T13:56:00+00:00',
            fill_id='fManual',
            signal_id='exchange-sync:bingx:TEST-USDT',
        )
        got = analytics.bars_since_last_fill(
            'bingx', 'TEST-USDT', 5,
            signal_time='2026-11-30T13:57:00+00:00',
        )
        # 13:20 → 13:55 = 7 buckets; manual fill ignored (would be 0 otherwise).
        self.assertEqual(got, 7.0)


class HoursSinceLastFillTest(unittest.TestCase):
    """Legacy hour-bucket helper still works (default TF path / tests)."""

    def setUp(self):
        fd, self.db_path = tempfile.mkstemp(suffix='.sqlite3')
        os.close(fd)
        self._orig_path = analytics.ANALYTICS_DB_PATH
        analytics.ANALYTICS_DB_PATH = Path(self.db_path)
        conn = sqlite3.connect(self.db_path)
        conn.executescript(analytics.SCHEMA_SQL)
        conn.commit()
        conn.close()

    def tearDown(self):
        analytics.ANALYTICS_DB_PATH = self._orig_path
        os.unlink(self.db_path)

    def _insert_fill(self, observed_at: str, fill_id: str = 'f1'):
        conn = sqlite3.connect(self.db_path)
        conn.execute(
            'INSERT INTO fills(fill_id, signal_id, execution_id, phase, observed_at, broker, symbol, venue, side, qty, price) '
            "VALUES (?, 'sig1', 'exec1', 'primary', ?, 'bingx', 'TEST-USDT', 'swap', 'buy', 1, 1)",
            (fill_id, observed_at),
        )
        conn.commit()
        conn.close()

    def test_no_history_returns_none(self):
        self.assertIsNone(analytics.hours_since_last_fill('bingx', 'TEST-USDT'))

    def test_fill_in_current_hour_is_zero(self):
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc)
        same_hour = now.replace(minute=0, second=0, microsecond=0)
        self._insert_fill(same_hour.isoformat())
        self.assertEqual(analytics.hours_since_last_fill('bingx', 'TEST-USDT'), 0.0)


class FakeBingXBroker:
    """Minimal fake: dry-run path only needs prepare + position mode."""

    last_prepared_qty = None
    last_qty_kind = None

    def __init__(self, *args, **kwargs):
        pass

    def prepare_limit_order(self, symbol, side, qty, price=None, qty_kind='contracts'):
        FakeBingXBroker.last_prepared_qty = qty
        FakeBingXBroker.last_qty_kind = qty_kind
        return {
            'price': price or 100,
            'symbol': symbol,
            'side': side,
            'quantity': qty,
            'quoteOrderQty': qty,
            'contract': {
                'symbol': symbol,
                'pricePrecision': 2,
                'quantityPrecision': 3,
                'asset': 'USDT',
                'displayName': 'TEST',
            },
            'bookTicker': {},
            'depthPlan': {},
        }

    def get_position_mode(self):
        return {'data': {'dualSidePosition': 'true'}}


class ExecuteBingXSmartIncTest(unittest.TestCase):
    """_execute_bingx sizing: multiplier applies, same-bar skips."""

    def setUp(self):
        self._orig_broker = execution.BingXBroker
        self._orig_bars = execution.bars_since_last_fill
        execution.BingXBroker = FakeBingXBroker
        FakeBingXBroker.last_prepared_qty = None

    def tearDown(self):
        execution.BingXBroker = self._orig_broker
        execution.bars_since_last_fill = self._orig_bars
        os.environ.pop('SMART_INC_MAX_MULTIPLIER', None)

    def _destination(self, **extra):
        dest = {
            'broker': 'bingx',
            'symbol': 'TEST-USDT',
            'signalMode': 'target-direction',
            'qtyMode': 'fixed',
            'qty': 75,
            'qtyKind': 'usdt',
            'openQtyKind': 'usdt',
            'smartInc': True,
            'executionMode': 'maker',
            'dryRun': True,
        }
        dest.update(extra)
        return dest

    def _payload(self, side='2short'):
        return {'sourceTicker': 'SRC', 'side': side, 'qty': 1}

    def test_multiplier_scales_quantity(self):
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 5.0
        import asyncio
        result = asyncio.run(execution._execute_bingx(self._payload(), self._destination()))
        self.assertNotIn('skipped', result)
        self.assertEqual(result['request']['smartInc']['multiplier'], 5)
        self.assertEqual(result['request']['smartInc']['baseQty'], 75)
        self.assertEqual(result['request']['smartInc']['mode'], 'bars')
        self.assertEqual(result['request']['smartInc']['tf'], 60)
        self.assertEqual(FakeBingXBroker.last_prepared_qty, 375)
        self.assertEqual(FakeBingXBroker.last_qty_kind, 'usdt')

    def test_same_bar_skips_without_touching_exchange(self):
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 0.0

        class ExplodingBroker:
            def __init__(self, *a, **k):
                raise AssertionError('exchange client must not be created on skip')

        execution.BingXBroker = ExplodingBroker
        import asyncio
        result = asyncio.run(execution._execute_bingx(self._payload(), self._destination()))
        self.assertTrue(result.get('skipped'))
        self.assertEqual(result['results']['reason'], 'smart_inc_same_bar')
        self.assertEqual(result['request']['smartInc']['multiplier'], 0)
        self.assertEqual(result['request']['stage'], 'smart_inc_skip')

    def test_no_history_uses_base_qty(self):
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: None
        import asyncio
        result = asyncio.run(execution._execute_bingx(self._payload(), self._destination()))
        self.assertNotIn('skipped', result)
        self.assertEqual(result['request']['smartInc']['multiplier'], 1)
        self.assertEqual(FakeBingXBroker.last_prepared_qty, 75)

    def test_restart_window_uses_base_qty(self):
        # Pin env — user's .env may set BINGX_SMART_INC_RESTART_HOURS to any value.
        saved = {k: os.environ.get(k) for k in (
            'BINGX_SMART_INC_RESTART_HOURS', 'BINGX_SMART_INC_MAX_MULTIPLIER')}
        os.environ['BINGX_SMART_INC_RESTART_HOURS'] = '36'
        os.environ['BINGX_SMART_INC_MAX_MULTIPLIER'] = '80'
        try:
            execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 40.0
            import asyncio
            result = asyncio.run(execution._execute_bingx(self._payload(), self._destination()))
            self.assertEqual(result['request']['smartInc']['multiplier'], 1)
        finally:
            for key, value in saved.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value

    def test_cap_from_settings_applied(self):
        saved = os.environ.get('BINGX_SMART_INC_MAX_MULTIPLIER')
        os.environ['BINGX_SMART_INC_MAX_MULTIPLIER'] = '3'
        try:
            execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 20.0
            import asyncio
            result = asyncio.run(execution._execute_bingx(self._payload(), self._destination()))
            self.assertEqual(result['request']['smartInc']['multiplier'], 3)
            self.assertEqual(FakeBingXBroker.last_prepared_qty, 225)
        finally:
            if saved is None:
                os.environ.pop('BINGX_SMART_INC_MAX_MULTIPLIER', None)
            else:
                os.environ['BINGX_SMART_INC_MAX_MULTIPLIER'] = saved

    def test_flag_off_leaves_quantity_untouched(self):
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 10.0
        import asyncio
        result = asyncio.run(execution._execute_bingx(self._payload(), self._destination(smartInc=False)))
        self.assertNotIn('smartInc', result['request'])
        self.assertEqual(FakeBingXBroker.last_prepared_qty, 75)

    def test_step_side_not_multiplied(self):
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 10.0
        import asyncio
        dest = self._destination(signalMode='step-side', qtyKind='contracts', openQtyKind='contracts')
        dest.pop('smartInc')
        dest['smartInc'] = True
        result = asyncio.run(execution._execute_bingx(self._payload(side='sell'), dest))
        self.assertNotIn('smartInc', result['request'])
        self.assertEqual(FakeBingXBroker.last_prepared_qty, 75)

    def test_cell_tf_passed_to_bars_helper(self):
        seen = {}
        def _bars(b, s, tf, signal_time=None):
            seen['tf'] = tf
            seen['signal_time'] = signal_time
            return 2.0
        execution.bars_since_last_fill = _bars
        import asyncio
        result = asyncio.run(execution._execute_bingx(
            self._payload(), self._destination(smartIncTf=15)))
        self.assertEqual(seen.get('tf'), 15)
        self.assertEqual(result['request']['smartInc']['tf'], 15)
        self.assertEqual(result['request']['smartInc']['multiplier'], 2)
        self.assertEqual(FakeBingXBroker.last_prepared_qty, 150)


class TwinFillLinkTest(unittest.TestCase):
    """Fix 5: journal links an exchange-sync twin instead of inserting a duplicate."""

    def setUp(self):
        fd, self.db_path = tempfile.mkstemp(suffix='.sqlite3')
        os.close(fd)
        self._orig_path = analytics.ANALYTICS_DB_PATH
        analytics.ANALYTICS_DB_PATH = Path(self.db_path)
        conn = sqlite3.connect(self.db_path)
        conn.executescript(analytics.SCHEMA_SQL)
        conn.execute(
            "INSERT INTO signals(signal_id, received_at, origin, source_ticker) "
            "VALUES ('exchange-sync:bingx:TEST-USDT', '2026-12-01T10:04:50+00:00', 'exchange_sync', 'TEST-USDT')"
        )
        conn.execute(
            "INSERT INTO executions(execution_id, signal_id, destination_index, received_at, broker, symbol, venue, side, status, dry_run) "
            "VALUES ('exchange:bingx:TEST-USDT', 'exchange-sync:bingx:TEST-USDT', 0, '2026-12-01T10:04:50+00:00', 'bingx', 'TEST-USDT', 'swap', '', 'exchange_sync', 0)"
        )
        conn.execute(
            "INSERT INTO fills(fill_id, signal_id, execution_id, phase, observed_at, broker, symbol, venue, side, qty, price, broker_order_id, source_type) "
            "VALUES ('exchange:bingx:TEST-USDT:o123:1', 'exchange-sync:bingx:TEST-USDT', 'exchange:bingx:TEST-USDT', "
            "'exchange_sync', '2026-12-01T10:04:50+00:00', 'bingx', 'TEST-USDT', 'swap', 'sell', 1, 100, 'o123', 'exchange_sync')"
        )
        conn.commit()
        conn.close()

    def tearDown(self):
        analytics.ANALYTICS_DB_PATH = self._orig_path
        os.unlink(self.db_path)

    def _conn(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def test_find_twin_by_order_id(self):
        conn = self._conn()
        try:
            fill = {
                'fill_id': 'job-1:order:primary:1:fill:1', 'broker_order_id': 'o123',
                'broker': 'bingx', 'symbol': 'TEST-USDT', 'side': 'sell', 'qty': 1, 'price': 100,
            }
            self.assertEqual(
                analytics._find_twin_fill_id(conn, fill),
                'exchange:bingx:TEST-USDT:o123:1',
            )
        finally:
            conn.close()

    def test_no_twin_on_qty_mismatch(self):
        conn = self._conn()
        try:
            fill = {
                'fill_id': 'x', 'broker_order_id': 'o123',
                'broker': 'bingx', 'symbol': 'TEST-USDT', 'side': 'sell', 'qty': 2, 'price': 100,
            }
            self.assertEqual(analytics._find_twin_fill_id(conn, fill), '')
        finally:
            conn.close()

    def test_record_execution_links_twin_without_duplicate(self):
        destination = {
            'broker': 'bingx', 'symbol': 'TEST-USDT', 'category': 'swap', 'qty': 1,
            'request': {
                'side': 'sell', 'qty': 1,
                'orderAttempts': [{
                    'attempt': 1, 'phase': 'primary', 'orderId': 'o123', 'finalStatus': 'FILLED',
                    'placedQty': 1, 'placedPrice': 100, 'executedQty': 1, 'remainingQty': '0',
                    'fills': [{
                        'qty': 1, 'price': 100, 'commission': 0.01, 'commissionCurrency': 'USDT',
                        'observedAt': '2026-12-01T10:05:10+00:00',
                    }],
                }],
            },
        }
        decision = {
            'jobId': 'job-1',
            'receivedAt': '2026-12-01T10:05:00+00:00',
            'payload': {'sourceTicker': 'SRC', 'side': '2short', 'qty': 1},
            'executionResult': {'destinations': [destination]},
        }
        analytics.record_execution_analytics(decision)
        conn = self._conn()
        try:
            rows = conn.execute(
                'SELECT fill_id, signal_id, source_type, order_local_id FROM fills'
            ).fetchall()
        finally:
            conn.close()
        self.assertEqual(len(rows), 1, f'duplicate fill inserted: {rows}')
        self.assertEqual(rows[0]['fill_id'], 'exchange:bingx:TEST-USDT:o123:1')
        self.assertEqual(rows[0]['signal_id'], 'job-1')
        self.assertNotEqual(rows[0]['source_type'], 'exchange_sync')


class FlipFakeBingXBroker:
    """Stateful fake for live flip paths: one LONG leg, close flips `closed`."""

    instances = []
    get_positions_failures_left = 0  # shared budget: raise in get_positions

    def __init__(self, *args, **kwargs):
        self.calls = []
        self.closed = False
        FlipFakeBingXBroker.instances.append(self)

    def prepare_limit_order(self, symbol, side, qty, price=None, qty_kind='contracts'):
        self.calls.append(('prepare', str(side).lower(), qty, qty_kind))
        return {
            'price': price or 100,
            'symbol': symbol,
            'side': side,
            'quantity': qty,
            'quoteOrderQty': qty,
            'qtyKind': qty_kind,
            'contract': {
                'symbol': symbol,
                'pricePrecision': 2,
                'quantityPrecision': 3,
                'asset': 'USDT',
                'displayName': 'TEST',
            },
            'bookTicker': {},
            'depthPlan': {},
        }

    def get_position_mode(self):
        return {'data': {'dualSidePosition': 'true'}}

    def set_position_mode(self, *args, **kwargs):
        return {'data': {'dualSidePosition': 'true'}}

    def get_positions(self, symbol=None):
        self.calls.append(('get_positions', symbol))
        if FlipFakeBingXBroker.get_positions_failures_left > 0:
            FlipFakeBingXBroker.get_positions_failures_left -= 1
            raise RuntimeError('probe down')
        if self.closed:
            return {'data': []}
        return {'data': [{
            'symbol': 'TESTUSDT',
            'positionSide': 'LONG',
            'positionAmt': '2',
            'positionValue': '220',
            'markPrice': '110',
            'entryPrice': '100',
            'avgPrice': '100',
            'unrealizedProfit': '20.0',
            'available': '2',
        }]}

    def place_limit_order(self, prepared, position_side=None, reduce_only=None, client_order_id=None, time_in_force=None):
        self.calls.append(('place', str(prepared.get('side')).lower(), str(position_side), bool(reduce_only)))
        if str(position_side or '').upper() == 'LONG':
            self.closed = True
        executed = prepared.get('quantity') or prepared.get('quoteOrderQty')
        return {'code': 0, 'msg': 'success', 'data': {'order': {
            'orderId': 'o1',
            'symbol': prepared.get('symbol'),
            'side': prepared.get('side'),
            'positionSide': position_side,
            'price': '100',
            'origQty': str(executed),
            'executedQty': str(executed),
            'avgPrice': '100',
            'status': 'FILLED',
            'type': 'LIMIT',
            'timeInForce': 'IOC',
            'reduceOnly': bool(reduce_only),
        }}}

    def get_order(self, symbol, order_id=None):
        return {'code': 0, 'data': {'order': {
            'orderId': order_id or 'o1',
            'status': 'FILLED',
            'origQty': '2',
            'executedQty': '2',
            'avgPrice': '100',
            'price': '100',
        }}}

    def cancel_order(self, symbol, order_id=None):
        return {'code': 0}

    def get_balance(self):
        return {'data': {'balance': [{'availableBalance': '1000', 'balance': '1000'}]}}

    def set_margin_type(self, symbol, margin_type):
        return {'code': 0}

    def adjust_isolated_margin(self, *args, **kwargs):
        return {'code': 0}


class ExecuteBingXFlipSkipTest(unittest.TestCase):
    """Fix 1: smart-inc skip suppresses only open; close/keep still runs.
    Fix 2: limit probe failure must not cancel the close."""

    def setUp(self):
        self._orig = {}
        for name in ('BingXBroker', 'bars_since_last_fill',
                     'open_lot_entry_fees', 'fetch_taker_fee_rate_pct', '_bingx_fetch_actual_fills',
                     'position_funding_pnl'):
            self._orig[name] = getattr(execution, name)
        execution.BingXBroker = FlipFakeBingXBroker
        execution.open_lot_entry_fees = lambda *a, **k: 0.0
        execution.fetch_taker_fee_rate_pct = lambda *a, **k: (0.05, 'test')
        execution._bingx_fetch_actual_fills = lambda *a, **k: {'fills': []}
        # No exchange funding fetch in unit tests (would hit live API + prod DB).
        execution.position_funding_pnl = lambda *a, **k: 0.0
        FlipFakeBingXBroker.instances = []
        FlipFakeBingXBroker.get_positions_failures_left = 0

    def tearDown(self):
        for name, fn in self._orig.items():
            setattr(execution, name, fn)

    def _destination(self, **extra):
        dest = {
            'broker': 'bingx',
            'symbol': 'TEST-USDT',
            'signalMode': 'target-direction',
            'targetDirection': 'short',
            'qtyMode': 'fixed',
            'qty': 75,
            'qtyKind': 'usdt',
            'openQtyKind': 'usdt',
            'smartInc': True,
            'executionMode': 'maker',
            'dryRun': False,
        }
        dest.update(extra)
        return dest

    def _payload(self, side='2short'):
        return {'sourceTicker': 'SRC', 'side': side, 'qty': 1}

    def _place_calls(self):
        return [c for inst in FlipFakeBingXBroker.instances for c in inst.calls if c[0] == 'place']

    def test_same_bar_live_closes_opposite_then_skips_open(self):
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 0.0
        import asyncio
        result = asyncio.run(execution._execute_bingx(self._payload(), self._destination()))
        places = self._place_calls()
        # Close of the opposite LONG leg must have been placed...
        self.assertTrue(any(p[2] == 'LONG' for p in places), f'no close placed: {places}')
        # ...and the SHORT open must NOT.
        self.assertFalse(any(p[2] == 'SHORT' for p in places), f'open placed: {places}')
        req = result['request']
        self.assertTrue(req.get('openSkippedBySmartInc'))
        self.assertEqual(req.get('nettingAction'), 'target_direction_close_opposite_then_open_target')
        self.assertEqual(req.get('skipReason'), 'smart_inc_same_bar')

    def test_same_bar_live_no_opposite_skips_open_only(self):
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 0.0
        FlipFakeBingXBroker.get_positions_failures_left = 0

        class FlatBroker(FlipFakeBingXBroker):
            def get_positions(self, symbol=None):
                self.calls.append(('get_positions', symbol))
                return {'data': []}

        execution.BingXBroker = FlatBroker
        import asyncio
        result = asyncio.run(execution._execute_bingx(self._payload(), self._destination()))
        self.assertEqual(self._place_calls(), [])
        self.assertTrue(result['request'].get('openSkippedBySmartInc'))
        self.assertEqual(result['results'].get('skipReason'), 'smart_inc_same_bar')

    def test_limit_probe_fail_still_closes(self):
        # Fix 2: probe raises → _has_opposite unknown → open_limit_skip must
        # still let the close run instead of early-returning limit_reached.
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 5.0
        FlipFakeBingXBroker.get_positions_failures_left = 1
        import asyncio
        result = asyncio.run(execution._execute_bingx(
            self._payload(), self._destination(limit=10)))
        places = self._place_calls()
        self.assertTrue(any(p[2] == 'LONG' for p in places), f'no close placed: {places}')
        self.assertFalse(any(p[2] == 'SHORT' for p in places), f'open placed: {places}')
        req = result['request']
        self.assertTrue(req.get('openSkippedByLimit'))
        self.assertEqual(req.get('nettingAction'), 'target_direction_close_opposite_then_open_target')

    def test_limit_no_opposite_still_skips_open(self):
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 5.0

        class FlatBroker(FlipFakeBingXBroker):
            def get_positions(self, symbol=None):
                self.calls.append(('get_positions', symbol))
                return {'data': []}

        execution.BingXBroker = FlatBroker
        import asyncio
        result = asyncio.run(execution._execute_bingx(
            self._payload(), self._destination(limit=10)))
        self.assertEqual(self._place_calls(), [])
        self.assertTrue(result['request'].get('openSkippedByLimit'))

    def test_hours_limit_measures_wire_usdt_not_contracts(self):
        # Cell qtyKind=contracts + openQtyKind=usdt (materialize): hours sizing
        # multiplies cell qty → wire quoteOrderQty=usdt. Limit must compare USDT,
        # not qty×price as contracts (was false-skipping SP500: 100×7250 ≫ 2000).
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 10.0

        class FlatBroker(FlipFakeBingXBroker):
            def get_positions(self, symbol=None):
                self.calls.append(('get_positions', symbol))
                return {'data': []}

        execution.BingXBroker = FlatBroker
        import asyncio
        dest = self._destination(qtyKind='contracts', openQtyKind='usdt', limit=2000)
        result = asyncio.run(execution._execute_bingx(self._payload(), dest))
        self.assertNotIn('skipped', result, result.get('results'))
        self.assertTrue(self._place_calls(), 'order must be placed (100 usdt < 2000)')
        self.assertEqual(result['request'].get('qtyKind'), 'usdt')

    def test_hours_limit_over_wire_still_skips(self):
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 10.0

        class FlatBroker(FlipFakeBingXBroker):
            def get_positions(self, symbol=None):
                self.calls.append(('get_positions', symbol))
                return {'data': []}

        execution.BingXBroker = FlatBroker
        import asyncio
        dest = self._destination(qtyKind='contracts', openQtyKind='usdt', limit=50)
        result = asyncio.run(execution._execute_bingx(self._payload(), dest))
        self.assertEqual(self._place_calls(), [])
        self.assertEqual(result.get('skipReason'), 'limit_reached')

    def test_existing_short_within_window_skips_add(self):
        # SP500 2026-12-08: short 0.0548@7256.2 vs mark 7257.4, tStep=1.5,
        # tal=2 w_tal=3 → gap 1.2 < wind 4.5 → avg_within_window; existing
        # position must NOT fall through to hours (no 100-qty add).
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 11.0

        class ShortPosBroker(FlipFakeBingXBroker):
            def get_positions(self, symbol=None):
                self.calls.append(('get_positions', symbol))
                return {'data': [{
                    'symbol': 'TESTUSDT', 'positionSide': 'SHORT',
                    'positionAmt': '0.0548', 'avgPrice': '7256.2',
                    'entryPrice': '7256.2', 'markPrice': '7257.4',
                    'unrealizedProfit': '-0.07', 'available': '0.0548',
                }]}

        execution.BingXBroker = ShortPosBroker
        import asyncio
        dest = self._destination(tStep=1.5)
        payload = dict(self._payload(), tal=2, w_tal=3)
        result = asyncio.run(execution._execute_bingx(payload, dest))
        self.assertEqual(self._place_calls(), [], 'existing pos + within window → no add')
        res = result.get('results') or {}
        self.assertTrue(res.get('skipped'), result)
        self.assertEqual(res.get('skipReason'), 'avg_within_window')
        si = (result.get('request') or {}).get('smartInc') or {}
        self.assertEqual(si.get('windGate'), 'within_window')

    def test_existing_short_in_tal_range_skips_add(self):
        # gap 1.2 ≤ tal_eff 4.5 but > wind 0.75 → avg allowed yet need=0 →
        # avg_already_in_range (no hours fallback for existing positions).
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 11.0

        class ShortPosBroker(FlipFakeBingXBroker):
            def get_positions(self, symbol=None):
                self.calls.append(('get_positions', symbol))
                return {'data': [{
                    'symbol': 'TESTUSDT', 'positionSide': 'SHORT',
                    'positionAmt': '0.0548', 'avgPrice': '7256.2',
                    'entryPrice': '7256.2', 'markPrice': '7257.4',
                    'unrealizedProfit': '-0.07', 'available': '0.0548',
                }]}

        execution.BingXBroker = ShortPosBroker
        import asyncio
        dest = self._destination(tStep=1.5)
        payload = dict(self._payload(), tal=3, w_tal=0.5)
        result = asyncio.run(execution._execute_bingx(payload, dest))
        self.assertEqual(self._place_calls(), [])
        res = result.get('results') or {}
        self.assertTrue(res.get('skipped'), result)
        self.assertEqual(res.get('skipReason'), 'avg_already_in_range')


class FakeBybitBroker:
    """Minimal Bybit fake: records place_order(qty_kind) for avg_tol units."""

    last_qty = None
    last_qty_kind = None

    def __init__(self, *args, **kwargs):
        pass

    def get_positions(self, category=None, symbol=None):
        return {'result': {'list': [{
            'symbol': symbol or 'XAUTUSDT',
            'side': 'Buy',
            'size': '1',
            'avgPrice': '90',
            'entryPrice': '90',
            'markPrice': '100',
            'positionIdx': 0,
            'unrealisedPnl': '10',
            'leverage': '5',
        }]}}

    def get_nearest_price(self, symbol, side, category=None):
        # '0' → walk_ioc market fallback (single place_order, no poll).
        return '0'

    def place_order(self, symbol=None, side=None, qty=None, category=None,
                    order_type=None, price=None, reduce_only=None, position_idx=None,
                    qty_kind='contracts'):
        FakeBybitBroker.last_qty = qty
        FakeBybitBroker.last_qty_kind = qty_kind
        return {'retCode': 0, 'retMsg': 'OK', 'result': {'orderId': 'b1'}}


class ExecuteBybitAvgTolQtyKindTest(unittest.TestCase):
    """Fix 3: Bybit avg_tol need is contracts — must be placed as contracts."""

    def setUp(self):
        self._orig = {}
        for name in ('BybitBroker', 'bars_since_last_fill',
                     'fetch_taker_fee_rate_pct', 'position_funding_pnl'):
            self._orig[name] = getattr(execution, name)
        execution.BybitBroker = FakeBybitBroker
        execution.fetch_taker_fee_rate_pct = lambda *a, **k: (0.05, 'test')
        execution.position_funding_pnl = lambda *a, **k: 0.0
        FakeBybitBroker.last_qty = None
        FakeBybitBroker.last_qty_kind = None

    def tearDown(self):
        for name, fn in self._orig.items():
            setattr(execution, name, fn)

    def _destination(self, **extra):
        dest = {
            'broker': 'bybit',
            'symbol': 'XAUTUSDT',
            'signalMode': 'target-direction',
            'qtyMode': 'fixed',
            'qty': 1,
            'qtyKind': 'usdt',  # bug trigger: avg_tol need is contracts
            'smartInc': True,
            'smartIncTol': 2.0,
            'smartIncTf': 60,
            'executionMode': 'limit',
            'price': 100,
            'dryRun': False,
        }
        dest.update(extra)
        return dest

    def _payload(self):
        return {'sourceTicker': 'SRC', 'side': '2long', 'qty': 1, 'tal': 2, 'w_tal': 3}

    def test_avg_tol_places_contracts(self):
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 5.0
        import asyncio
        result = asyncio.run(execution._execute_bybit(self._payload(), self._destination()))
        self.assertNotIn('error', result)
        # need = 1 × (|90−100| − tal_eff 4) / 4 = 1.5 contracts
        self.assertAlmostEqual(float(FakeBybitBroker.last_qty), 1.5, places=6)
        self.assertEqual(FakeBybitBroker.last_qty_kind, 'contracts')
        self.assertEqual(result['request']['smartInc']['mode'], 'avg_tol')

    def test_avg_tol_limit_measures_contracts_not_cell_kind(self):
        # avg_tol need is contracts (1.5 @ mark 100 = 150 USDT). With cell
        # qtyKind=usdt the limit gate must still compare notional in contracts —
        # 150 > 100 → skip (was: 1.5 treated as USDT → wrongly placed).
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 5.0
        import asyncio
        dest = self._destination(limit=100)
        result = asyncio.run(execution._execute_bybit(self._payload(), dest))
        self.assertTrue(result.get('skipped'), result)
        self.assertEqual(result.get('skipReason'), 'limit_reached')
        self.assertIsNone(FakeBybitBroker.last_qty)

    def test_existing_pos_within_window_skips_add(self):
        # Existing long 90 vs mark 100 (gap 10); w_tal=10 × tStep 2 = wind 20
        # → within_window → no hours fallback for existing positions.
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 5.0
        import asyncio
        payload = dict(self._payload(), w_tal=10)
        result = asyncio.run(execution._execute_bybit(payload, self._destination()))
        res = result.get('results') or {}
        self.assertTrue(res.get('skipped'), result)
        self.assertEqual(res.get('skipReason'), 'avg_within_window')
        self.assertIsNone(FakeBybitBroker.last_qty)

    def test_same_bar_dry_run_still_skips(self):
        execution.bars_since_last_fill = lambda b, s, tf, signal_time=None: 0.0

        class ExplodingBroker:
            def __init__(self, *a, **k):
                raise AssertionError('client must not be created on dry-run skip')

        execution.BybitBroker = ExplodingBroker
        import asyncio
        dest = self._destination(smartIncTol=None, dryRun=True)
        result = asyncio.run(execution._execute_bybit(self._payload(), dest))
        self.assertTrue(result.get('skipped'))
        self.assertEqual(result['results']['reason'], 'smart_inc_same_bar')


class LogicalFillExistsTest(unittest.TestCase):
    """Sargable range predicates keep the ±1s twin semantics (Fix 21)."""

    def setUp(self):
        fd, self.db_path = tempfile.mkstemp(suffix='.sqlite3')
        os.close(fd)
        self._orig_path = analytics.ANALYTICS_DB_PATH
        analytics.ANALYTICS_DB_PATH = Path(self.db_path)
        conn = sqlite3.connect(self.db_path)
        conn.executescript(analytics.SCHEMA_SQL)
        conn.execute(
            "INSERT INTO signals(signal_id, received_at, origin) VALUES ('sig1', '2026-12-01T10:00:00+00:00', 'webhook')"
        )
        conn.execute(
            "INSERT INTO executions(execution_id, signal_id, destination_index, received_at, broker, symbol, venue, side, status, dry_run) "
            "VALUES ('exec1', 'sig1', 0, '2026-12-01T10:00:00+00:00', 'bingx', 'TEST-USDT', 'swap', 'sell', 'placed', 0)"
        )
        conn.execute(
            "INSERT INTO fills(fill_id, signal_id, execution_id, phase, observed_at, broker, symbol, venue, side, qty, price) "
            "VALUES ('f1', 'sig1', 'exec1', 'primary', '2026-12-01T10:00:05+00:00', 'bingx', 'TEST-USDT', 'swap', 'sell', 1, 100)"
        )
        conn.commit()
        conn.close()

    def tearDown(self):
        analytics.ANALYTICS_DB_PATH = self._orig_path
        os.unlink(self.db_path)

    def _fill(self, **over):
        base = {
            'fill_id': 'f2', 'broker': 'bingx', 'symbol': 'TEST-USDT', 'side': 'sell',
            'qty': 1, 'price': 100, 'observed_at': '2026-12-01T10:00:05.5+00:00',
        }
        base.update(over)
        return base

    def _conn(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def test_twin_within_one_second(self):
        conn = self._conn()
        try:
            self.assertTrue(analytics._logical_fill_exists(conn, self._fill()))
        finally:
            conn.close()

    def test_no_twin_beyond_one_second(self):
        conn = self._conn()
        try:
            self.assertFalse(analytics._logical_fill_exists(conn, self._fill(observed_at='2026-12-01T10:00:10+00:00')))
        finally:
            conn.close()

    def test_no_twin_on_price_or_qty_diff(self):
        conn = self._conn()
        try:
            self.assertFalse(analytics._logical_fill_exists(conn, self._fill(price=101)))
            self.assertFalse(analytics._logical_fill_exists(conn, self._fill(qty=2)))
        finally:
            conn.close()


class WebhookLogRotationTest(unittest.TestCase):
    """webhooks.jsonl rotates at LOG_ROTATE_MAX_BYTES, keeps LOG_ROTATE_KEEP files."""

    def setUp(self):
        import server
        self._server = server
        self._tmpdir = tempfile.mkdtemp()
        self._orig_path = server.LOG_PATH
        self._orig_max = server.LOG_ROTATE_MAX_BYTES
        server.LOG_PATH = Path(self._tmpdir) / 'webhooks.jsonl'
        server.LOG_ROTATE_MAX_BYTES = 64

    def tearDown(self):
        self._server.LOG_PATH = self._orig_path
        self._server.LOG_ROTATE_MAX_BYTES = self._orig_max
        import shutil
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    def test_rotates_and_keeps_bounded(self):
        srv = self._server
        for i in range(10):
            srv._append_webhook_log({'n': i, 'pad': 'x' * 40})
        files = sorted(p.name for p in Path(self._tmpdir).glob('webhooks*'))
        # active + rotated set is bounded by LOG_ROTATE_KEEP + 1
        self.assertLessEqual(len(files), srv.LOG_ROTATE_KEEP + 1, files)
        self.assertIn('webhooks.jsonl', files)
        self.assertTrue(any(name.startswith('webhooks.1') for name in files), files)


class PersistCellWTalTest(unittest.TestCase):
    """C-impl regression: persist must write into the config clone it saves."""

    def setUp(self):
        import server
        self._server = server
        self._orig_save = server.save_config
        self.saved = []
        server.save_config = lambda cfg, **kw: self.saved.append(cfg)

    def tearDown(self):
        self._server.save_config = self._orig_save

    def _config(self):
        return {'routes': [{
            'id': 'ui-test', 'enabled': True,
            'destinations': [{'broker': 'bingx', 'symbol': 'TEST-USDT'}],
        }]}

    def test_writes_into_config_route_not_detached_copy(self):
        cfg = self._config()
        detached = copy.deepcopy(cfg['routes'][0])  # как deepcopy(route) на вызове
        self._server._persist_cell_w_tal(cfg, detached, {'tal': 2, 'w_tal': 3})
        dest = cfg['routes'][0]['destinations'][0]
        self.assertEqual(dest.get('tal'), 2.0)
        self.assertEqual(dest.get('w_tal'), 3.0)
        self.assertEqual(dest.get('Wind_tal'), 3.0)
        self.assertEqual(len(self.saved), 1)
        self.assertIs(self.saved[0], cfg)

    def test_no_values_no_save(self):
        cfg = self._config()
        self._server._persist_cell_w_tal(cfg, cfg['routes'][0], {})
        self.assertEqual(self.saved, [])

    def test_unknown_route_id_noop(self):
        cfg = self._config()
        self._server._persist_cell_w_tal(cfg, {'id': 'nope'}, {'tal': 2, 'w_tal': 3})
        self.assertEqual(self.saved, [])
        self.assertIsNone(cfg['routes'][0]['destinations'][0].get('tal'))


class BuildFooterTest(unittest.TestCase):
    """Footer must expose a hash that changes with ANY app/*.py change."""

    def test_app_hash_covers_all_app_files(self):
        import server
        b = server._build_summary()
        self.assertTrue(b.get('version'))
        self.assertEqual(len(b.get('appHash') or ''), 12)
        # server.py-only hash may stay put; appHash must exist independently.
        files = (server._load_build_info() or {}).get('files') or {}
        app_files = [n for n in files if str(n).startswith('app/')]
        self.assertGreater(len(app_files), 1, 'appHash needs multiple files to be meaningful')

    def test_footer_text_format(self):
        import server
        text = server._build_footer_text()
        self.assertIn('build ', text)
        self.assertIn(' / app ', text)
        self.assertNotIn('server.py ', text)


class TickerOpsTest(unittest.TestCase):
    """Admin mini-journal source: last ops per ticker from current-week journal."""

    def setUp(self):
        import json as _json
        import server
        self._server = server
        self._json = _json
        self._tmpdir = tempfile.mkdtemp()
        self._orig_dir = server._journal_dir
        server._journal_dir = lambda: Path(self._tmpdir)
        server._TICKER_OPS_CACHE['data'] = None
        server._TICKER_OPS_CACHE['at'] = 0.0
        path = Path(self._tmpdir) / f"journal-{server._journal_week_key()}.jsonl"
        entries = [
            {'time': '2026-12-09T10:00:00+00:00', 'kind': 'webhook', 'ticker': 'AAA',
             'side': '2long', 'qty': 35, 'qtyUnit': 'usdt', 'status': 'placed', 'details': ''},
            {'time': '2026-12-09T10:05:00+00:00', 'kind': 'webhook', 'ticker': 'AAA',
             'side': '2short', 'qty': 100, 'qtyUnit': 'contracts', 'status': 'skipped', 'details': ''},
            {'time': '2026-12-09T10:06:00+00:00', 'kind': 'risk-sync', 'ticker': 'AAA',
             'side': '', 'status': 'ok', 'details': ''},
            {'time': '2026-12-09T10:06:30+00:00', 'kind': 'webhook', 'ticker': 'AAA',
             'side': '2short', 'qty': 7, 'qtyUnit': 'usdt', 'status': 'accepted', 'details': ''},
            {'time': '2026-12-09T10:07:00+00:00', 'kind': 'webhook', 'ticker': 'BBB',
             'side': 'buy', 'qty': 1, 'qtyUnit': '', 'status': 'execution_error',
             'details': 'req closeOpposite x'},
        ]
        with path.open('w') as fh:
            for e in entries:
                fh.write(self._json.dumps(e) + '\n')
        self._path = path

    def tearDown(self):
        self._server._journal_dir = self._orig_dir
        self._server._TICKER_OPS_CACHE['data'] = None
        self._server._TICKER_OPS_CACHE['at'] = 0.0
        import shutil
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    def test_statuses_labels_and_order(self):
        ops = self._server._ticker_ops()
        aaa = ops['AAA']
        self.assertEqual(len(aaa), 2, 'risk-sync must be excluded')
        self.assertEqual(aaa[0]['s'], 'skip')
        self.assertEqual(aaa[0]['op'], '2s')
        self.assertEqual(aaa[0]['q'], '100c')
        self.assertEqual(aaa[1]['s'], 'ok')
        self.assertEqual(aaa[1]['op'], '2l')
        self.assertEqual(aaa[1]['q'], '35u')
        bbb = ops['BBB'][0]
        self.assertEqual(bbb['s'], 'fail')
        self.assertEqual(bbb['op'], 'close')

    def test_keeps_last_five_newest_first(self):
        with self._path.open('a') as fh:
            for i in range(7):
                fh.write(self._json.dumps({
                    'time': f'2026-12-09T11:0{i}:00+00:00', 'kind': 'webhook', 'ticker': 'CCC',
                    'side': '2long', 'qty': i + 1, 'qtyUnit': 'usdt', 'status': 'placed', 'details': '',
                }) + '\n')
        self._server._TICKER_OPS_CACHE['data'] = None
        self._server._TICKER_OPS_CACHE['at'] = 0.0
        ops = self._server._ticker_ops()
        ccc = ops['CCC']
        self.assertEqual(len(ccc), 5)
        self.assertEqual(ccc[0]['q'], '7u')
        self.assertEqual(ccc[-1]['q'], '3u')

    def test_multi_path_status_per_destination(self):
        """Split multi-path signal → one line PER path (own qty, no aggregate)."""
        ts = '2026-12-09T12:00:00+00:00'
        entries = [
            {'time': ts, 'kind': 'webhook-destination', 'ticker': 'AMD',
             'side': '2short', 'qty': None, 'qtyUnit': '',
             'status': 'execution_error', 'brokers': ['alor'],
             'details': 'error: session | requestSize=1 contracts'},
            {'time': ts, 'kind': 'webhook-destination', 'ticker': 'AMD',
             'side': '2short', 'qty': 15, 'qtyUnit': 'usdt',
             'status': 'skipped', 'brokers': ['bingx'],
             'details': 'skip: gap | requestSize=15 usdt'},
            {'time': ts, 'kind': 'webhook-destination', 'ticker': 'AMD',
             'side': '2short', 'qty': None, 'qtyUnit': '',
             'status': 'execution_error', 'brokers': ['finam'],
             'details': 'error: session | requestSize=2 contracts'},
        ]
        with self._path.open('a') as fh:
            for e in entries:
                fh.write(self._json.dumps(e) + '\n')
        self._server._TICKER_OPS_CACHE['data'] = None
        self._server._TICKER_OPS_CACHE['at'] = 0.0
        ops = self._server._ticker_ops()
        amd = ops['AMD']
        self.assertEqual(len(amd), 3, 'one path = one mini-journal line')
        self.assertEqual(amd[0]['s'], 'alor:fail')
        self.assertEqual(amd[0]['q'], '1c')
        self.assertEqual(amd[1]['s'], 'bingx:skip')
        self.assertEqual(amd[1]['q'], '15u')
        self.assertEqual(amd[2]['s'], 'finam:fail')
        self.assertEqual(amd[2]['q'], '2c')
        for line in amd:
            self.assertEqual(line['op'], '2s')
            self.assertTrue(line['t'], 'time label present')
            self.assertNotIn(' ', line['s'])

    def test_qty_fallback_from_request_size_details(self):
        ts = '2026-12-09T14:00:00+00:00'
        with self._path.open('a') as fh:
            fh.write(self._json.dumps({
                'time': ts, 'kind': 'webhook-destination', 'ticker': 'EEE',
                'side': '2long', 'qty': None, 'qtyUnit': '',
                'status': 'execution_error', 'brokers': ['finam'],
                'details': 'error: x | requestSize=3 contracts | payload={}',
            }) + '\n')
        self._server._TICKER_OPS_CACHE['data'] = None
        self._server._TICKER_OPS_CACHE['at'] = 0.0
        ops = self._server._ticker_ops()
        self.assertEqual(ops['EEE'][0]['q'], '3c')
        self.assertEqual(ops['EEE'][0]['s'], 'fail')  # single path → bare

    def test_single_path_destination_keeps_bare_status(self):
        ts = '2026-12-09T13:00:00+00:00'
        with self._path.open('a') as fh:
            fh.write(self._json.dumps({
                'time': ts, 'kind': 'webhook-destination', 'ticker': 'DDD',
                'side': 'buy', 'qty': 1, 'qtyUnit': 'contracts', 'status': 'placed',
                'brokers': ['bingx'], 'details': '',
            }) + '\n')
        self._server._TICKER_OPS_CACHE['data'] = None
        self._server._TICKER_OPS_CACHE['at'] = 0.0
        ops = self._server._ticker_ops()
        self.assertEqual(ops['DDD'][0]['s'], 'ok')


class SplitWebhookJobsTest(unittest.TestCase):
    """Per-broker queues + one job per destination (broker independence)."""

    def test_single_destination_one_job(self):
        import server
        materialized = {'id': 'r1', 'destinations': [{'broker': 'bingx', 'symbol': 'X'}]}
        jobs = server._split_webhook_jobs({'sourceTicker': 'T'}, materialized, {}, 'webhook', 'ts')
        self.assertEqual(len(jobs), 1)
        broker, job = jobs[0]
        self.assertEqual(broker, 'bingx')
        self.assertNotIn('destIndexBase', job)
        self.assertEqual(len(job['route']['destinations']), 1)

    def test_multi_destination_split_per_broker(self):
        import server
        materialized = {'id': 'r1', 'destinations': [
            {'broker': 'bingx', 'symbol': 'A'},
            {'broker': 'bybit', 'symbol': 'B'},
        ]}
        jobs = server._split_webhook_jobs({'sourceTicker': 'T'}, materialized, {}, 'webhook', 'ts')
        self.assertEqual([b for b, _ in jobs], ['bingx', 'bybit'])
        # One TV signal → one shared jobId (analytics signal_id stays single).
        self.assertEqual(len({j['jobId'] for _, j in jobs}), 1)
        self.assertEqual([j['destIndexBase'] for _, j in jobs], [0, 1])
        self.assertEqual({j['subCount'] for _, j in jobs}, {2})
        for _, j in jobs:
            self.assertEqual(len(j['route']['destinations']), 1)

    def test_queue_per_broker_single_worker_fifo(self):
        import server
        q1 = server._webhook_queue_for('bingx')
        q2 = server._webhook_queue_for('bingx')
        q3 = server._webhook_queue_for('bybit')
        self.assertIs(q1, q2, 'same broker must share one FIFO queue')
        self.assertIsNot(q1, q3, 'different brokers must not share a queue')
        self.assertGreaterEqual(server._webhook_queue_depth(), 0)


class DestIndexBaseExecutionTest(unittest.TestCase):
    """Split sub-jobs must not clobber each other's execution rows."""

    def setUp(self):
        fd, self.db_path = tempfile.mkstemp(suffix='.sqlite3')
        os.close(fd)
        self._orig_path = analytics.ANALYTICS_DB_PATH
        analytics.ANALYTICS_DB_PATH = Path(self.db_path)
        conn = sqlite3.connect(self.db_path)
        conn.executescript(analytics.SCHEMA_SQL)
        conn.commit()
        conn.close()

    def tearDown(self):
        analytics.ANALYTICS_DB_PATH = self._orig_path
        os.unlink(self.db_path)

    def test_execution_ids_unique_across_split_jobs(self):
        def make_decision(dest_index_base, broker):
            return {
                'jobId': 'sig-split',
                'receivedAt': '2026-12-10T00:00:00+00:00',
                'payload': {'sourceTicker': 'T', 'side': '2short'},
                'executionResult': {'destinations': [{'broker': broker, 'symbol': 'S'}]},
                'destIndexBase': dest_index_base,
            }
        analytics.record_execution_analytics(make_decision(0, 'bingx'))
        analytics.record_execution_analytics(make_decision(1, 'bybit'))
        conn = sqlite3.connect(self.db_path)
        rows = conn.execute(
            "SELECT execution_id FROM executions WHERE signal_id='sig-split'"
        ).fetchall()
        conn.close()
        ids = sorted(r[0] for r in rows)
        self.assertEqual(len(ids), 2, f'execution rows clobbered: {ids}')
        self.assertNotEqual(ids[0], ids[1])


class RecordWebhookDecisionScopeTest(unittest.TestCase):
    """Regression: summary_needed must read subCount from decision, not `job`
    (NameError in _record_webhook_decision broke all hooks after 027)."""

    def test_no_nameerror_with_split_fields(self):
        import server
        names = ('_append_webhook_log', 'record_execution_analytics', '_spawn_sync_fills_bg',
                 'append_journal', '_safe_append_journal', '_append_multi_destination_journal')
        orig = {n: getattr(server, n) for n in names}
        server._append_webhook_log = lambda *a, **k: None
        server.record_execution_analytics = lambda *a, **k: None
        server._spawn_sync_fills_bg = lambda *a, **k: None
        server.append_journal = lambda *a, **k: None
        server._safe_append_journal = lambda *a, **k: None
        server._append_multi_destination_journal = lambda *a, **k: None
        try:
            dest = {'broker': 'bingx', 'symbol': 'X', 'request': {}, 'results': {},
                    'skipped': True, 'skipReason': 'avg_within_window'}
            single = {'jobId': 'j1', 'subCount': 1, 'destIndexBase': 0,
                      'executionResult': {'destinations': [dest]}, 'payload': {}}
            server._record_webhook_decision(single, {}, {})
            split = {'jobId': 'j2', 'subCount': 2, 'destIndexBase': 1,
                     'executionResult': {'destinations': [dest]}, 'payload': {}}
            server._record_webhook_decision(split, {}, {})
            # destIndexBase/subCount live on the decision (job fields are plumbed).
            self.assertEqual(single.get('destIndexBase'), 0)
            self.assertEqual(split.get('subCount'), 2)
        finally:
            for n, fn in orig.items():
                setattr(server, n, fn)


class CloseThenOpenSkipJournalTest(unittest.TestCase):
    """Close OK + open blocked by cell limit → close record + separate skip record.

    Mini-journal reads kind=webhook only — the skip must land there too
    (summary kind), not only on webhook-destination.
    """

    def _run(self, dest, sub_count=1, status='placed'):
        import server
        from unittest import mock
        payload = {'sourceTicker': 'NATURALGASNGUSDT.P', 'side': '2short',
                   'qty': 7, 'src': 'TV'}
        decision = {
            'receivedAt': '2026-12-11T13:00:22Z',
            'origin': 'webhook',
            'status': status,
            'subCount': sub_count,
            'executionResult': {'destinations': [dest]},
        }
        materialized = {'id': 'r1', 'destinations': [dest]}
        entries = []
        with mock.patch.object(server, 'append_journal',
                               side_effect=lambda e: entries.append(e)), \
                mock.patch.object(server, '_append_webhook_log'), \
                mock.patch.object(server, 'record_execution_analytics'), \
                mock.patch.object(server, '_spawn_sync_fills_bg'):
            server._record_webhook_decision(decision, payload, materialized)
        return entries

    def test_limit_skip_after_close_two_records(self):
        dest = {
            'broker': 'bingx', 'symbol': 'NCCO7241NATGAS2USD-USDT', 'category': 'swap',
            'request': {
                'qty': '131409.119', 'qtyKind': 'usdt',
                'openSkippedByLimit': True, 'openSkipReason': 'limit_reached',
                'openLimit': {'action': 'skip', 'reason': 'limit_reached',
                              'limit': 2000.0, 'orderNotional': 131409.119},
            },
            'results': {'code': 0,
                        'data': {'order': {'executedQty': '114.319',
                                           'quantity': '114.319'}}},
        }
        entries = self._run(dest)
        dests = [e for e in entries if e['kind'] == 'webhook-destination']
        summaries = [e for e in entries if e['kind'] == 'webhook']
        self.assertEqual(len(dests), 1, entries)
        self.assertEqual(len(summaries), 2, entries)
        # Main records show the executed close (114.319 contracts), not the
        # skipped open size.
        self.assertEqual(dests[0]['qty'], 114.319)
        self.assertEqual(dests[0]['qtyUnit'], 'contracts')
        self.assertEqual(dests[0]['status'], 'placed')
        # The blocked open/add is its own record: status skipped, USDT notional.
        skip = [e for e in summaries if e['status'] == 'skipped']
        self.assertEqual(len(skip), 1, entries)
        self.assertEqual(skip[0]['qty'], 131409.119)
        self.assertEqual(skip[0]['qtyUnit'], 'usdt')
        self.assertIn('больше limit', skip[0]['details'])
        self.assertIn('limit=2000.0', skip[0]['details'])
        placed = [e for e in summaries if e['status'] == 'placed']
        self.assertEqual(len(placed), 1, entries)
        self.assertEqual(placed[0]['qty'], 114.319)

    def test_pure_open_skip_no_extra_record(self):
        # No close ran — pure open skipped: one dest record, no split.
        dest = {
            'broker': 'bingx', 'symbol': 'X', 'category': 'swap',
            'skipped': True, 'skipReason': 'limit_reached',
            'request': {'qty': '7', 'qtyKind': 'usdt'},
            'results': {'code': 0, 'skipped': True, 'skipReason': 'limit_reached'},
        }
        entries = self._run(dest, status='skipped')
        self.assertEqual(len([e for e in entries if e['kind'] == 'webhook-destination']), 1, entries)
        self.assertEqual(len([e for e in entries if e['kind'] == 'webhook']), 1, entries)
        self.assertEqual(len([e for e in entries if e['status'] == 'skipped']), 2, entries)


class StageTimesAndFillsSyncTest(unittest.TestCase):
    """stageTimes journal rendering + background fills-sync symbol discovery."""

    def test_stage_times_line_relative_to_received(self):
        import server
        req = {'stageTimes': [['init', 1000], ['prepare_limit_order', 1250], ['init', 1500]]}
        payload = {'_receivedAt': '1970-01-01T00:00:01.000Z'}
        line = server._stage_times_line(req, payload)
        self.assertEqual(
            line,
            'stageTimes=+0ms:recv>+0ms:init>+250ms:prepare_limit_order>+500ms:init')

    def test_stage_times_line_empty(self):
        import server
        self.assertEqual(server._stage_times_line({}, {}), '')
        self.assertEqual(server._stage_times_line({'stageTimes': []},
                                                  {'_receivedAt': 'x'}), '')

    def test_fills_sync_symbols_per_broker_unique(self):
        import server
        from unittest import mock
        cfg = {'routes': [
            {'destinations': [{'broker': 'bingx', 'symbol': 'A'},
                              {'broker': 'bybit', 'symbol': 'B'}]},
            {'destinations': [{'broker': 'BingX', 'symbol': 'A'},
                              {'broker': 'bingx', 'symbol': 'C'}]},
        ]}
        with mock.patch.object(server, 'load_config', return_value=cfg):
            self.assertEqual(server._fills_sync_symbols('bingx'), ['A', 'C'])
            self.assertEqual(server._fills_sync_symbols('bybit'), ['B'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
