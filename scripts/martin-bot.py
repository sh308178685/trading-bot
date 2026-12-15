#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
BITGET 马丁策略机器人（最终版）
--------------------------------
策略逻辑：
1. 趋势判断：
   - 上涨趋势 -> 反向做空
   - 下跌趋势 -> 反向做多
   - 横盘 -> 等待

2. 首仓：
   - 做空：挂在最近阻力位附近
   - 做多：挂在最近支撑位附近

3. 加仓：
   - 不提前一次性算死 5 层
   - 每次准备补“下一层”时，重新计算最新支撑/阻力
   - 优先使用结构位
   - 没有合适结构位时，使用 ATR 距离
   - 再不行，用固定百分比偏移兜底

4. 止盈：
   - 只使用移动止盈，不做 TP1 / TP2 分批减仓
   - 当前仓位层数越深，移动止盈越早激活、允许回撤越小
   - 激活后保持生效，直到整轮仓位确认退出

5. 止损：
   - 收益率低于 -max_loss_pct 时全平

注意：
- 默认 sandbox=True，请实盘前改 config
- 本策略属于逆势均值回归 + 马丁，实盘风险很高
"""

import json
import time
import argparse
import traceback
import math
import sys
import os
import atexit
import threading
import contextlib
import io
import site
import uuid
from dataclasses import dataclass, asdict, field
from datetime import datetime
from pathlib import Path
from typing import Optional, Dict, Any, Tuple, List

ROOT = Path(__file__).resolve().parent.parent
LOG_DIR = ROOT / 'data' / 'logs'
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
DEPS_DIR = ROOT / '.deps-local'
LEGACY_DEPS_DIR = ROOT / '.deps'
USER_SITE = Path(site.getusersitepackages())
for extra_path in (DEPS_DIR, LEGACY_DEPS_DIR, USER_SITE):
    if extra_path.exists() and str(extra_path) not in sys.path:
        sys.path.insert(0, str(extra_path))

from trading.exchanges import create_exchange_adapter
from trading.runtime_config import load_runtime_config
from trading.entry_submission import EntrySubmissionMixin
from trading.submission_outcome import insufficient_funds_rejection
from trading.exit_limit import trailing_limit
from trading.ledger import normalize_ledger_entry
from trading import breakout_guard, disaster_stop, pending_maker, drawdown_guard, trend_take_profit
from trading.fill_journal import FillJournal
from trading.entry_gate_anchor import gate_anchor_fields, restore_gate_anchor

import pandas as pd


if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")


_LOG_FILE_HANDLE = None
_ORIGINAL_STDOUT = sys.stdout
_ORIGINAL_STDERR = sys.stderr
EVENTS_FILE = ROOT / 'data' / 'martin-events.jsonl'


def classify_and_record_event(
    line: str,
    events_file: Path = EVENTS_FILE,
    gate_dedupe_state: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    s = (line or "").strip()
    if not s:
        return None
    event_type = None
    if s.startswith("📋 首仓:"):
        event_type = "first_order"
    elif "🎉 检测到新开仓" in s:
        event_type = "position_open"
    elif "🎉 检测到加仓成交" in s:
        event_type = "layer_fill"
    elif "🎉 检测到减仓成交" in s:
        event_type = "position_reduce"
    elif s.startswith("📋 [PHASE"):
        event_type = "add_order_plan"
    elif s.startswith("♻️"):
        event_type = "order_rebuild"
    elif "阶段切换" in s and s.startswith("🧭"):
        event_type = "phase_switch"
    elif "移动止盈已激活" in s:
        event_type = "tp_activated"
    elif any(k in s for k in ("回撤保护触发", "ATR止盈触发", "插针预挂[")) and (
        s.startswith("🔴") or s.startswith("🎯")
    ):
        event_type = "tp_triggered"
    elif any(k in s for k in ("执行总平仓", "首仓超时保本撤退", "检测到持仓已关闭")):
        event_type = "exit_executed"
    elif s.startswith("⏸") and ("拦截" in s or "跳过" in s):
        event_type = "gate_block"
    elif s.startswith("🛑") or s.startswith("❌"):
        event_type = "alert"

    if event_type is None:
        return None

    now_ts = time.time()
    if event_type == "gate_block" and gate_dedupe_state is not None:
        # 相同类型的拦截原因在 30 分钟内不重复写入事件账本
        gate_key = "".join(ch for ch in s[:36] if not (ch.isdigit() or ch in ".-+"))
        last_key = gate_dedupe_state.get("key")
        last_at = float(gate_dedupe_state.get("at", 0.0) or 0.0)
        if gate_key == last_key and (now_ts - last_at) < 1800.0:
            return None
        gate_dedupe_state["key"] = gate_key
        gate_dedupe_state["at"] = now_ts

    record = {
        "ts": datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        "type": event_type,
        "msg": s,
    }
    try:
        events_file.parent.mkdir(parents=True, exist_ok=True)
        with open(events_file, "a", encoding="utf-8") as ef:
            ef.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception:
        pass
    return record


class TeeStream:
    def __init__(
        self,
        primary,
        log_handle,
        heartbeat_sec: float = 300.0,
        events_file: Optional[Path] = None,
    ):
        self.primary = primary
        self.log_handle = log_handle
        self._martin_is_tee = True
        self.heartbeat_sec = max(float(heartbeat_sec), 30.0)
        self.events_file = events_file
        self._line_buf = ""
        self._category_state: Dict[str, Tuple[str, float]] = {}
        self._gate_dedupe_state: Dict[str, Any] = {}
        self._suppress_poll_cycle = False
        self._last_poll_header_at = 0.0
        self._last_poll_header_sig = ""

    def _should_emit_line(self, line: str) -> bool:
        s = line.strip()
        if not s:
            return not self._suppress_poll_cycle

        now = time.time()
        # 1) 识别主循环周期头: --- [状态: IDLE] --- 或 --- [状态: IN_STRATEGY] ... ---
        if s.startswith("--- [状态:"):
            if (
                s == self._last_poll_header_sig
                and (now - self._last_poll_header_at) < self.heartbeat_sec
            ):
                self._suppress_poll_cycle = True
                return False
            self._suppress_poll_cycle = False
            self._last_poll_header_sig = s
            self._last_poll_header_at = now
            return True

        # 2) 高频轮询状态行：若处于被折叠的轮询周期且状态签名未变，则按 heartbeat_sec 节流
        poll_categories = (
            ("market_bar", "📊 价格="),
            ("market_state", "📈 市场状态:"),
            ("wait_signal", "等待信号..."),
            ("wait_activate", "⏳ 等待激活:"),
            ("trail_header", "📊 移动止盈:"),
            ("deploy_header", "--- 部署 ["),
            ("sticky_amt", "🧷 第"),
            ("existing_add", "📋 当前已有 "),
            ("compat_wait", "📊 趋势与挂单方向兼容"),
            ("gate_pause", "⏸ "),
            ("phase1_cap_wait", "⚠️ 已达 PHASE1 阶段上限"),
            ("max_layer_wait", "⚠️ 已达最后一层 "),
        )
        for cat, prefix in poll_categories:
            if s.startswith(prefix):
                state_key = cat
                if cat == "sticky_amt":
                    if "数量保持不动" in s:
                        state_key = "sticky_amt_keep"
                    elif "挂单保持不动" in s:
                        state_key = "sticky_price_keep"
                    else:
                        state_key = "sticky_other"
                # 对含实时价格/收益率浮动的行提取稳定签名，仅在状态实质变化或满5分钟心跳时打印
                if cat in ("market_bar", "wait_activate", "trail_header"):
                    sig = prefix
                elif cat == "gate_pause":
                    sig = "".join(ch for ch in s[:36] if not (ch.isdigit() or ch in ".-+"))
                else:
                    sig = s
                prev_sig, prev_at = self._category_state.get(state_key, ("", 0.0))
                if sig == prev_sig and (now - prev_at) < self.heartbeat_sec:
                    self._suppress_poll_cycle = True
                    return False
                self._category_state[state_key] = (sig, now)
                return True

        # 其余所有实质事件行（下单、成交、撤单、切换、告警等）100% 实时放行，并重置折叠状态
        self._suppress_poll_cycle = False
        return True

    def write(self, data):
        if not isinstance(data, str):
            data = str(data)
        if "\n" not in data:
            self._line_buf += data
            return len(data)

        combined = self._line_buf + data
        parts = combined.split("\n")
        self._line_buf = parts.pop()
        out_chunks: List[str] = []
        for raw_line in parts:
            if self.events_file is not None:
                classify_and_record_event(
                    raw_line,
                    events_file=self.events_file,
                    gate_dedupe_state=self._gate_dedupe_state,
                )
            if self._should_emit_line(raw_line):
                out_chunks.append(raw_line + "\n")

        if out_chunks:
            text_out = "".join(out_chunks)
            self.primary.write(text_out)
            self.primary.flush()
            self.log_handle.write(text_out)
            self.log_handle.flush()
        return len(data)

    def flush(self):
        if self._line_buf:
            raw_line = self._line_buf
            self._line_buf = ""
            if self.events_file is not None:
                classify_and_record_event(
                    raw_line,
                    events_file=self.events_file,
                    gate_dedupe_state=self._gate_dedupe_state,
                )
            if self._should_emit_line(raw_line):
                self.primary.write(raw_line)
                self.log_handle.write(raw_line)
        self.primary.flush()
        self.log_handle.flush()

    def isatty(self):
        return getattr(self.primary, "isatty", lambda: False)()

    @property
    def encoding(self):
        return getattr(self.primary, "encoding", "utf-8")


def _close_runtime_log():
    global _LOG_FILE_HANDLE
    if _LOG_FILE_HANDLE is not None:
        try:
            sys.stdout = _ORIGINAL_STDOUT
            sys.stderr = _ORIGINAL_STDERR
            _LOG_FILE_HANDLE.flush()
            _LOG_FILE_HANDLE.close()
        except Exception:
            pass
        _LOG_FILE_HANDLE = None


def _prune_old_runtime_logs(max_keep: int = 10) -> None:
    try:
        if not LOG_DIR.exists():
            return
        logs = sorted(LOG_DIR.glob("martin-*.log"), key=lambda p: p.stat().st_mtime)
        if len(logs) > max_keep:
            for old_log in logs[:-max_keep]:
                try:
                    old_log.unlink()
                except Exception:
                    pass
    except Exception:
        pass


def configure_runtime_logging() -> Path:
    global _LOG_FILE_HANDLE

    if getattr(sys.stdout, "_martin_is_tee", False):
        return Path(os.environ.get("MARTIN_LOG_FILE", LOG_DIR / "martin.log"))

    log_file_value = os.environ.get("MARTIN_LOG_FILE")
    if log_file_value:
        log_file = Path(log_file_value)
    else:
        log_file = LOG_DIR / f"martin-{time.strftime('%Y%m%d-%H%M%S')}.log"

    log_file.parent.mkdir(parents=True, exist_ok=True)
    _prune_old_runtime_logs(max_keep=10)
    _LOG_FILE_HANDLE = open(log_file, "a", encoding="utf-8", buffering=1)
    sys.stdout = TeeStream(sys.stdout, _LOG_FILE_HANDLE, heartbeat_sec=300.0, events_file=EVENTS_FILE)
    sys.stderr = TeeStream(sys.stderr, _LOG_FILE_HANDLE, heartbeat_sec=300.0, events_file=EVENTS_FILE)
    atexit.register(_close_runtime_log)
    print(f"📝 运行日志已写入: {log_file} (精简心跳模式 + 事件账本 {EVENTS_FILE})")
    return log_file


@dataclass
class RuntimeState:
    symbol: str = ""
    layer: int = 0
    pending_layer: int = 0
    phase: str = "PHASE1"
    last_phase: str = "PHASE1"
    phase2_start_layer: int = 0
    pending_entry_price: float = 0.0
    pending_entry_amount: float = 0.0
    pending_entry_order_id: str = ""
    pending_entry_client_oid: str = ""
    entry_submission: Optional[dict] = None
    last_fill_price: float = 0.0
    last_fill_time: str = ""
    cycle_first_order_id: str = ""
    cycle_first_client_oid: str = ""
    cycle_breakout_anchor: Optional[dict] = None
    cycle_maker_guard: Optional[dict] = None
    drawdown: Optional[dict] = None
    maker_reentry_after: dict = field(default_factory=dict)
    last_fill_order_id: str = ""
    last_fill_amount: float = 0.0
    last_fill_price_source: str = ""
    unresolved_fill_order_id: str = ""
    unresolved_fill_accounted_amount: float = 0.0
    zero_fill_canceled_entry_order_id: str = ""
    server_stop_intents: dict = field(default_factory=dict)
    server_stop_receipts: dict = field(default_factory=dict)
    protective_stop_active: bool = False
    protective_stop_order_id: str = ""
    protective_stop_client_oid: str = ""
    protective_stop_price: float = 0.0
    # 插针预挂单：交易所侧止盈方向条件单，激活前持续挂着抓秒级插针
    wick_prearm_active: bool = False
    wick_prearm_order_id: str = ""
    wick_prearm_client_oid: str = ""
    wick_prearm_price: float = 0.0
    wick_prearm_contracts: float = 0.0
    best_profit_pct: float = 0.0
    # None identifies an old runtime snapshot. This peak starts at valid
    # activation; best_profit_pct remains an all-cycle diagnostic statistic.
    trailing_peak_profit_pct: Optional[float] = None
    active_trailing_drawdown_ratio: float = 0.0
    position_side: Optional[str] = None     # long / short
    last_known_contracts: float = 0.0
    bot_state: str = "IDLE"                 # IDLE / IN_STRATEGY
    activated: bool = False
    entry_price: float = 0.0
    initial_balance: float = 0.0            # 首仓时的余额基准，加仓仓位基于此计算
    last_update: str = ""


class MartinBot(EntrySubmissionMixin):
    def __init__(self, config_path=None):
        if config_path is None:
            config_path = ROOT / 'config' / 'config.json'

        self.config_path = Path(config_path)
        self.config = load_runtime_config(config_path, default={})
        self.active_profile = str(self.config.get('active_profile') or '').strip()
        profiles_map = self.config.get('profiles')
        if self.active_profile and isinstance(profiles_map, dict) and self.active_profile in profiles_map:
            prof_data = profiles_map.get(self.active_profile)
            if isinstance(prof_data, dict):
                for pk, pv in prof_data.items():
                    if pk != 'description':
                        self.config[pk] = pv
        self.drawdown_guard_enabled = drawdown_guard.configured(self.config)
        self.trend_tp_enabled = (self.drawdown_guard_enabled
                                 and self.config.get('trend_tp_enabled', True) is True)
        self._trend_tp_wait = None
        # 顺势首仓：至少留 N×5m ATR 回撤呼吸空间（锁利不低于保底净利），RSI 狂热时自动关闭；贴墙仅作用于软件侧
        self.trend_layer1_atr_trail_enabled = (self.drawdown_guard_enabled
                                               and self.config.get('trend_layer1_atr_trail_enabled', True) is True)
        self.trend_layer1_atr_trail_multiplier = min(max(float(
            self.config.get('trend_layer1_atr_trail_multiplier', 1.4) or 0.0), 0.0), 2.5)
        self.trend_layer1_atr_profit_floor_pct = max(float(
            self.config.get('trend_layer1_atr_profit_floor_pct', 0.0032) or 0.0), 0.0032)
        self.runtime_file = ROOT / 'data' / 'martin-runtime.json'
        self.live_snapshot_file = ROOT / 'data' / 'martin-live.json'

        # =========================
        # 策略参数
        # =========================
        self.symbol = self.config.get('symbol', 'ETH/USDT:USDT')
        self._fill_journal = FillJournal.for_config(self.runtime_file.parent, self.config, self.symbol)
        self.leverage = self.config.get('leverage', 3)
        self.timeframe = self.config.get('timeframe', '5m')
        self.sr_timeframe = self.config.get('sr_timeframe', '1h')
        self.trend_lookback = self.config.get('trend_lookback', 120)

        self.fast_ema_period = self.config.get('fast_ema_period', 20)
        self.slow_ema_period = self.config.get('slow_ema_period', 50)
        self.rsi_period = self.config.get('rsi_period', 14)
        self.adx_period = self.config.get('adx_period', 14)
        self.atr_period = self.config.get('atr_period', 14)

        self.rsi_threshold = self.config.get('rsi_threshold', 50)
        self.adx_threshold = self.config.get('adx_threshold', 16.5)
        self.trend_follow_enabled = bool(self.config.get('trend_follow_enabled', True))
        self.trend_follow_adx_threshold = self._safe_float(
            self.config.get('trend_follow_adx_threshold', max(self.adx_threshold + 6.5, 23.0)),
            max(self.adx_threshold + 6.5, 23.0),
        )
        self.mean_reversion_enabled = bool(self.config.get('mean_reversion_enabled', False))
        self.mean_reversion_adx_max = self._safe_float(
            self.config.get('mean_reversion_adx_max', max(self.adx_threshold, 20.0)),
            max(self.adx_threshold, 20.0),
        )
        self.mean_reversion_long_rsi = self._safe_float(
            self.config.get('mean_reversion_long_rsi', 35.0),
            35.0,
        )
        self.mean_reversion_short_rsi = self._safe_float(
            self.config.get('mean_reversion_short_rsi', 65.0),
            65.0,
        )
        self.mean_reversion_entry_atr_ratio = self._safe_float(
            self.config.get('mean_reversion_entry_atr_ratio', 0.35),
            0.35,
        )
        self.strong_trend_entry_enabled = bool(self.config.get('strong_trend_entry_enabled', True))
        self.strong_trend_entry_adx = self._safe_float(
            self.config.get(
                'strong_trend_entry_adx',
                max(self.trend_follow_adx_threshold + 6.0, 34.0),
            ),
            max(self.trend_follow_adx_threshold + 6.0, 34.0),
        )
        self.strong_trend_max_adx = self._safe_float(
            self.config.get('strong_trend_max_adx', 50.0),
            50.0,
        )
        self.strong_trend_entry_mode = str(
            self.config.get('strong_trend_entry_mode', 'marketable_limit')
        ).lower()
        self.strong_trend_limit_offset_pct = max(
            self._safe_float(self.config.get('strong_trend_limit_offset_pct', 0.0003), 0.0003),
            0.0,
        )
        self.strong_trend_pullback_atr_ratio = max(
            self._safe_float(self.config.get('strong_trend_pullback_atr_ratio', 0.10), 0.10),
            0.0,
        )
        self.strong_trend_max_pullback_pct = max(
            self._safe_float(self.config.get('strong_trend_max_pullback_pct', 0.0008), 0.0008),
            0.0,
        )
        self.strong_trend_short_max_rsi = self._safe_float(
            self.config.get('strong_trend_short_max_rsi', 42.0),
            42.0,
        )
        self.strong_trend_long_min_rsi = self._safe_float(
            self.config.get('strong_trend_long_min_rsi', 58.0),
            58.0,
        )
        self.keep_pending_entry_on_stretched = bool(
            self.config.get('keep_pending_entry_on_stretched', True)
        )

        self.phase_switch_loss_pct = self._safe_float(self.config.get('phase_switch_loss_pct', 0.035), 0.035)
        self.phase_switch_min_layer = max(int(self.config.get('phase_switch_min_layer', 3)), 1)
        self.phase_switch_layer = max(int(self.config.get('phase_switch_layer', 4)), 2)
        self.phase1_max_layers = max(int(self.config.get('phase1_max_layers', 3)), 1)
        self.phase1_first_order_ratio = self._safe_float(self.config.get('phase1_first_order_ratio', 0.025), 0.025)
        self.phase1_layer_multipliers = list(self.config.get('phase1_layer_multipliers', [1, 1.15, 1.35]))
        self.phase1_layer_min_gap_pct = max(
            self._safe_float(self.config.get('phase1_layer_min_gap_pct', 0.0045), 0.0045),
            0.0045,
        )
        self.phase1_layer_min_gap_atr_multiplier = max(
            self._safe_float(self.config.get('phase1_layer_min_gap_atr_multiplier', 1.2), 1.2),
            1.0,
        )
        self.phase1_layer_trigger_base_pct = max(
            self._safe_float(self.config.get('phase1_layer_trigger_base_pct', 0.0045), 0.0045),
            0.0045,
        )
        self.phase1_layer_trigger_atr_multiplier = max(
            self._safe_float(self.config.get('phase1_layer_trigger_atr_multiplier', 1.2), 1.2),
            1.0,
        )
        self.phase2_extra_layers = max(int(self.config.get('phase2_extra_layers', self.config.get('phase2_max_layers', 6))), 1)
        self.phase2_layer_multipliers = list(self.config.get('phase2_layer_multipliers', [1.7, 2.1, 2.6, 3.2, 3.9, 4.8]))
        self.phase2_layer_min_gap_pct = self._safe_float(self.config.get('phase2_layer_min_gap_pct', 0.010), 0.010)
        self.phase2_layer_min_gap_atr_multiplier = self._safe_float(
            self.config.get('phase2_layer_min_gap_atr_multiplier', 1.4),
            1.4,
        )
        self.phase2_layer_trigger_base_pct = self._safe_float(self.config.get('phase2_layer_trigger_base_pct', 0.012), 0.012)
        self.phase2_layer_trigger_atr_multiplier = self._safe_float(
            self.config.get('phase2_layer_trigger_atr_multiplier', 1.5),
            1.5,
        )
        if len(self.phase1_layer_multipliers) < self.phase1_max_layers:
            raise ValueError("phase1_layer_multipliers 长度不能小于 phase1_max_layers")
        if len(self.phase2_layer_multipliers) < self.phase2_extra_layers:
            raise ValueError("phase2_layer_multipliers 长度不能小于 phase2_extra_layers")

        self.max_layers = self.phase1_max_layers + self.phase2_extra_layers
        self.layer_multipliers = self.phase1_layer_multipliers + self.phase2_layer_multipliers
        self.first_order_ratio = self.phase1_first_order_ratio

        # 保留原来的 ADX / ATR 波动率动态止盈，再用层数系数逐层收紧。
        # 列表不足 max_layers 时沿用最后一项。
        default_activation_layer_multipliers = [
            1.00, 0.90, 0.80, 0.70, 0.60, 0.52, 0.44, 0.37, 0.30,
        ]
        default_drawdown_layer_multipliers = [
            1.00, 0.92, 0.84, 0.76, 0.68, 0.60, 0.52, 0.44, 0.36,
        ]
        self.trailing_activation_layer_multipliers = self._normalize_layer_schedule(
            self.config.get('trailing_activation_layer_multipliers'),
            default_activation_layer_multipliers,
            minimum=0.05,
            maximum=1.0,
        )
        self.trailing_drawdown_layer_multipliers = self._normalize_layer_schedule(
            self.config.get('trailing_drawdown_layer_multipliers'),
            default_drawdown_layer_multipliers,
            minimum=0.05,
            maximum=1.0,
        )

        self.level_offset_pct = self._safe_float(self.config.get('level_offset_pct', 0.0004), 0.0004)  # 结构位偏移 0.04%（约30点）
        self.add_layer_base_offset_pct = self.config.get('add_layer_base_offset_pct', 0.005)  # 固定兜底偏移 0.5% * 层数
        self.structure_refresh_threshold = self.config.get('structure_refresh_threshold', 0.008)  # 结构变化阈值 0.8%

        self.structure_min_gap_pct = self._safe_float(self.config.get('structure_min_gap_pct', 0.005), 0.005)
        self.structure_min_gap_atr_multiplier = self._safe_float(
            self.config.get('structure_min_gap_atr_multiplier', 0.8),
            0.8,
        )
        raw_fallback_tfs = self.config.get('sr_fallback_timeframes', ['4h', '1d', '3d', '1w'])
        if isinstance(raw_fallback_tfs, (list, tuple)):
            self.sr_fallback_timeframes = [
                str(tf).strip() for tf in raw_fallback_tfs if str(tf).strip()
            ]
        else:
            self.sr_fallback_timeframes = ['4h', '1d', '3d', '1w']
        self.sr_htf_lookback = max(
            int(self._safe_float(self.config.get('sr_htf_lookback', 100), 100)),
            30,
        )
        self.volume_flow_gate_enabled = bool(self.config.get('volume_flow_gate_enabled', True))
        self.volume_gate_min_rvol = max(
            self._safe_float(self.config.get('volume_gate_min_rvol', 0.65), 0.65),
            0.0,
        )
        self.volume_gate_directional_min_ratio = max(
            self._safe_float(self.config.get('volume_gate_directional_min_ratio', 0.80), 0.80),
            0.0,
        )
        self.derivatives_flow_gate_enabled = bool(self.config.get('derivatives_flow_gate_enabled', True))
        self.derivatives_long_min_taker_lsr = max(
            self._safe_float(self.config.get('derivatives_long_min_taker_lsr', 0.72), 0.72),
            0.1,
        )
        self.derivatives_short_max_taker_lsr = max(
            self._safe_float(self.config.get('derivatives_short_max_taker_lsr', 1.38), 1.38),
            1.0,
        )
        self.derivatives_oi_drop_block_pct = max(
            self._safe_float(self.config.get('derivatives_oi_drop_block_pct', 0.0035), 0.0035),
            0.0,
        )
        self.funding_rate_extreme_block = max(
            self._safe_float(self.config.get('funding_rate_extreme_block', 0.0004), 0.0004),
            0.0,
        )
        self.orderbook_gate_enabled = bool(self.config.get('orderbook_gate_enabled', True))
        self.orderbook_depth_limit = min(
            max(10, int(self._safe_float(self.config.get('orderbook_depth_limit', 50), 50))),
            100,
        )
        self.orderbook_long_min_bid_ask_ratio = max(
            self._safe_float(self.config.get('orderbook_long_min_bid_ask_ratio', 0.30), 0.30),
            0.05,
        )
        self.orderbook_short_max_bid_ask_ratio = max(
            self._safe_float(self.config.get('orderbook_short_max_bid_ask_ratio', 3.30), 3.30),
            1.0,
        )
        self.orderbook_wall_cooldown_sec = max(
            self._safe_float(self.config.get('orderbook_wall_cooldown_sec', 60.0), 60.0),
            0.0,
        )
        self.orderbook_wall_clear_confirm_polls = max(
            1,
            int(self._safe_float(self.config.get('orderbook_wall_clear_confirm_polls', 2), 2)),
        )
        self.orderbook_wall_strong_clear_long_ratio = max(
            self._safe_float(self.config.get('orderbook_wall_strong_clear_long_ratio', 1.20), 1.20),
            1.0,
        )
        self.orderbook_wall_strong_clear_short_ratio = min(
            max(
                self._safe_float(
                    self.config.get('orderbook_wall_strong_clear_short_ratio', 0.83), 0.83
                ),
                0.05,
            ),
            1.0,
        )
        self._orderbook_wall_memory: Dict[str, Dict[str, Any]] = {}
        self._derivatives_snapshot_cache: Optional[Dict[str, Any]] = None
        # SR 入场闸门：趋势信号贴近关键支撑/阻力时不追入，等有效破位再进
        self.sr_entry_gate_enabled = bool(self.config.get('sr_entry_gate_enabled', True))
        self.sr_gate_zone_atr_multiplier = min(
            self._safe_float(
                self.config.get('sr_gate_zone_atr_multiplier', 0.45),
                0.45,
            ),
            0.50,
        )
        self.sr_gate_breakout_buffer_atr_multiplier = self._safe_float(
            self.config.get('sr_gate_breakout_buffer_atr_multiplier', 0.25),
            0.25,
        )
        self.sr_gate_breakout_confirm_bars = max(
            1, int(self._safe_float(self.config.get('sr_gate_breakout_confirm_bars', 1), 1))
        )
        # 破位确认关注位（in-memory，防插针：盘中跌破但收盘未确认时继续拦截）
        self._sr_gate_watch: Optional[Dict[str, Any]] = None
        # 结构收紧止盈：价格贴近对手结构位（空看支撑/多看阻力）时提前激活
        # 移动止盈并压缩回撤容忍；位上反弹提前锁利，突破穿透继续跟趋势
        self.structure_tp_enabled = bool(self.config.get('structure_tp_enabled', False))
        self.structure_tp_zone_atr_multiplier = self._safe_float(
            self.config.get('structure_tp_zone_atr_multiplier', 0.5),
            0.5,
        )
        self.structure_tp_drawdown_multiplier = min(
            max(self._safe_float(self.config.get('structure_tp_drawdown_multiplier', 0.5), 0.5), 0.05),
            1.0,
        )
        self.structure_tp_trail_ratio_floor = min(
            max(self._safe_float(self.config.get('structure_tp_trail_ratio_floor', 0.05), 0.05), 0.01),
            0.5,
        )
        self.structure_tp_sr_refresh_sec = max(
            self._safe_float(self.config.get('structure_tp_sr_refresh_sec', 60.0), 60.0),
            10.0,
        )
        # 行情点位动态止盈扩展参数（0 表示不启用，保持旧测试向后兼容）
        self.structure_tp_early_activation_pct = max(
            self._safe_float(self.config.get('structure_tp_early_activation_pct', 0.0), 0.0),
            0.0,
        )
        self.structure_tp_open_space_atr_multiplier = max(
            self._safe_float(self.config.get('structure_tp_open_space_atr_multiplier', 0.0), 0.0),
            0.0,
        )
        self.structure_tp_open_space_drawdown_boost = max(
            self._safe_float(self.config.get('structure_tp_open_space_drawdown_boost', 1.0), 1.0),
            1.0,
        )
        self.rsi_tp_tighten_overbought = self._safe_float(
            self.config.get('rsi_tp_tighten_overbought', 0.0), 0.0
        )
        self.rsi_tp_tighten_oversold = self._safe_float(
            self.config.get('rsi_tp_tighten_oversold', 0.0), 0.0
        )
        # 提前保本护城河：未激活移动止盈前，第1层浮盈达标即提前挂交易所微利保本保护单
        self.pre_tp_breakeven_enabled = bool(self.config.get('pre_tp_breakeven_enabled', False))
        self.pre_tp_breakeven_trigger_pct = max(
            self._safe_float(self.config.get('pre_tp_breakeven_trigger_pct', 0.0072), 0.0072),
            0.0,
        )
        self.pre_tp_breakeven_lock_pct = max(
            self._safe_float(self.config.get('pre_tp_breakeven_lock_pct', 0.0042), 0.0042),
            0.0,
        )
        # 目标解套均价动态反推补仓量（带安全倍率护栏）
        self.dynamic_target_avg_sizing_enabled = bool(
            self.config.get('dynamic_target_avg_sizing_enabled', False)
        )
        self.dynamic_target_rebound_base = min(
            max(self._safe_float(self.config.get('dynamic_target_rebound_base', 0.44), 0.44), 0.25),
            0.60,
        )
        self.dynamic_target_rebound_min = min(
            max(self._safe_float(self.config.get('dynamic_target_rebound_min', 0.36), 0.36), 0.25),
            self.dynamic_target_rebound_base,
        )
        self.dynamic_sizing_min_scale = min(
            max(self._safe_float(self.config.get('dynamic_sizing_min_scale', 0.85), 0.85), 0.50),
            1.0,
        )
        self.dynamic_sizing_max_scale = max(
            self._safe_float(self.config.get('dynamic_sizing_max_scale', 1.50), 1.50),
            1.0,
        )
        # 多层解套移动止损（先保本锁+0.26%，再按28%呼吸空间步步上移吃大波段）
        self.multi_layer_trailing_stop_enabled = bool(
            self.config.get('multi_layer_trailing_stop_enabled', False)
        )
        self.multi_layer_trailing_drawdown_ratio = min(
            max(self._safe_float(self.config.get('multi_layer_trailing_drawdown_ratio', 0.28), 0.28), 0.16),
            0.40,
        )
        self.multi_layer_breakeven_lock_pct = max(
            self._safe_float(self.config.get('multi_layer_breakeven_lock_pct', 0.0026), 0.0026),
            0.0,
        )
        self.multi_layer_trailing_min_buffer_pct = max(
            self._safe_float(self.config.get('multi_layer_trailing_min_buffer_pct', 0.0024), 0.0024),
            0.0,
        )
        self.trailing_min_abs_drawdown_pct = max(
            self._safe_float(
                self.config.get('trailing_min_abs_drawdown_pct', 0.0018),
                0.0018,
            ),
            0.0,
        )
        # SR 结果缓存与收紧状态转换标记（in-memory）
        self._structure_tp_sr_cache: Dict[str, Any] = {'at': 0.0, 'sr': None}
        self._structure_tp_last_active = False
        # RSI 极端过滤：趋势信号在恐慌超卖/狂拉超买时不追首仓，等情绪修复再进
        # 限制超卖阈值 ≤ 25、超买阈值 ≥ 75，避免把正常顺势行情锁死
        self.rsi_extreme_entry_filter_enabled = bool(
            self.config.get('rsi_extreme_entry_filter_enabled', True)
        )
        self.rsi_extreme_oversold_block = min(
            self._safe_float(
                self.config.get('rsi_extreme_oversold_block', 25.0), 25.0
            ),
            25.0,
        )
        self.rsi_extreme_overbought_block = max(
            self._safe_float(
                self.config.get('rsi_extreme_overbought_block', 75.0), 75.0
            ),
            75.0,
        )
        # 瀑布流放行：默认关闭，防止在连跌/连涨末端绕过 RSI 极端与 EMA 拉伸闸造成追底/追顶被套
        self.waterfall_override_enabled = bool(
            self.config.get('waterfall_override_enabled', False)
        )
        self.waterfall_confirm_bars = min(
            max(2, int(self._safe_float(self.config.get('waterfall_confirm_bars', 2), 2))),
            2,
        )
        self.waterfall_close_pos_threshold = min(
            max(self._safe_float(self.config.get('waterfall_close_pos_threshold', 0.30), 0.30), 0.05),
            0.45,
        )
        # V反转闸：恐慌洗盘后价格V型反弹中不追空（对称：狂热冲顶后回落不追多），
        # 全部由K线/指标判定，反弹夭折或恢复顺势推进后自动解除
        self.v_reversal_gate_enabled = bool(self.config.get('v_reversal_gate_enabled', True))
        self.v_reversal_lookback_bars = min(
            max(10, int(self._safe_float(self.config.get('v_reversal_lookback_bars', 12), 12))),
            24,
        )
        self.v_reversal_washout_rsi_short = self._safe_float(
            self.config.get('v_reversal_washout_rsi_short', 20.0), 20.0
        )
        self.v_reversal_washout_rsi_long = self._safe_float(
            self.config.get('v_reversal_washout_rsi_long', 80.0), 80.0
        )
        self.v_reversal_bounce_atr_multiplier = max(
            self._safe_float(self.config.get('v_reversal_bounce_atr_multiplier', 0.8), 0.8),
            0.8,
        )
        # 同方向重入冷却：一轮结束后 N 分钟内禁同方向首仓，防止止盈后立刻追单
        self.reentry_cooldown_minutes = self._safe_float(
            self.config.get('reentry_cooldown_minutes', 45.0), 45.0
        )
        # EMA 拉伸闸：趋势首仓时价格偏离 EMA fast 超过 k×ATR 不追，等回踩修复再进（多空对称）
        self.ema_stretch_gate_enabled = bool(self.config.get('ema_stretch_gate_enabled', True))
        self.ema_stretch_atr_multiplier = min(
            max(self._safe_float(self.config.get('ema_stretch_atr_multiplier', 1.6), 1.6), 0.1),
            1.65,
        )
        # 准极值联合拉伸收紧：当 RSI 进入衰竭边缘（空单 <=32 / 多单 >=68）时，自动收紧允许偏离 EMA 的 ATR 倍数
        self.ema_stretch_exhaustion_enabled = bool(
            self.config.get('ema_stretch_exhaustion_enabled', True)
        )
        self.ema_stretch_exhaustion_short_rsi = self._safe_float(
            self.config.get('ema_stretch_exhaustion_short_rsi', 32.0), 32.0
        )
        self.ema_stretch_exhaustion_long_rsi = self._safe_float(
            self.config.get('ema_stretch_exhaustion_long_rsi', 68.0), 68.0
        )
        self.ema_stretch_exhaustion_atr_multiplier = self._safe_float(
            self.config.get('ema_stretch_exhaustion_atr_multiplier', 0.95), 0.95
        )
        # 同向波段空间重置：上一单止盈后，再次同向首仓需满足“已回踩靠近 EMA20 修复”或“健康破前极值”
        self.wave_reset_enabled = bool(self.config.get('wave_reset_enabled', True))
        self.wave_reset_pullback_atr_multiplier = self._safe_float(
            self.config.get('wave_reset_pullback_atr_multiplier', 0.75), 0.75
        )
        self.wave_reset_breakout_atr_multiplier = self._safe_float(
            self.config.get('wave_reset_breakout_atr_multiplier', 0.30), 0.30
        )
        self.wave_reset_ttl_sec = max(
            self._safe_float(self.config.get('wave_reset_ttl_sec', 7200.0), 7200.0),
            60.0,
        )
        self.wave_reset_min_pullback_sec = max(
            self._safe_float(self.config.get('wave_reset_min_pullback_sec', 180.0), 180.0),
            0.0,
        )
        self.wave_reset_retrace_atr_multiplier = max(
            self._safe_float(self.config.get('wave_reset_retrace_atr_multiplier', 0.45), 0.45),
            0.0,
        )
        self.htf_trend_gate_enabled = bool(self.config.get('htf_trend_gate_enabled', True))
        self.htf_trend_gate_atr_buffer = max(
            self._safe_float(self.config.get('htf_trend_gate_atr_buffer', 0.15), 0.15),
            0.0,
        )
        self.htf_rsi_extreme_oversold_block = self._safe_float(
            self.config.get('htf_rsi_extreme_oversold_block', 26.0), 26.0
        )
        self.htf_rsi_extreme_overbought_block = self._safe_float(
            self.config.get('htf_rsi_extreme_overbought_block', 74.0), 74.0
        )
        self.live_candle_counter_atr_ratio = max(
            self._safe_float(self.config.get('live_candle_counter_atr_ratio', 0.45), 0.45),
            0.0,
        )
        self.trend_ema_min_spread_atr_ratio = max(
            self._safe_float(self.config.get('trend_ema_min_spread_atr_ratio', 0.18), 0.18),
            0.0,
        )
        self.phase2_trailing_activation_min_pct = max(
            self._safe_float(self.config.get('phase2_trailing_activation_min_pct', 0.0030), 0.0030),
            0.001,
        )
        self.shallow_counter_trailing_activation_pct = max(
            self._safe_float(
                self.config.get('shallow_counter_trailing_activation_pct', 0.0030),
                0.0030,
            ),
            0.001,
        )
        self.shallow_layer_escape_minutes = max(
            self._safe_float(self.config.get('shallow_layer_escape_minutes', 25.0), 25.0),
            5.0,
        )
        self.structure_max_layer_gap_pct = max(
            self._safe_float(self.config.get('structure_max_layer_gap_pct', 0.032), 0.032),
            0.01,
        )
        self.deep_layer_lock_closer_move = bool(
            self.config.get('deep_layer_lock_closer_move', True)
        )
        self.layer1_stale_escape_enabled = bool(
            self.config.get('layer1_stale_escape_enabled', True)
        )
        self.layer1_stale_escape_minutes = max(
            self._safe_float(self.config.get('layer1_stale_escape_minutes', 45.0), 45.0),
            5.0,
        )
        self.layer1_stale_breakeven_pct = max(
            self._safe_float(self.config.get('layer1_stale_breakeven_pct', 0.0018), 0.0018),
            0.0005,
        )
        self.layer1_ultra_stale_escape_minutes = max(
            self._safe_float(self.config.get('layer1_ultra_stale_escape_minutes', 60.0), 60.0),
            15.0,
        )
        self.layer1_ultra_stale_min_profit_pct = self._safe_float(
            self.config.get('layer1_ultra_stale_min_profit_pct', -0.0005),
            -0.0005,
        )
        self.trailing_profit_lock_floor_pct = max(
            self._safe_float(self.config.get('trailing_profit_lock_floor_pct', 0.0), 0.0),
            0.0,
        )
        # 破位记忆：一轮在关键结构位附近离场后，该位置被 sr_timeframe 收盘确认破位前
        # 禁止同方向趋势首仓（空单对支撑/多单对阻力），防止"刚证明有效的位置"立刻反向再进
        self.break_memory_enabled = bool(self.config.get('break_memory_enabled', True))
        self.break_memory_zone_atr_multiplier = self._safe_float(
            self.config.get('break_memory_zone_atr_multiplier', 0.30), 0.30
        )
        self.break_memory_invalidate_atr_multiplier = self._safe_float(
            self.config.get('break_memory_invalidate_atr_multiplier', 0.50), 0.50
        )
        self.sr_gate_fast_confirm_enabled = bool(
            self.config.get('sr_gate_fast_confirm_enabled', True)
        )
        self.sr_gate_fast_confirm_bars = max(
            2, int(self._safe_float(self.config.get('sr_gate_fast_confirm_bars', 2), 2))
        )
        self.break_memory_ttl_sec = max(
            self._safe_float(self.config.get('break_memory_ttl_sec', 172800.0), 172800.0),
            60.0,
        )
        self._break_memory: Optional[Dict[str, Any]] = None
        # 均值回归突破闸：均值回归首仓不得逆着已被整体突破的价值区间开单（防单边行情接刀）
        self.mr_breakout_gate_enabled = bool(self.config.get('mr_breakout_gate_enabled', True))
        # 变盘熔断：ADX 短时间快速抬升说明横盘转单边，暂停均值回归新首仓
        self.adx_regime_shift_enabled = bool(self.config.get('adx_regime_shift_enabled', True))
        self.adx_regime_shift_rise_block = self._safe_float(
            self.config.get('adx_regime_shift_rise_block', 10.0), 10.0
        )
        self.adx_regime_shift_lookback_bars = max(
            2, int(self._safe_float(self.config.get('adx_regime_shift_lookback_bars', 6), 6))
        )
        self.entry_gate_state_file = ROOT / 'data' / 'entry-gate-state.json'
        self._last_cycle_end_ts = 0.0
        self._last_cycle_side: Optional[str] = None
        self._last_cycle_exit_price = 0.0
        self._load_entry_gate_state()

        self.layer_min_gap_pct = self._safe_float(self.config.get('layer_min_gap_pct', self.phase2_layer_min_gap_pct), self.phase2_layer_min_gap_pct)
        self.layer_min_gap_atr_multiplier = self._safe_float(
            self.config.get('layer_min_gap_atr_multiplier', self.phase2_layer_min_gap_atr_multiplier),
            self.phase2_layer_min_gap_atr_multiplier,
        )
        self.layer_trigger_base_pct = self._safe_float(
            self.config.get('layer_trigger_base_pct', self.phase2_layer_trigger_base_pct),
            self.phase2_layer_trigger_base_pct,
        )
        self.layer_trigger_atr_multiplier = self._safe_float(
            self.config.get('layer_trigger_atr_multiplier', self.phase2_layer_trigger_atr_multiplier),
            self.phase2_layer_trigger_atr_multiplier,
        )
        self.layer_trigger_type = str(self.config.get('layer_trigger_type', 'mark_price')).lower()
        self.use_ema_structure = bool(self.config.get('use_ema_structure', False))

        self.fee_rate = self.config.get('fee_rate', 0.0005)         # taker 0.05%
        self.maker_fee_rate = max(
            self._safe_float(self.config.get('maker_fee_rate', 0.0002), 0.0002),
            0.0,
        )
        self.exit_maker_first_enabled = bool(
            self.config.get('exit_maker_first_enabled', True)
        )
        self.exit_maker_wait_seconds = min(
            max(self._safe_float(self.config.get('exit_maker_wait_seconds', 3.5), 3.5), 0.5),
            10.0,
        )
        self.max_loss_pct = self.config.get('max_loss_pct', 0.50)   # -50%
        default_protective_floor = max(2 * self.fee_rate * max(float(self.leverage), 1.0) + 0.002, 0.005)
        self.protective_stop_enabled = bool(self.config.get('protective_stop_enabled', True))
        self.protective_stop_trigger_type = str(
            self.config.get('protective_stop_trigger_type', 'mark_price')
        ).lower()
        self.protective_stop_execute_price = self._safe_float(
            self.config.get('protective_stop_execute_price', 0.0),
            0.0,
        )
        self.protective_stop_profit_lock_ratio = self._safe_float(
            self.config.get('protective_stop_profit_lock_ratio', 0.75),
            0.75,
        )
        self.protective_stop_min_profit_pct = self._safe_float(
            self.config.get('protective_stop_min_profit_pct', default_protective_floor),
            default_protective_floor,
        )
        self.protective_stop_update_step_pct = self._safe_float(
            self.config.get('protective_stop_update_step_pct', 0.001),
            0.001,
        )
        # 插针预挂：交易所侧止盈方向条件单，激活前持续挂着，秒级插针也能成交
        self.wick_prearm_enabled = bool(self.config.get('wick_prearm_enabled', True))
        self.wick_prearm_trigger_type = str(
            self.config.get('wick_prearm_trigger_type', 'last_price')
        ).lower()
        if self.wick_prearm_trigger_type not in ('last_price', 'mark_price', 'index_price'):
            self.wick_prearm_trigger_type = 'last_price'
        self.wick_prearm_update_step_pct = max(
            self._safe_float(self.config.get('wick_prearm_update_step_pct', 0.001), 0.001),
            0.0001,
        )
        # 仅 PHASE2（救仓）预挂：PHASE1 新趋势仓不挂，保任移动止盈跟波段的能力；
        # 救仓仓优先确定性，触碰阈值即落袋。否则预挂会在激活前抢先成交，
        # 等于把移动止盈废掉（last价 tick 级永远快过 20s 轮询的 mark价激活）
        self.wick_prearm_phase2_only = bool(self.config.get('wick_prearm_phase2_only', True))
        self.trailing_activation_min_pct = max(
            self._safe_float(
                self.config.get('trailing_activation_min_pct', self.protective_stop_min_profit_pct),
                self.protective_stop_min_profit_pct,
            ),
            0.0001,
        )
        self.trailing_activation_max_pct = max(
            self._safe_float(self.config.get('trailing_activation_max_pct', 0.01), 0.01),
            self.trailing_activation_min_pct,
        )
        self.trailing_drawdown_min_ratio = min(
            max(self._safe_float(self.config.get('trailing_drawdown_min_ratio', 0.10), 0.10), 0.01),
            0.95,
        )

        self.loop_interval = self.config.get('loop_interval', 20)
        self.error_sleep = self.config.get('error_sleep', 60)
        self.min_balance = self.config.get('min_balance', 10.0)
        self.order_margin_safety_ratio = self.config.get('order_margin_safety_ratio', 0.95)
        self.entry_amount_refresh_tolerance = max(
            self._safe_float(self.config.get('entry_amount_refresh_tolerance', 0.01), 0.01),
            0.0,
        )
        self.insufficient_balance_shrink_ratio = self.config.get('insufficient_balance_shrink_ratio', 0.90)
        self.ws_risk_monitor_enabled = bool(
            self.config.get('ws_risk_monitor_enabled', self.config.get('wsEnabled', True))
        )
        self.ws_risk_check_interval = max(float(self.config.get('ws_risk_check_interval', 0.25)), 0.10)
        self.ws_risk_context_refresh_sec = max(float(self.config.get('ws_risk_context_refresh_sec', 5.0)), 1.0)
        self.ws_risk_log_step_pct = max(float(self.config.get('ws_risk_log_step_pct', 0.25)), 0.05) / 100
        self.local_snapshot_enabled = bool(self.config.get('local_snapshot_enabled', True))
        self.local_snapshot_interval = max(float(self.config.get('local_snapshot_interval', 1.0)), 0.25)
        self.local_snapshot_market_interval = max(
            float(self.config.get('local_snapshot_market_interval', 5.0)),
            self.local_snapshot_interval,
        )
        self.local_snapshot_trade_interval = max(float(self.config.get('local_snapshot_trade_interval', 6.0)), 1.0)
        self.local_snapshot_ledger_interval = max(float(self.config.get('local_snapshot_ledger_interval', 30.0)), 5.0)

        self.state_lock = threading.RLock()
        self.action_lock = threading.RLock()
        self.runtime_save_lock = threading.Lock()
        self.snapshot_lock = threading.Lock()
        self._exit_in_progress = threading.Event()
        self._risk_stop_event = threading.Event()
        self._risk_thread: Optional[threading.Thread] = None
        self._risk_context: Optional[Dict[str, Any]] = None
        self._risk_context_at = 0.0
        self._risk_context_key: Optional[Tuple[Any, ...]] = None
        self._last_risk_log_profit_pct = 0.0
        self._last_risk_rest_position_at = 0.0
        self._last_live_snapshot_at = 0.0
        self._last_live_market_at = 0.0
        self._last_live_trades_at = 0.0
        self._last_live_ledger_at = 0.0
        self._live_snapshot_cache: Dict[str, Any] = {}
        self._state_sync_required = False
        self._state_sync_reason = ""
        self._pending_exit_prefer_maker = False
        self._protective_stop_retry_after = 0.0
        self._protective_stop_fail_streak = 0
        self._stale_protective_stop_ids: List[str] = []

        self.exchange = self._init_exchange()
        self.markets = None

        self.state = RuntimeState(symbol=self.symbol)
        self._load_runtime_state()
        self._replay_first_entry_order()
        self._last_risk_log_profit_pct = self.state.best_profit_pct

    # =========================================================
    # 基础工具
    # =========================================================
    def _load_json(self, path, default=None):
        path = Path(path)
        if path.exists():
            with open(path, 'r', encoding='utf-8') as f:
                return json.load(f)
        return {} if default is None else default

    def _save_json(self, path, data):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = path.with_suffix(
            path.suffix
            + f'.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex}.tmp'
        )
        try:
            with open(temp_path, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            # Windows readers (dashboard、Defender、索引器等) 可能会在极短时间内
            # 以不共享删除的方式占用目标文件，使原子替换报 WinError 5/32/33。
            # 始终重试同一个已完整写好的临时文件，既保留原子性，也不先删除旧状态。
            replace_retry_delays = (0.02, 0.05, 0.10, 0.20, 0.40)
            for attempt in range(len(replace_retry_delays) + 1):
                try:
                    os.replace(temp_path, path)
                    break
                except OSError as exc:
                    if getattr(exc, 'winerror', None) not in {5, 32, 33}:
                        raise
                    if attempt >= len(replace_retry_delays):
                        raise
                    time.sleep(replace_retry_delays[attempt])
        finally:
            try:
                temp_path.unlink(missing_ok=True)
            except OSError:
                pass

    def _now_str(self):
        return time.strftime("%Y-%m-%dT%H:%M:%S")

    def _format_timestamp_ms(self, timestamp_ms: Any) -> Optional[str]:
        if not timestamp_ms:
            return None
        try:
            return datetime.fromtimestamp(float(timestamp_ms) / 1000).isoformat(timespec="seconds")
        except (TypeError, ValueError, OSError):
            return None

    @contextlib.contextmanager
    def _silence_output(self):
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer), contextlib.redirect_stderr(buffer):
            yield

    def _quiet_call(self, fn, *args, **kwargs):
        with self._silence_output():
            return fn(*args, **kwargs)

    def _init_exchange(self):
        return create_exchange_adapter(self.config)

    def _ensure_markets(self):
        if self.markets is None:
            self.markets = self.exchange.load_markets()

    def _bootstrap_exchange(self):
        while True:
            try:
                self.setup_account()
                self._ensure_markets()
                self.sync_state_with_exchange()
                return
            except KeyboardInterrupt:
                raise
            except Exception as e:
                print(f"⚠️ 启动阶段连接交易所失败: {e}")
                print(f"⏳ {self.error_sleep} 秒后自动重试，不退出策略")
                time.sleep(self.error_sleep)

    def _market(self):
        self._ensure_markets()
        return self.exchange.market(self.symbol)

    def _safe_float(self, value, default=0.0) -> float:
        try:
            if value is None:
                return default
            return float(value)
        except Exception:
            return default

    def _normalize_layer_schedule(
        self,
        raw_values: Any,
        defaults: List[float],
        minimum: float,
        maximum: float,
    ) -> List[float]:
        configured = list(raw_values) if isinstance(raw_values, (list, tuple)) else []
        fallback_values = list(defaults) or [minimum]
        normalized: List[float] = []
        for index in range(max(int(self.max_layers), 1)):
            fallback = fallback_values[min(index, len(fallback_values) - 1)]
            raw_value = configured[index] if index < len(configured) else fallback
            value = min(max(self._safe_float(raw_value, fallback), minimum), maximum)
            if normalized:
                # 配置写反时也不能让深层仓位比浅层更晚止盈。
                value = min(value, normalized[-1])
            normalized.append(value)
        return normalized

    @staticmethod
    def _layer_schedule_value(values: List[float], layer: int, default: float) -> float:
        if not values:
            return default
        index = min(max(int(layer or 1), 1), len(values)) - 1
        return float(values[index])

    def _fallback_trailing_values_for_layer(self, layer: Optional[int] = None) -> Tuple[float, float]:
        effective_layer = max(int(layer if layer is not None else self.state.layer), 1)
        activation_floor = max(
            self._safe_float(getattr(self, 'trailing_activation_min_pct', 0.005), 0.005),
            0.0001,
        )
        drawdown_multiplier = self._layer_schedule_value(
            getattr(self, 'trailing_drawdown_layer_multipliers', [1.0]),
            effective_layer,
            1.0,
        )
        trail_ratio = max(
            self._safe_float(getattr(self, 'trailing_drawdown_min_ratio', 0.10), 0.10),
            0.25 * drawdown_multiplier,
        )
        return activation_floor, trail_ratio

    def _tighten_active_trail_ratio(self, candidate: float) -> float:
        normalized = min(max(self._safe_float(candidate, 0.0), 0.01), 0.95)
        changed = False
        with self.state_lock:
            current = self._safe_float(self.state.active_trailing_drawdown_ratio, 0.0)
            if current <= 0 or normalized < current - 1e-12:
                self.state.active_trailing_drawdown_ratio = normalized
                current = normalized
                changed = True
        if changed:
            self._save_runtime_state()
        return current

    def _layer1_trend_context(self, context) -> bool:
        """顺势首仓（PHASE1 第1层、非逆势）判定：结构墙临时收紧与 ATR 呼吸空间只对其生效。"""
        if not context:
            return False
        try:
            layer = int(getattr(self.state, 'layer', 1) or 1)
            ctx_layer = int(context.get('layer', layer) or layer)
        except (TypeError, ValueError):
            return False
        return (
            layer == 1 and ctx_layer == 1
            and str(getattr(self.state, 'phase', 'PHASE1') or 'PHASE1').upper() == 'PHASE1'
            and context.get('counter_trend', True) is False
        )

    def _resolve_active_trail_ratio(self, context, trail_ratio: float) -> float:
        """贴墙临时收紧只作用于当次判断，不写入粘性回撤比例。

        顺势首仓只把未经结构调整的基础回撤比例做“只紧不松”落盘，贴墙收紧/真空放宽
        按当次结构动态叠加：位上反弹提前锁利，穿透结构墙后立即恢复原回撤空间。
        RSI 狂热收紧、逆势/多层仓位仍沿用原有永久收紧逻辑。
        """
        st = (context or {}).get('structure_tp') or {}
        base = self._safe_float((context or {}).get('base_trail_ratio'), 0.0)
        candidate = self._safe_float(trail_ratio, 0.0)
        if (base > 0 and candidate > 0 and self._layer1_trend_context(context)
                and not st.get('rsi_climax_tightened')):
            persisted = self._tighten_active_trail_ratio(base)
            return min(max(persisted * candidate / base, 0.01), 0.95)
        return self._tighten_active_trail_ratio(trail_ratio)

    def _server_protective_trail_ratio(self, context, trail_ratio: float) -> float:
        """Gate 服务端保护单只紧不松：贴墙临时收紧不传给服务端单，避免蹭一下结构区就把保护单永久锁死。"""
        st = (context or {}).get('structure_tp') or {}
        if (self._layer1_trend_context(context) and st.get('active')
                and not st.get('rsi_climax_tightened')):
            persisted = self._safe_float(getattr(self.state, 'active_trailing_drawdown_ratio', 0.0), 0.0)
            if persisted > 0:
                return max(persisted, self._safe_float(trail_ratio, persisted))
        return trail_ratio

    def _trend_layer1_atr_drawdown_pct(
        self,
        context,
        current_price: float = 0.0,
        *,
        ignore_wall: bool = False,
    ) -> float:
        """顺势首仓最小回撤呼吸空间：N×5m ATR 折算为 ROE；RSI 狂热（以及软件侧贴墙）时返回 0。"""
        if not getattr(self, 'trend_layer1_atr_trail_enabled', False):
            return 0.0
        if not self._layer1_trend_context(context):
            return 0.0
        st = context.get('structure_tp') or {}
        if st.get('rsi_climax_tightened') or (not ignore_wall and st.get('active')):
            return 0.0
        atr = self._safe_float(context.get('atr'), 0.0)
        price = self._safe_float(current_price, 0.0) or self._safe_float(context.get('current_price'), 0.0)
        mult = self._safe_float(getattr(self, 'trend_layer1_atr_trail_multiplier', 1.4), 1.4)
        lev = max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0)
        if atr <= 0 or price <= 0 or mult <= 0:
            return 0.0
        return min(atr / price * lev * mult, 0.022)

    def _trend_layer1_atr_profit_floor(self) -> float:
        """ATR 呼吸空间下的保底锁利（ROE），至少覆盖双边手续费。"""
        fee_floor = (
            2.0 * max(self._safe_float(getattr(self, 'fee_rate', 0.0005), 0.0005), 0.0)
            * max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0) + 0.0002
        )
        return max(
            self._safe_float(getattr(self, 'trend_layer1_atr_profit_floor_pct', 0.0032), 0.0032),
            fee_floor,
            0.0032,
        )

    def _mark_state_sync_required(self, reason: str) -> None:
        reason_text = str(reason or '').strip() or 'unknown'
        if not self._state_sync_required or reason_text != self._state_sync_reason:
            print(f"⚠️ 状态同步待重试: {reason_text}")
        self._state_sync_required = True
        self._state_sync_reason = reason_text

    def _clear_state_sync_required(self) -> None:
        self._state_sync_required = False
        self._state_sync_reason = ""

    def _amount_to_precision(self, amount: float) -> float:
        try:
            return float(self.exchange.amount_to_precision(self.symbol, amount))
        except Exception:
            return amount

    def _price_to_precision(self, price: float) -> float:
        try:
            return float(self.exchange.price_to_precision(self.symbol, price))
        except Exception:
            return price

    def _price_step(self) -> float:
        try:
            step = self._safe_float((self._market().get('precision') or {}).get('price'), 0.0)
            if step > 0:
                return step
        except Exception:
            pass
        return self._safe_float(getattr(self, 'price_precision', 0.0), 0.0)

    def _layer_price_to_safe_precision(
        self,
        price: float,
        side: str,
        anchor_price: float,
        spacing_ratio: float,
    ) -> float:
        raw_price = self._safe_float(price, 0.0)
        try:
            step = self._safe_float((self._market().get('precision') or {}).get('price'), 0.0)
        except Exception:
            step = 0.0
        if step > 0 and raw_price > 0:
            units = raw_price / step
            if side == 'short':
                raw_price = math.ceil(units - 1e-12) * step
            else:
                raw_price = math.floor(units + 1e-12) * step
        quantized = self._price_to_precision(raw_price)
        required_price = anchor_price * (
            1 + spacing_ratio if side == 'short' else 1 - spacing_ratio
        )
        tolerance = max(abs(anchor_price) * 1e-12, 1e-15)
        if step > 0:
            if side == 'short' and quantized + tolerance < required_price:
                quantized = self._price_to_precision(quantized + step)
            elif side != 'short' and quantized > required_price + tolerance:
                quantized = self._price_to_precision(max(quantized - step, 0.0))
        return quantized

    def _min_amount(self) -> float:
        market = self._market()
        return float(market.get('limits', {}).get('amount', {}).get('min') or 0)

    def _normalize_amount(self, amount: float) -> float:
        amount = self._amount_to_precision(amount)
        min_amount = self._min_amount()
        if min_amount > 0 and amount < min_amount:
            return 0.0
        return amount

    def _position_profit_pct(self, position: Dict[str, Any], current_price: Optional[float] = None) -> float:
        info = position.get('info') or {}
        entry_price = self._safe_float(position.get('entryPrice', info.get('openPriceAvg', 0)))
        live_price = self._safe_float(
            current_price,
            self._safe_float(position.get('markPrice', info.get('markPrice', 0))),
        )
        if entry_price > 0 and live_price > 0:
            side = str(position.get('side') or info.get('holdSide') or '').lower()
            leverage = self._safe_float(position.get('leverage', info.get('leverage', self.leverage)), self.leverage)
            if leverage <= 0:
                leverage = max(self.leverage, 1)
            direction = -1.0 if side in {'short', 'sell'} else 1.0
            return direction * ((live_price - entry_price) / entry_price) * leverage

        raw_percentage = position.get('percentage')
        if raw_percentage not in (None, ""):
            normalized = self._safe_float(raw_percentage, 0.0)
            if abs(normalized) > 1e-9:
                return normalized / 100

        unrealized = self._safe_float(position.get('unrealizedPnl', info.get('unrealizedPL', 0)))
        margin_size = self._safe_float(position.get('marginSize', info.get('marginSize', 0)))
        if margin_size > 0:
            return unrealized / margin_size

        mark_price = self._safe_float(position.get('markPrice', info.get('markPrice', 0)))
        if entry_price > 0 and mark_price > 0:
            side = str(position.get('side') or info.get('holdSide') or '').lower()
            leverage = self._safe_float(position.get('leverage', info.get('leverage', self.leverage)), self.leverage)
            if leverage <= 0:
                leverage = max(self.leverage, 1)
            direction = -1.0 if side in {'short', 'sell'} else 1.0
            return direction * ((mark_price - entry_price) / entry_price) * leverage

        return 0.0

    def _update_best_profit(self, current_profit_pct: float, source: str = "轮询", log_step_pct: Optional[float] = None) -> bool:
        if not math.isfinite(current_profit_pct):
            return False
        should_log = False
        with self.state_lock:
            if current_profit_pct <= self.state.best_profit_pct + 1e-9:
                return False
            self.state.best_profit_pct = current_profit_pct
            if log_step_pct is None:
                should_log = True
                self._last_risk_log_profit_pct = current_profit_pct
            elif (
                self._last_risk_log_profit_pct <= 0
                or current_profit_pct >= self._last_risk_log_profit_pct + log_step_pct
            ):
                should_log = True
                self._last_risk_log_profit_pct = current_profit_pct
        self._save_runtime_state()
        if should_log:
            print(f"📈 [{source}] 最高浮盈更新: {current_profit_pct*100:.2f}%")
        return True

    def _advance_trailing_peak(
        self,
        current_profit_pct: float,
        activate_pct: float,
        source: str = "轮询",
    ) -> Optional[float]:
        """Atomically arm from CURRENT profit and advance the active-only peak.

        Never retroactively arm on an old best_profit_pct when ADX, layer or
        configuration lowers the threshold. Once armed, protection stays sticky:
        a negative profit or a higher activation threshold must not veto exits.
        Legacy already-active snapshots retain their old peak on first use.
        """
        if not math.isfinite(current_profit_pct):
            return None
        changed = False
        newly_activated = False
        with self.state_lock:
            if not self.state.activated:
                if (not math.isfinite(activate_pct) or activate_pct <= 0
                        or current_profit_pct < activate_pct):
                    return None
                self.state.activated = True
                self.state.trailing_peak_profit_pct = current_profit_pct
                newly_activated = True
                changed = True
            else:
                peak = self.state.trailing_peak_profit_pct
                if peak is None:
                    peak = self._safe_float(self.state.best_profit_pct, 0.0)
                    if not math.isfinite(peak):
                        peak = 0.0
                    self.state.trailing_peak_profit_pct = max(peak, current_profit_pct, 0.0)
                    changed = True
                elif current_profit_pct > peak:
                    self.state.trailing_peak_profit_pct = current_profit_pct
                    changed = True
            result = self.state.trailing_peak_profit_pct
        if changed:
            self._save_runtime_state()
        if newly_activated:
            print(
                f"⚡ [{source}] 移动止盈已激活（本持仓周期）: "
                f"当前收益 {current_profit_pct*100:.2f}% >= {activate_pct*100:.2f}%；"
                "追踪峰值从本次激活开始"
            )
        return result

    def _set_runtime_flag(self, field_name: str, value: Any) -> bool:
        changed = False
        with self.state_lock:
            if getattr(self.state, field_name) != value:
                setattr(self.state, field_name, value)
                changed = True
        if changed:
            self._save_runtime_state()
        return changed

    def _position_side(self, position: Optional[Dict[str, Any]] = None) -> str:
        info = (position or {}).get('info') or {}
        side = str(
            (position or {}).get('side')
            or info.get('holdSide')
            or self.state.position_side
            or 'long'
        ).lower()
        return 'short' if side in {'short', 'sell'} else 'long'

    def _position_hold_side_for_plan(self, position: Optional[Dict[str, Any]] = None) -> str:
        info = (position or {}).get('info') or {}
        raw_side = str(
            (position or {}).get('side')
            or info.get('holdSide')
            or self.state.position_side
            or 'long'
        ).lower()
        pos_mode = str(info.get('posMode') or '').lower()
        if pos_mode == 'one_way_mode':
            return 'sell' if raw_side in {'short', 'sell'} else 'buy'
        if raw_side in {'buy', 'sell', 'long', 'short'}:
            return raw_side
        return 'short' if raw_side in {'short', 'sell'} else 'long'

    def _position_entry_price(self, position: Optional[Dict[str, Any]] = None) -> float:
        info = (position or {}).get('info') or {}
        return self._safe_float(
            (position or {}).get('entryPrice'),
            self._safe_float(info.get('openPriceAvg', 0), self._safe_float(self.state.entry_price, 0)),
        )

    def _protective_stop_target(
        self,
        position: Dict[str, Any],
        current_profit_pct: Optional[float] = None,
        best_profit_pct: Optional[float] = None,
        trail_ratio: Optional[float] = None,
        override_lock_profit_pct: Optional[float] = None,
        atr_buffer_pct: Optional[float] = None,
    ) -> Optional[Dict[str, float]]:
        entry_price = self._position_entry_price(position)
        if entry_price <= 0:
            return None

        side = self._position_side(position)
        leverage = self._safe_float(
            position.get('leverage', ((position.get('info') or {}).get('leverage', self.leverage))),
            self.leverage,
        )
        if leverage <= 0:
            leverage = max(self.leverage, 1)

        best_profit = max(
            self._safe_float(best_profit_pct, self.state.best_profit_pct),
            0.0,
        )
        if best_profit <= 0:
            return None

        resolved_trail_ratio = self._safe_float(trail_ratio, 0.0)
        if resolved_trail_ratio <= 0:
            resolved_trail_ratio = self._safe_float(
                self.state.active_trailing_drawdown_ratio,
                0.0,
            )
        if resolved_trail_ratio <= 0:
            _, resolved_trail_ratio = self._fallback_trailing_values_for_layer(self.state.layer)
        # 软件回撤线与交易所服务端保护单必须使用同一套收紧逻辑。
        # 例如允许回撤 25%，保护单至少锁住最高浮盈的 75%。
        lock_ratio = min(
            max(self.protective_stop_profit_lock_ratio, 1.0 - resolved_trail_ratio, 0.0),
            1.0,
        )
        min_abs_dd = self._safe_float(
            getattr(self, 'trailing_min_abs_drawdown_pct', 0.0), 0.0
        )
        if override_lock_profit_pct is not None and self._safe_float(override_lock_profit_pct, 0.0) > 0:
            locked_profit_pct = self._safe_float(override_lock_profit_pct, 0.0)
        else:
            locked_profit_pct = max(
                self.protective_stop_min_profit_pct,
                best_profit * max(lock_ratio, 0.0),
            )
            if min_abs_dd > 0 and best_profit > 0.0032:
                locked_profit_pct = min(
                    locked_profit_pct,
                    max(best_profit - min_abs_dd, 0.0032),
                )
            # 顺势首仓 ATR 呼吸空间：服务端保护单与软件回撤线同步放宽，但不低于保底净利
            atr_buf = self._safe_float(atr_buffer_pct, 0.0) if atr_buffer_pct is not None else 0.0
            if atr_buf > 0:
                atr_floor = self._trend_layer1_atr_profit_floor()
                if best_profit > atr_floor:
                    locked_profit_pct = min(
                        locked_profit_pct,
                        max(best_profit - atr_buf, atr_floor),
                    )
        if current_profit_pct is not None:
            current_profit = self._safe_float(current_profit_pct, 0.0)
            if not math.isfinite(current_profit) or current_profit <= 0:
                return None
            # A configured target floor must not prevent protection at the
            # activation boundary. Shrink the cushion for small profits instead
            # of demanding another +0.1% before submitting any protection.
            base_cushion = max(0.001, min_abs_dd)
            cushion = min(
                base_cushion,
                current_profit * (0.35 if min_abs_dd > 0 else 0.20),
            )
            lockable_profit_pct = current_profit - cushion
            locked_profit_pct = min(locked_profit_pct, lockable_profit_pct)

        raw_move_ratio = locked_profit_pct / max(leverage, 1.0)
        if side == 'short':
            trigger_price = entry_price * (1 - raw_move_ratio)
        else:
            trigger_price = entry_price * (1 + raw_move_ratio)

        return {
            'entry_price': entry_price,
            'locked_profit_pct': locked_profit_pct,
            'trigger_price': trigger_price,
            'side': side,
            'hold_side': self._position_hold_side_for_plan(position),
            'leverage': leverage,
            'trail_ratio': resolved_trail_ratio,
            'lock_ratio': lock_ratio,
        }

    def _should_update_protective_stop(self, side: str, trigger_price: float) -> bool:
        current_price = self._safe_float(self.state.protective_stop_price, 0.0)
        if not self.state.protective_stop_active or current_price <= 0:
            return True

        min_step = max(self.protective_stop_update_step_pct, 0.0)
        if side == 'short':
            return trigger_price <= current_price * (1 - min_step)
        return trigger_price >= current_price * (1 + min_step)

    def _clear_protective_stop(self, remote: bool = True, force_all: bool = False) -> bool:
        with self.action_lock:
            remote_changed = False
            order_id = self.state.protective_stop_order_id
            client_oid = self.state.protective_stop_client_oid
            has_local_stop = bool(
                order_id or client_oid or self.state.protective_stop_active
            )
            stale_ids = list(getattr(self, '_stale_protective_stop_ids', []) or [])
            if remote and stale_ids:
                remaining_stale: List[str] = []
                for sid in stale_ids:
                    try:
                        self.exchange.cancel_position_stop_loss(self.symbol, order_id=sid)
                    except Exception:
                        remaining_stale.append(sid)
                self._stale_protective_stop_ids = remaining_stale

            if remote and (force_all or has_local_stop):
                try:
                    cancel_result = self.exchange.cancel_position_stop_loss(
                        self.symbol,
                        order_id=order_id or None,
                        client_oid=client_oid or None,
                    )
                    if isinstance(cancel_result, dict) and cancel_result.get('alreadyAbsent'):
                        print(
                            f"ℹ️ 远端保护止损已不存在，同步清理本地身份: "
                            f"orderId={order_id or '--'}"
                        )
                    remote_changed = True
                except Exception as exc:
                    # 远端取消没有得到成功确认时必须保留本地身份，供下一轮重试。
                    print(f"⚠️ 取消保护止损失败，保留远端订单身份: {exc}")
                    return False

            self._protective_stop_retry_after = 0.0
            self._protective_stop_fail_streak = 0

            changed = False
            with self.state_lock:
                if self.state.protective_stop_active:
                    self.state.protective_stop_active = False
                    changed = True
                if self.state.protective_stop_order_id:
                    self.state.protective_stop_order_id = ""
                    changed = True
                if self.state.protective_stop_client_oid:
                    self.state.protective_stop_client_oid = ""
                    changed = True
                if abs(self.state.protective_stop_price) > 1e-9:
                    self.state.protective_stop_price = 0.0
                    changed = True
            if changed:
                self._save_runtime_state()
            return changed or remote_changed

    def _clear_wick_prearm(self, remote: bool = True, force_all: bool = False, quiet: bool = False) -> bool:
        """撤销插针预挂单（激活/平仓/关闭功能时调用）。"""
        with self.action_lock:
            remote_changed = False
            order_id = self.state.wick_prearm_order_id
            client_oid = self.state.wick_prearm_client_oid
            has_local = bool(order_id or client_oid or self.state.wick_prearm_active)
            if not has_local:
                return True
            if remote:
                try:
                    cancel_result = self.exchange.cancel_position_stop_loss(
                        self.symbol,
                        order_id=order_id or None,
                        client_oid=client_oid or None,
                    )
                    if isinstance(cancel_result, dict) and cancel_result.get('alreadyAbsent') and not quiet:
                        print(
                            f"ℹ️ 远端插针预挂单已不存在（可能已成交），同步清理本地身份: "
                            f"orderId={order_id or '--'}"
                        )
                    remote_changed = True
                except Exception as exc:
                    if not quiet:
                        print(f"⚠️ 取消插针预挂单失败，保留远端订单身份: {exc}")
                    return False
            changed = False
            with self.state_lock:
                if self.state.wick_prearm_active:
                    self.state.wick_prearm_active = False
                    changed = True
                if self.state.wick_prearm_order_id:
                    self.state.wick_prearm_order_id = ""
                    changed = True
                if self.state.wick_prearm_client_oid:
                    self.state.wick_prearm_client_oid = ""
                    changed = True
                if abs(self.state.wick_prearm_price) > 1e-9:
                    self.state.wick_prearm_price = 0.0
                    changed = True
                if abs(self.state.wick_prearm_contracts) > 1e-9:
                    self.state.wick_prearm_contracts = 0.0
                    changed = True
            if changed:
                self._save_runtime_state()
            return True

    def _wick_prearm_target_price(self, position: Dict[str, Any], activate_pct: float) -> float:
        """激活阈值对应的目标价（保证金口径收益率 → 价格偏移）。"""
        info = position.get('info') or {}
        entry_price = self._safe_float(position.get('entryPrice', info.get('openPriceAvg', 0)))
        if entry_price <= 0 or activate_pct <= 0 or activate_pct > 0.10:
            return 0.0
        leverage = self._safe_float(position.get('leverage', info.get('leverage', self.leverage)), self.leverage)
        if leverage <= 0:
            leverage = max(self.leverage, 1)
        side = str(position.get('side') or info.get('holdSide') or '').lower()
        price_move = activate_pct / leverage
        if side == 'short':
            return entry_price * (1.0 - price_move)
        if side == 'long':
            return entry_price * (1.0 + price_move)
        return 0.0

    def _ensure_wick_prearm(self, position: Dict[str, Any], activate_pct: float) -> None:
        """维持交易所侧插针预挂单（仅在未激活时）。

        20s 轮询只能采样持续性行情，秒级插针会漏（2026-10-26 09:46 案例：
        +0.59% 插针 3 秒即回，轮询完美错过）。预挂 reduce-only 止盈方向条件单，
        交易所 tick 级监听：
        - 未激活期间持续挂在"当前激活阈值价"（含结构收紧压缩后的阈值）；
        - 阈值变化超步长 / 持仓数量变化 → 撤旧挂新；
        - 激活（轮询路径）→ 撤预挂，让移动止盈+保护单接管；
        - 预挂先成交 → 持仓归零，主循环既有空仓检测走全平收尾。
        全程 try/except fail-open，失败不影响风控主流程。
        """
        try:
            if not self.wick_prearm_enabled:
                self._clear_wick_prearm(remote=True, quiet=True)
                return
            if (
                self._exit_in_progress.is_set()
                or self.state.bot_state != 'IN_STRATEGY'
                or self.state.activated
            ):
                return
            if self.wick_prearm_phase2_only and str(
                getattr(self.state, 'phase', 'PHASE1') or 'PHASE1'
            ).upper() != 'PHASE2':
                # PHASE1 新趋势仓：不预挂，让移动止盈正常跟波段
                self._clear_wick_prearm(remote=True, quiet=True)
                return
            live_position = self.get_active_position()
            if live_position is self._POSITION_API_ERROR or not live_position:
                return
            live_contracts = self._safe_float(live_position.get('contracts', 0.0), 0.0)
            live_side = str(live_position.get('side') or '').lower()
            if live_contracts <= 0 or live_side not in ('long', 'short'):
                return
            target_price = self._wick_prearm_target_price(live_position, activate_pct)
            if target_price <= 0:
                return
            target_price = self._price_to_precision(target_price)

            existing_price = self._safe_float(self.state.wick_prearm_price, 0.0)
            existing_contracts = self._safe_float(self.state.wick_prearm_contracts, 0.0)
            has_order = bool(
                self.state.wick_prearm_active
                and (self.state.wick_prearm_order_id or self.state.wick_prearm_client_oid)
            )
            price_step = self._safe_float(getattr(self, 'wick_prearm_update_step_pct', 0.001), 0.001)
            price_ok = (
                existing_price > 0
                and abs(target_price - existing_price) / existing_price <= price_step
            )
            size_ok = (
                existing_contracts > 0
                and abs(live_contracts - existing_contracts) / existing_contracts <= 0.01
            )
            if has_order and price_ok and size_ok:
                return

            reason = (
                f"仓位变化 {existing_contracts} → {live_contracts}"
                if has_order and not size_ok
                else (f"阈值价变化 {existing_price:.2f} → {target_price:.2f}" if has_order else "首次部署")
            )
            if has_order:
                if not self._clear_wick_prearm(remote=True, quiet=True):
                    return

            client_oid = self._new_client_order_id()
            response = self.exchange.place_position_take_profit(
                self.symbol,
                hold_side=live_side,
                trigger_price=target_price,
                trigger_type=self.wick_prearm_trigger_type,
                execute_price=0.0,
                client_oid=client_oid,
            )
            new_order_id = str(response.get('id', '') or '')
            self._journal_update('order', response, 'protective_exit', '插针预挂止盈',
                                 client_oid, target_price, conditional=True)
            with self.state_lock:
                self.state.wick_prearm_active = True
                self.state.wick_prearm_order_id = new_order_id
                self.state.wick_prearm_client_oid = client_oid
                self.state.wick_prearm_price = target_price
                self.state.wick_prearm_contracts = live_contracts
            self._save_runtime_state()
            side_label = '空' if live_side == 'short' else '多'
            trigger_cmp = '≤' if live_side == 'short' else '≥'
            print(
                f"🎯 插针预挂[{reason}]: {side_label}仓止盈触发 @ {target_price:.2f} "
                f"(last价 {trigger_cmp} 触发，市价全平 {live_contracts})"
            )
        except Exception as exc:
            print(f"⚠️ 插针预挂维护失败（下轮重试，不影响风控）: {exc}")

    def _maybe_arm_pre_tp_breakeven(
        self,
        position: Dict[str, Any],
        current_profit_pct: float,
        source: str = "WS",
    ) -> bool:
        """提前保本护城河：未激活移动止盈前，第1层浮盈摸过触发线即在交易所挂出微利保本保护单。"""
        if not bool(getattr(self, 'pre_tp_breakeven_enabled', False)):
            return False
        if self.state.activated or int(getattr(self.state, 'layer', 1) or 1) != 1:
            return False
        trigger_pct = self._safe_float(getattr(self, 'pre_tp_breakeven_trigger_pct', 0.0072), 0.0072)
        lock_pct = self._safe_float(getattr(self, 'pre_tp_breakeven_lock_pct', 0.0042), 0.0042)
        if trigger_pct <= 0 or lock_pct <= 0 or lock_pct >= trigger_pct:
            return False
        peak_pct = max(
            self._safe_float(getattr(self.state, 'best_profit_pct', 0.0), 0.0),
            self._safe_float(current_profit_pct, 0.0),
        )
        if peak_pct < trigger_pct:
            return False
        effective_now = self._safe_float(current_profit_pct, 0.0)
        conservative_fn = getattr(self, '_gate_conservative_profit_pct', None)
        if callable(conservative_fn):
            effective_now = self._safe_float(conservative_fn(position, effective_now), effective_now)
        if effective_now <= lock_pct + 0.0005:
            return False
        if getattr(self.state, 'protective_stop_active', False) and self._safe_float(
            getattr(self.state, 'protective_stop_price', 0.0), 0.0
        ) > 0:
            return False
        return self._arm_protective_stop(
            position,
            current_profit_pct=current_profit_pct,
            best_profit_pct=peak_pct,
            reason=f"{source}提前保本护城河(浮盈≥{trigger_pct*100:.2f}%锁+{lock_pct*100:.2f}%)",
            override_lock_profit_pct=lock_pct,
        )

    def _arm_protective_stop(
        self,
        position: Dict[str, Any],
        current_profit_pct: Optional[float],
        reason: str,
        best_profit_pct: Optional[float] = None,
        trail_ratio: Optional[float] = None,
        force: bool = False,
        override_lock_profit_pct: Optional[float] = None,
        atr_buffer_pct: Optional[float] = None,
    ) -> bool:
        if not self.protective_stop_enabled or self._exit_in_progress.is_set():
            return False
        if not force and time.time() < self._safe_float(getattr(self, '_protective_stop_retry_after', 0.0), 0.0):
            return False

        try:
            with self.action_lock:
                if (
                    self._exit_in_progress.is_set()
                    or self.state.bot_state != 'IN_STRATEGY'
                ):
                    return False
                stale_ids = list(getattr(self, '_stale_protective_stop_ids', []) or [])
                if stale_ids:
                    left_stale: List[str] = []
                    for sid in stale_ids:
                        try:
                            self.exchange.cancel_position_stop_loss(self.symbol, order_id=sid)
                        except Exception:
                            left_stale.append(sid)
                    self._stale_protective_stop_ids = left_stale
                live_position = self.get_active_position()
                if live_position is self._POSITION_API_ERROR or not live_position:
                    return False
                live_contracts = self._safe_float(live_position.get('contracts', 0.0), 0.0)
                live_side = str(live_position.get('side') or '').lower()
                state_side = str(self.state.position_side or '').lower()
                if (
                    live_contracts <= 0
                    or live_side not in {'long', 'short'}
                    or (state_side in {'long', 'short'} and state_side != live_side)
                ):
                    return False

                target = self._protective_stop_target(
                    live_position,
                    current_profit_pct=current_profit_pct,
                    best_profit_pct=best_profit_pct,
                    trail_ratio=trail_ratio,
                    override_lock_profit_pct=override_lock_profit_pct,
                    **({'atr_buffer_pct': atr_buffer_pct} if atr_buffer_pct else {}),
                )
                if not target:
                    return False
                if not force and not self._should_update_protective_stop(
                    str(target['side']),
                    target['trigger_price'],
                ):
                    return False

                order_id = self.state.protective_stop_order_id or None
                current_client_oid = self.state.protective_stop_client_oid or None
                response_client_oid = current_client_oid
                pos_hint_kw = (
                    {'position': live_position}
                    if bool(getattr(self.exchange, '_supports_position_hint', False))
                    else {}
                )
                is_gate = bool(
                    callable(getattr(self, '_is_gate_exchange', None))
                    and self._is_gate_exchange()
                )
                if disaster_stop.supported(self):
                    response = disaster_stop.place_profit(self, live_position, {
                        'hold_side': target['hold_side'],
                        'trigger_type': self.protective_stop_trigger_type,
                        'trigger_price': target['trigger_price'],
                        'execute_price': self.protective_stop_execute_price,
                    })
                    target['trigger_price'] = response['confirmedPrice']
                    with self.state_lock:
                        self.state.protective_stop_active = True
                        self.state.protective_stop_order_id = str(response['id'])
                        self.state.protective_stop_client_oid = response['confirmedClientId']
                        self.state.protective_stop_price = target['trigger_price']
                        self.state.server_stop_intents.pop('profit', None)
                    self._save_runtime_state()
                    if order_id and order_id != str(response['id']):
                        try:
                            self.exchange.cancel_position_stop_loss(self.symbol, order_id=order_id)
                            disaster_stop.forget_receipt(self, order_id)
                        except Exception:
                            self._stale_protective_stop_ids.append(order_id)
                    self._protective_stop_retry_after = 0.0
                    self._protective_stop_fail_streak = 0
                    print(f"🛡️ {reason}: Gate 已确认保护止损 @ {target['trigger_price']:.2f}")
                    return True
                if order_id or current_client_oid:
                    try:
                        response = self.exchange.modify_tpsl_order(
                            self.symbol,
                            trigger_price=target['trigger_price'],
                            trigger_type=self.protective_stop_trigger_type,
                            execute_price=self.protective_stop_execute_price,
                            order_id=order_id,
                            client_oid=current_client_oid,
                            size="",
                        )
                    except Exception:
                        if is_gate:
                            # Gate 价格条件单支持并存：先挂更紧的新 reduce-only 保护单，成功后再撤旧单，彻底消除裸奔窗口
                            response_client_oid = self._new_client_order_id()
                            response = self.exchange.place_position_stop_loss(
                                self.symbol,
                                hold_side=str(target['hold_side']),
                                trigger_price=target['trigger_price'],
                                trigger_type=self.protective_stop_trigger_type,
                                execute_price=self.protective_stop_execute_price,
                                client_oid=response_client_oid,
                                **pos_hint_kw,
                            )
                            response = response or {}
                            new_order_id = str(response.get('id') or "")
                            new_client_oid = str(
                                response.get('clientOrderId') or response_client_oid or ""
                            )
                            with self.state_lock:
                                self.state.protective_stop_active = True
                                self.state.protective_stop_order_id = new_order_id
                                self.state.protective_stop_client_oid = new_client_oid
                                self.state.protective_stop_price = self._safe_float(target['trigger_price'], 0.0)
                            self._journal_update('order', response, 'protective_exit', reason,
                                                 new_client_oid, target['trigger_price'], conditional=True)
                            self._save_runtime_state()
                            try:
                                cancel_result = self.exchange.cancel_position_stop_loss(
                                    self.symbol,
                                    order_id=order_id,
                                    client_oid=current_client_oid,
                                )
                                if isinstance(cancel_result, dict) and cancel_result.get('alreadyAbsent'):
                                    print(
                                        f"ℹ️ 旧保护止损已不存在，新保护单已接管: "
                                        f"oldOrderId={order_id or '--'} -> newOrderId={new_order_id or '--'}"
                                    )
                            except Exception as cancel_exc:
                                if order_id and order_id != new_order_id:
                                    stale_list = list(getattr(self, '_stale_protective_stop_ids', []) or [])
                                    if order_id not in stale_list:
                                        stale_list.append(order_id)
                                    self._stale_protective_stop_ids = stale_list
                                print(f"⚠️ 新保护单已生效，撤旧保护单延迟至下轮清理: {cancel_exc}")
                            self._protective_stop_retry_after = 0.0
                            self._protective_stop_fail_streak = 0
                            self._write_live_snapshot(force=True, include_market=False)
                            print(
                                f"🛡️ {reason}: 已挂保护止损 {target['side']} "
                                f"@ {target['trigger_price']:.2f}，锁定收益下限 {target['locked_profit_pct']*100:.2f}%"
                            )
                            return True
                        # 非 Gate 仓位止损接口保持先撤后挂幂等契约
                        cancel_result = self.exchange.cancel_position_stop_loss(
                            self.symbol,
                            order_id=order_id,
                            client_oid=current_client_oid,
                        )
                        if isinstance(cancel_result, dict) and cancel_result.get('alreadyAbsent'):
                            print(
                                f"ℹ️ 旧保护止损已不存在，继续部署替代保护单: "
                                f"orderId={order_id or '--'}"
                            )
                        with self.state_lock:
                            self.state.protective_stop_active = False
                            self.state.protective_stop_order_id = ""
                            self.state.protective_stop_client_oid = ""
                            self.state.protective_stop_price = 0.0
                        self._save_runtime_state()
                        response_client_oid = self._new_client_order_id()
                        response = self.exchange.place_position_stop_loss(
                            self.symbol,
                            hold_side=str(target['hold_side']),
                            trigger_price=target['trigger_price'],
                            trigger_type=self.protective_stop_trigger_type,
                            execute_price=self.protective_stop_execute_price,
                            client_oid=response_client_oid,
                            **pos_hint_kw,
                        )
                else:
                    response_client_oid = self._new_client_order_id()
                    response = self.exchange.place_position_stop_loss(
                        self.symbol,
                        hold_side=str(target['hold_side']),
                        trigger_price=target['trigger_price'],
                        trigger_type=self.protective_stop_trigger_type,
                        execute_price=self.protective_stop_execute_price,
                        client_oid=response_client_oid,
                        **pos_hint_kw,
                    )

                response = response or {}
                new_order_id = str(response.get('id') or order_id or "")
                new_client_oid = str(
                    response.get('clientOrderId') or response_client_oid or ""
                )
                with self.state_lock:
                    self.state.protective_stop_active = True
                    self.state.protective_stop_order_id = new_order_id
                    self.state.protective_stop_client_oid = new_client_oid
                    self.state.protective_stop_price = self._safe_float(target['trigger_price'], 0.0)
                self._journal_update('order', response, 'protective_exit', reason,
                                     new_client_oid, target['trigger_price'], conditional=True)
                self._save_runtime_state()
                self._protective_stop_retry_after = 0.0
                self._protective_stop_fail_streak = 0
        except Exception as exc:
            streak = int(getattr(self, '_protective_stop_fail_streak', 0) or 0) + 1
            self._protective_stop_fail_streak = streak
            backoff_sec = min(2.0 * (2 ** min(max(streak - 1, 0), 3)), 16.0)
            self._protective_stop_retry_after = time.time() + backoff_sec
            print(f"⚠️ 挂保护止损失败(冷却{backoff_sec:.0f}s后重试): {exc}")
            return False
        self._write_live_snapshot(force=True, include_market=False)
        print(
            f"🛡️ {reason}: 已挂保护止损 {target['side']} "
            f"@ {target['trigger_price']:.2f}，锁定收益下限 {target['locked_profit_pct']*100:.2f}%"
        )
        return True

    def _phase_config(self, phase: Optional[str] = None) -> Dict[str, Any]:
        normalized = str(phase or self.state.phase or 'PHASE1').upper()
        if normalized == 'PHASE2':
            return {
                'phase': 'PHASE2',
                'max_layers': self.max_layers,
                'first_order_ratio': self.phase1_first_order_ratio,
                # 提前切到 PHASE2 只改变风控/间距参数，倍率仍按全局层号映射：
                # layer 4 固定对应 phase2_layer_multipliers[0]，不能从提前切换层重新计数。
                'layer_multipliers': self.layer_multipliers,
                'layer_index_offset': 0,
                'layer_min_gap_pct': self.phase2_layer_min_gap_pct,
                'layer_min_gap_atr_multiplier': self.phase2_layer_min_gap_atr_multiplier,
                'layer_trigger_base_pct': self.phase2_layer_trigger_base_pct,
                'layer_trigger_atr_multiplier': self.phase2_layer_trigger_atr_multiplier,
            }
        return {
            'phase': 'PHASE1',
            'max_layers': self.phase1_max_layers,
            'first_order_ratio': self.phase1_first_order_ratio,
            'layer_multipliers': self.phase1_layer_multipliers,
            'layer_index_offset': 0,
            'layer_min_gap_pct': self.phase1_layer_min_gap_pct,
            'layer_min_gap_atr_multiplier': self.phase1_layer_min_gap_atr_multiplier,
            'layer_trigger_base_pct': self.phase1_layer_trigger_base_pct,
            'layer_trigger_atr_multiplier': self.phase1_layer_trigger_atr_multiplier,
        }

    def _infer_phase2_start_layer(self, layer: Optional[int] = None) -> int:
        layer_num = int(self.state.layer if layer is None else layer)
        if layer_num < self.phase_switch_layer:
            return max(layer_num, 1)
        return self.phase1_max_layers + 1

    def _repair_phase2_start_layer(self) -> bool:
        if str(self.state.phase or 'PHASE1').upper() != 'PHASE2':
            return False
        current = int(getattr(self.state, 'phase2_start_layer', 0) or 0)
        if current > 0:
            return False

        inferred = self._infer_phase2_start_layer()
        if inferred <= 0:
            return False

        self.state.phase2_start_layer = inferred
        print(
            f"🔧 修复历史 PHASE2 状态: layer={self.state.layer}, "
            f"推断 phase2_start_layer={inferred}"
        )
        return True

    def _resolve_phase_layer_index(self, phase_cfg: Dict[str, Any], layer_num: int) -> int:
        layer_multipliers = list(phase_cfg.get('layer_multipliers') or [])
        offset = int(phase_cfg.get('layer_index_offset', 0))

        primary_index = layer_num - offset - 1
        if 0 <= primary_index < len(layer_multipliers):
            return primary_index

        return -1

    def _should_switch_to_phase2(
        self,
        position: Optional[Dict[str, Any]] = None,
        current_price: Optional[float] = None,
        current_profit_pct: Optional[float] = None,
    ) -> bool:
        if self.state.layer >= self.phase_switch_layer:
            return True
        # 至少已完成第3层加仓（layer >= phase_switch_min_layer，默认 3）才允许进入或维持 PHASE2，
        # 防止 PHASE1 前3层尚未接完就把第2/3层挂单提前撤单推远导致错失拉均价解套机会
        min_layer_for_loss_switch = max(int(getattr(self, 'phase_switch_min_layer', 3)), 1)
        if int(getattr(self.state, 'layer', 0) or 0) < min_layer_for_loss_switch:
            return False
        if str(self.state.phase or 'PHASE1').upper() == 'PHASE2':
            return True
        if position is None:
            return False
        profit_pct = current_profit_pct
        if profit_pct is None:
            profit_pct = self._position_profit_pct(position, current_price)
        return profit_pct <= -abs(self.phase_switch_loss_pct)

    def _current_phase(
        self,
        position: Optional[Dict[str, Any]] = None,
        current_price: Optional[float] = None,
        current_profit_pct: Optional[float] = None,
    ) -> str:
        if self._should_switch_to_phase2(position, current_price=current_price, current_profit_pct=current_profit_pct):
            if str(self.state.phase or 'PHASE1').upper() != 'PHASE2':
                with self.state_lock:
                    self.state.phase = 'PHASE2'
                    self.state.phase2_start_layer = max(self.state.layer + 1, 1)
                self._save_runtime_state()
                print(
                    f"🧭 阶段切换: PHASE1 -> PHASE2 "
                    f"(layer={self.state.layer}, 阈值={self.phase_switch_layer}, "
                    f"亏损线={self.phase_switch_loss_pct*100:.2f}%)"
                )
            return 'PHASE2'
        if str(self.state.phase or 'PHASE1').upper() != 'PHASE1':
            with self.state_lock:
                self.state.phase = 'PHASE1'
                self.state.phase2_start_layer = 0
            self._save_runtime_state()
        return 'PHASE1'

    def _gap_ratio(
        self,
        current_price: float,
        atr_value: float,
        base_pct: Optional[float] = None,
        atr_multiplier: Optional[float] = None,
        depth_scale: float = 0.0,
        layer_num: int = 1,
        phase: Optional[str] = None,
        kind: str = 'spacing',
    ) -> float:
        if base_pct is None or atr_multiplier is None:
            phase_cfg = self._phase_config(phase)
            if kind == 'trigger':
                base_pct = phase_cfg['layer_trigger_base_pct']
                atr_multiplier = phase_cfg['layer_trigger_atr_multiplier']
            else:
                base_pct = phase_cfg['layer_min_gap_pct']
                atr_multiplier = phase_cfg['layer_min_gap_atr_multiplier']
        is_phase2 = str(phase or '').upper() == 'PHASE2'
        base_depth_layer = (
            max(int(getattr(self, 'phase_switch_layer', 4) or 4), 2)
            if is_phase2
            else 2
        )
        scale = 1.0 + max(layer_num - base_depth_layer, 0) * depth_scale
        if is_phase2 and kind == 'spacing':
            max_phase2_scale = self._safe_float(
                getattr(self, 'phase2_spacing_depth_scale_cap', 1.25), 1.25
            )
            if max_phase2_scale >= 1.0:
                scale = min(scale, max_phase2_scale)
        ratios = [max(base_pct, 0.0) * scale]
        if current_price > 0 and atr_value > 0 and atr_multiplier > 0:
            ratios.append((atr_value * atr_multiplier * scale) / current_price)
        return max(ratios)

    def _extract_latest_atr(self, timeframe: Optional[str] = None, limit: int = 80) -> Tuple[float, float]:
        df = self.fetch_ohlcv_df(timeframe=timeframe or self.timeframe, limit=max(limit, self.atr_period + 20))
        if df is None:
            return 0.0, 0.0
        df = self.add_indicators(df)
        row = df.iloc[-1]
        return self._safe_float(row.get('atr'), 0.0), self._safe_float(row.get('close'), 0.0)

    def _entry_bias_from_row(self, row) -> Tuple[str, str]:
        current_price = self._safe_float(row['close'])
        ema_fast = self._safe_float(row['ema_fast'])
        ema_slow = self._safe_float(row['ema_slow'])
        rsi = self._safe_float(row['rsi'])
        adx = self._safe_float(row['adx'])
        atr = self._safe_float(row['atr'], current_price * 0.01)
        atr_band = atr * self.mean_reversion_entry_atr_ratio

        is_bullish = ema_fast > ema_slow and rsi > self.rsi_threshold
        is_bearish = ema_fast < ema_slow and rsi < self.rsi_threshold
        min_spread_ratio = self._safe_float(
            getattr(self, 'trend_ema_min_spread_atr_ratio', 0.0), 0.0
        )
        ema_spread_ok = (
            min_spread_ratio <= 0
            or atr <= 0
            or abs(ema_fast - ema_slow) >= atr * min_spread_ratio
        )

        if self.trend_follow_enabled and adx >= self.trend_follow_adx_threshold and ema_spread_ok:
            if is_bullish:
                return "TREND_UP", "LONG"
            if is_bearish:
                return "TREND_DOWN", "SHORT"

        if getattr(self, 'mean_reversion_enabled', False) and adx <= self.mean_reversion_adx_max:
            if (
                rsi <= self.mean_reversion_long_rsi
                and current_price <= (ema_fast - atr_band)
                and current_price >= ema_slow
            ):
                return "RANGE_MEAN_REVERSION", "LONG"
            if (
                rsi >= self.mean_reversion_short_rsi
                and current_price >= (ema_fast + atr_band)
                and current_price <= ema_slow
            ):
                return "RANGE_MEAN_REVERSION", "SHORT"

        if is_bullish:
            return "BULLISH_BUT_STRETCHED", "WAIT"
        if is_bearish:
            return "BEARISH_BUT_STRETCHED", "WAIT"
        return "NEUTRAL", "WAIT"

    def _pending_entry_price_from_orders(self, orders: Optional[List[Dict[str, Any]]]) -> float:
        if not orders:
            return 0.0
        non_reduce_orders = [order for order in orders if not order.get('reduceOnly', False)]
        if not non_reduce_orders:
            return 0.0
        order = non_reduce_orders[0]
        price = self._safe_float(order.get('price', 0))
        return price if self._is_sane_pending_entry_price(price) else 0.0

    def _entry_order_identity(self, order: Optional[Dict[str, Any]]) -> Tuple[str, str]:
        row = order or {}
        info = row.get('info') or {}
        initial = info.get('initial') if isinstance(info.get('initial'), dict) else {}
        order_id = str(row.get('id') or row.get('orderId') or info.get('orderId') or '').strip()
        client_oid = str(
            row.get('clientOrderId')
            or row.get('clientOid')
            or info.get('clientOid')
            or info.get('clientOrderId')
            or info.get('text')
            or initial.get('text')
            or ''
        ).strip()
        # Gate price orders sometimes echo the origin "api". Only restore a local
        # client ID for the exact acknowledged pending entry in this contract.
        state = getattr(self, 'state', None)
        if (client_oid == 'api' and state is not None and order_id
                and row.get('type') == 'trigger' and row.get('reduceOnly') is False
                and row.get('symbol') == self.symbol
                and str(getattr(state, 'pending_entry_order_id', '') or '') == order_id
                and self._is_bot_entry_client_oid(getattr(state, 'pending_entry_client_oid', ''))
                and row.get('side') == {'long': 'buy', 'short': 'sell'}.get(state.position_side)
                and self._safe_float(row.get('amount')) > 0
                and math.isclose(self._safe_float(row['amount']), self._safe_float(state.pending_entry_amount),
                                 rel_tol=1e-9)):
            client_oid = state.pending_entry_client_oid
        return order_id, client_oid

    @staticmethod
    def _is_bot_entry_client_oid(client_oid: Optional[str]) -> bool:
        """Return whether a client identity belongs to this bot's entry flow."""
        value = str(client_oid or '').strip().lower()
        return bool(value) and value.startswith(('t-martin-', 'martin-'))

    def _is_owned_entry_order(
        self,
        order: Optional[Dict[str, Any]],
        *,
        allow_tracked_identity: bool = True,
    ) -> bool:
        """Identify bot entry orders before any adoption, cancellation, or rebuild."""
        order_id, client_oid = self._entry_order_identity(order)
        if self._is_bot_entry_client_oid(client_oid):
            return True
        if client_oid:
            # An explicit non-bot client identity is authoritative evidence of
            # foreign ownership; a matching server order ID cannot override it.
            return False

        # A persisted identity is useful for an order whose exchange response
        # omitted clientOrderId.  It is only a continuation of an already-owned
        # order; a new unlabelled/manual order is never adopted by side alone.
        if allow_tracked_identity and order_id:
            tracked_ids = {
                str(self.state.pending_entry_order_id or '').strip(),
                str(self.state.unresolved_fill_order_id or '').strip(),
                str(self.state.last_fill_order_id or '').strip(),
            }
            if order_id in tracked_ids - {''}:
                return True
        return False

    def _split_owned_entry_orders(
        self,
        orders: Optional[List[Dict[str, Any]]],
        position_side: Optional[str],
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        side = str(position_side or '').lower()
        expected_side = 'buy' if side == 'long' else 'sell' if side == 'short' else ''
        relevant = [
            order for order in (orders or [])
            if not order.get('reduceOnly', False)
        ]
        owned = [
            order for order in relevant
            if self._is_owned_entry_order(order)
            and (
                not expected_side
                or str(order.get('side', '')).lower() == expected_side
            )
        ]
        # Return every foreign entry order, including the opposite side.  A
        # no-position cleanup must never call cancel-all on an order we do not
        # own merely because its side is unexpected.
        foreign = [
            order for order in relevant
            if not self._is_owned_entry_order(order)
        ]
        return owned, foreign

    def _position_open_timestamp_ms(
        self,
        position: Optional[Dict[str, Any]],
    ) -> float:
        """Extract the exchange position's opening timestamp when available."""
        row = position or {}
        info = row.get('info') or {}
        raw = row.get('timestamp')
        if self._safe_float(raw, 0.0) <= 0:
            for key in (
                'open_time', 'openTime', 'first_open_time', 'firstOpenTime',
                'open_timestamp', 'openTimestamp', 'cTime', 'ctime',
            ):
                raw = info.get(key)
                if raw not in (None, ''):
                    break
        timestamp_ms = self._safe_float(raw, 0.0)
        if 0 < timestamp_ms < 1_000_000_000_000:
            timestamp_ms *= 1000.0
        return timestamp_ms

    def _last_fill_timestamp_ms(self) -> float:
        raw = str(self.state.last_fill_time or '').strip()
        if not raw:
            return 0.0
        try:
            return datetime.fromisoformat(raw).timestamp() * 1000.0
        except (TypeError, ValueError, OSError, OverflowError):
            return self._safe_float(raw, 0.0)

    def _guard_verified_anchor_for_position(
        self,
        position: Optional[Dict[str, Any]],
    ) -> bool:
        """Invalidate a verified anchor that predates the current position cycle."""
        if not self._has_verified_last_fill_price():
            return False
        position_open_ms = self._position_open_timestamp_ms(position)
        if position_open_ms <= 0:
            # Exchanges without an opening timestamp retain the existing strict
            # order identity and trade-history checks.
            return True
        anchor_timestamp_ms = self._last_fill_timestamp_ms()
        if anchor_timestamp_ms > 0 and anchor_timestamp_ms + 5000.0 >= position_open_ms:
            return True

        anchor_order_id = str(self.state.last_fill_order_id or '').strip()
        accounted_amount = self._safe_float(self.state.last_fill_amount, 0.0)
        with self.state_lock:
            self.state.cycle_first_order_id = ''
            self.state.cycle_first_client_oid = ''
            self.state.cycle_breakout_anchor = None
            self.state.cycle_maker_guard = None
            self.state.last_fill_price = 0.0
            self.state.last_fill_time = ''
            self.state.last_fill_order_id = ''
            self.state.last_fill_amount = 0.0
            self.state.last_fill_price_source = ''
            if anchor_order_id:
                self.state.unresolved_fill_order_id = anchor_order_id
                self.state.unresolved_fill_accounted_amount = max(accounted_amount, 0.0)
        self._mark_state_sync_required("末次成交锚点早于当前持仓周期")
        self._save_runtime_state()
        print("🛑 已隔离早于当前持仓周期的末次成交锚点，禁止生成加仓计划")
        return False

    @staticmethod
    def _entry_execution_order_id(order: Optional[Dict[str, Any]]) -> str:
        """Return Gate's triggered child order ID, never its unrelated me_order_id."""
        row = order or {}
        info = row.get('info') or {}
        execution_order_id = str(
            row.get('triggerExecutionOrderId')
            or row.get('executionOrderId')
            or info.get('trade_id_string')
            or info.get('trade_id')
            or ''
        ).strip()
        return '' if execution_order_id in {'', '0'} else execution_order_id

    def _promote_trigger_execution_order_id(
        self,
        trigger_order_id: str,
        execution_order_id: str,
    ) -> None:
        parent_id = str(trigger_order_id or '').strip()
        child_id = str(execution_order_id or '').strip()
        if not parent_id or not child_id or parent_id == child_id:
            return
        changed = False
        with self.state_lock:
            self._journal_update('link_trigger_child', parent_id, child_id)
            if str(self.state.pending_entry_order_id or '').strip() == parent_id:
                self.state.pending_entry_order_id = child_id
                changed = True
            if str(self.state.unresolved_fill_order_id or '').strip() == parent_id:
                self.state.unresolved_fill_order_id = child_id
                changed = True
            if str(self.state.last_fill_order_id or '').strip() == parent_id:
                self.state.last_fill_order_id = child_id
                changed = True
            if str(self.state.zero_fill_canceled_entry_order_id or '').strip() == parent_id:
                # A trigger-created child proves the parent was not a zero-fill cancel.
                self.state.zero_fill_canceled_entry_order_id = ''
                changed = True
        if changed:
            self._save_runtime_state()
            print(
                f"🔗 Gate 条件单已触发，成交身份切换: {parent_id} -> {child_id}"
            )

    def _has_verified_last_fill_price(self) -> bool:
        price = self._safe_float(self.state.last_fill_price, 0.0)
        source = str(self.state.last_fill_price_source or '').strip().lower()
        order_id = str(self.state.last_fill_order_id or '').strip()
        unresolved_order_id = str(self.state.unresolved_fill_order_id or '').strip()
        return (
            price > 0
            and source == 'trade_history'
            and bool(order_id)
            and not unresolved_order_id
        )

    def _fetch_authoritative_my_trades(self, limit: int) -> List[Dict[str, Any]]:
        """Fetch a complete REST-backed fill window when the adapter supports it."""
        authoritative_fetch = getattr(
            self.exchange,
            'fetch_my_trades_authoritative',
            None,
        )
        if callable(authoritative_fetch):
            return authoritative_fetch(self.symbol, limit=limit) or []
        # Gate and ordinary CCXT adapters already use their REST trade history here.
        return self.exchange.fetch_my_trades(self.symbol, limit=limit) or []

    def _fetch_authoritative_order(self, order_id: str) -> Dict[str, Any]:
        """Fetch an order including exchange-specific completed-order fallbacks."""
        fetch_order = getattr(self.exchange, 'fetch_order_authoritative', None)
        if not callable(fetch_order):
            fetch_order = getattr(self.exchange, 'fetch_order', None)
        if not callable(fetch_order):
            raise RuntimeError("exchange does not support authoritative order lookup")
        return fetch_order(order_id, self.symbol) or {}

    def _resolve_order_id_from_client_oid(self, client_oid: str) -> Optional[str]:
        resolver = getattr(
            self.exchange,
            'fetch_order_by_client_id_authoritative',
            None,
        )
        if not callable(resolver):
            return None
        expected_client_oid = str(client_oid or '').strip()
        if not expected_client_oid:
            return None
        order = resolver(expected_client_oid, self.symbol) or {}
        order_id, recovered_client_oid = self._entry_order_identity(order)
        execution_order_id = self._entry_execution_order_id(order)
        if not order_id:
            raise RuntimeError("client order lookup returned no server order id")
        if recovered_client_oid and recovered_client_oid != expected_client_oid:
            raise RuntimeError("client order lookup returned a different client id")
        intent = getattr(getattr(self, 'state', None), 'entry_submission', None) or {}
        if (intent.get('conditional') and intent.get('client_oid') == expected_client_oid
                and recovered_client_oid == expected_client_oid and order.get('triggerOrderId') == order_id):
            self._journal_update('order', order, 'add_entry', '加仓', expected_client_oid, conditional=True)
        return execution_order_id or order_id

    def _authoritative_entry_order_ownership(
        self,
        order: Optional[Dict[str, Any]],
        expected_order_id: str,
    ) -> Optional[bool]:
        """Check ownership when an authoritative order view exposes identity.

        ``None`` means the exchange omitted client identity; callers retain the
        existing strict trade/position checks for that legacy response.  An
        explicit foreign identity is never accepted.  Trigger children inherit
        ownership only through the verified parent and its ``trade_id`` link.
        """
        fetched_order_id, client_oid = self._entry_order_identity(order)
        if fetched_order_id and fetched_order_id != str(expected_order_id).strip():
            return False
        info = (order or {}).get('info') or {}
        initial = info.get('initial') if isinstance(info.get('initial'), dict) else {}
        explicit_client_oid = str(
            client_oid
            or initial.get('text')
            or info.get('text')
            or ''
        ).strip()
        if explicit_client_oid:
            return self._is_bot_entry_client_oid(explicit_client_oid)
        if str((order or {}).get('type') or '').strip().lower() == 'trigger':
            # No parent identity means there is no safe way to attribute a
            # trigger-created child, even if me_order_id is present.
            return False
        return None

    def _query_latest_entry_fill(
        self,
        position: Optional[Dict[str, Any]],
        preferred_order_id: Optional[str] = None,
        preferred_client_oid: Optional[str] = None,
    ) -> Tuple[bool, Optional[Dict[str, Any]]]:
        """Return (query_is_complete, recovered_fill)."""
        position_info = (position or {}).get('info') or {}
        raw_position_side = str(
            (position or {}).get('side') or position_info.get('holdSide') or ''
        ).lower()
        if raw_position_side not in {'long', 'short'}:
            print("⚠️ 真实持仓方向不明确，无法从成交记录恢复末次加仓价")
            return False, None
        side = raw_position_side
        expected_trade_side = 'sell' if side == 'short' else 'buy'
        position_open_ms = self._position_open_timestamp_ms(position)
        cycle_tolerance_ms = 5000.0
        preferred_id = str(preferred_order_id or '').strip()
        preferred_client_id = str(preferred_client_oid or '').strip()
        trade_limit = 60
        try:
            raw_trades = self._fetch_authoritative_my_trades(trade_limit)
        except Exception as exc:
            print(f"⚠️ 获取最近成交记录失败，无法确认末次加仓价: {exc}")
            return False, None
        raw_trades = sorted(
            raw_trades,
            key=lambda trade: self._safe_float(
                trade.get('timestamp', (trade.get('info') or {}).get('cTime', 0)),
                0.0,
            ),
        )

        candidates: List[Dict[str, Any]] = []
        seen_trade_ids = set()
        for sequence, trade in enumerate(raw_trades):
            info = trade.get('info') or {}
            trade_id = str(trade.get('id') or info.get('tradeId') or '').strip()
            if trade_id and trade_id in seen_trade_ids:
                continue
            if trade_id:
                seen_trade_ids.add(trade_id)
            trade_side = str(trade.get('side') or info.get('side') or '').lower()
            if trade_side != expected_trade_side:
                continue

            reduce_only_value = trade.get('reduceOnly', info.get('reduceOnly', False))
            if reduce_only_value is True or str(reduce_only_value).strip().lower() in {'1', 'true', 'yes'}:
                continue
            trade_side_detail = str(info.get('tradeSide') or '').lower()
            if any(token in trade_side_detail for token in ('close', 'reduce', 'burst', 'delivery', 'adl')):
                continue
            trade_position_side = str(
                trade.get('positionSide')
                or trade.get('holdSide')
                or info.get('positionSide')
                or info.get('holdSide')
                or ''
            ).lower()
            if trade_position_side in {'long', 'short'} and trade_position_side != side:
                continue

            price = self._safe_float(trade.get('price', info.get('priceAvg', info.get('price', 0))), 0.0)
            amount = self._safe_float(
                trade.get('amount', info.get('size', info.get('baseVolume', 0))),
                0.0,
            )
            if price <= 0 or amount <= 0:
                continue

            order_id = str(
                trade.get('order')
                or trade.get('orderId')
                or info.get('orderId')
                or ''
            ).strip()
            trade_client_oid = str(
                trade.get('clientOrderId')
                or trade.get('clientOid')
                or info.get('clientOid')
                or info.get('clientOrderId')
                or info.get('text')
                or ''
            ).strip()
            if (
                not order_id
                or (preferred_id and order_id != preferred_id)
                or (preferred_client_id and trade_client_oid != preferred_client_id)
            ):
                continue

            timestamp_ms = self._safe_float(
                trade.get('timestamp', info.get('cTime', info.get('uTime', 0))),
                0.0,
            )
            if timestamp_ms <= 0:
                continue
            if (
                position_open_ms > 0
                and timestamp_ms + cycle_tolerance_ms < position_open_ms
            ):
                continue
            candidates.append(
                {
                    'price': price,
                    'amount': max(amount, 0.0),
                    'order_id': order_id,
                    'timestamp_ms': timestamp_ms,
                    'sequence': sequence,
                }
            )

        if not candidates:
            if len(raw_trades) >= trade_limit:
                print("⚠️ 成交查询窗口已满，无法证明目标订单从未成交")
                return False, None
            return True, None

        latest = max(candidates, key=lambda row: (row['timestamp_ms'], row['sequence']))
        latest_timestamp = latest['timestamp_ms']
        latest_order_ids = {
            row['order_id'] for row in candidates if row['timestamp_ms'] == latest_timestamp
        }
        if not preferred_id and not preferred_client_id and len(latest_order_ids) > 1:
            print("⚠️ 最近时刻存在多个同方向开仓订单，无法唯一确定末次加仓")
            return False, None
        latest_order_id = latest['order_id']
        same_order = (
            [row for row in candidates if row['order_id'] == latest_order_id]
            if latest_order_id
            else [latest]
        )
        if len(raw_trades) >= trade_limit and min(row['sequence'] for row in same_order) == 0:
            print("⚠️ 末次成交订单超出成交查询窗口，无法完整聚合部分成交")
            return False, None
        total_amount = sum(row['amount'] for row in same_order)
        fill_price = sum(row['price'] * row['amount'] for row in same_order) / total_amount
        latest_timestamp_ms = max(row['timestamp_ms'] for row in same_order)
        return True, {
            'price': fill_price,
            'amount': total_amount,
            'order_id': latest_order_id,
            'timestamp_ms': latest_timestamp_ms,
        }

    def _fetch_latest_entry_fill(
        self,
        position: Optional[Dict[str, Any]],
        preferred_order_id: Optional[str] = None,
        preferred_client_oid: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        _, recovered = self._query_latest_entry_fill(
            position,
            preferred_order_id=preferred_order_id,
            preferred_client_oid=preferred_client_oid,
        )
        return recovered

    def _entry_order_fill_barrier(self, order_ids: List[str]) -> Optional[str]:
        """Return a filled order id, empty string for no fill, or None if unknown."""
        expected_ids = {str(order_id).strip() for order_id in order_ids if str(order_id).strip()}
        if not expected_ids:
            return None
        trade_limit = 60
        try:
            trades = self._fetch_authoritative_my_trades(trade_limit)
        except Exception as exc:
            print(f"⚠️ 撤单后无法核对成交记录，禁止立即重挂: {exc}")
            return None
        for trade in trades:
            info = trade.get('info') or {}
            order_id = str(
                trade.get('order')
                or trade.get('orderId')
                or info.get('orderId')
                or ''
            ).strip()
            if order_id in expected_ids and self._safe_float(
                trade.get('amount', info.get('size', info.get('baseVolume', 0.0))),
                0.0,
            ) > 0:
                return order_id
        if len(trades) >= trade_limit:
            print("⚠️ 成交查询窗口已满，无法证明被撤订单没有边界成交，禁止立即重挂")
            return None

        zero_fill_canceled_order_id = str(
            self.state.zero_fill_canceled_entry_order_id or ''
        ).strip()
        order_ids_requiring_lookup = set(expected_ids)
        if not callable(
            getattr(self.exchange, 'fetch_order_authoritative', None)
            or getattr(self.exchange, 'fetch_order', None)
        ):
            print("⚠️ 交易所不支持按订单核对撤单终态，禁止立即重挂")
            return None
        for order_id in sorted(order_ids_requiring_lookup):
            try:
                order = self._fetch_authoritative_order(order_id)
            except Exception as exc:
                if order_id == zero_fill_canceled_order_id:
                    # The persisted proof includes an explicit zero-fill cancel
                    # response, disappearance from open orders and a complete trade
                    # window. Gate may remove that terminal order from both views.
                    continue
                print(f"⚠️ 无法确认被撤订单 {order_id} 的最终状态，禁止立即重挂: {exc}")
                return None
            execution_order_id = self._entry_execution_order_id(order)
            if execution_order_id:
                for trade in trades:
                    trade_info = trade.get('info') or {}
                    trade_order_id = str(
                        trade.get('order')
                        or trade.get('orderId')
                        or trade_info.get('orderId')
                        or ''
                    ).strip()
                    if trade_order_id == execution_order_id and self._safe_float(
                        trade.get(
                            'amount',
                            trade_info.get('size', trade_info.get('baseVolume', 0.0)),
                        ),
                        0.0,
                    ) > 0:
                        return execution_order_id
                try:
                    execution_order = self._fetch_authoritative_order(
                        execution_order_id
                    )
                except Exception as exc:
                    print(
                        f"⚠️ Gate 条件单 {order_id} 已生成子订单 "
                        f"{execution_order_id}，但无法确认子订单终态: {exc}"
                    )
                    return None
                execution_status = str(
                    execution_order.get('status') or ''
                ).strip().lower()
                execution_filled = self._safe_float(
                    execution_order.get('filled', 0.0),
                    0.0,
                )
                if execution_filled > 0 or execution_status in {'closed', 'filled'}:
                    return execution_order_id
                if execution_status not in {
                    'canceled', 'cancelled', 'expired', 'rejected'
                }:
                    return None
                continue
            status = str(order.get('status') or '').strip().lower()
            filled = self._safe_float(order.get('filled', 0.0), 0.0)
            if str(order.get('type') or '').strip().lower() == 'trigger':
                info = order.get('info') or {}
                raw_outcome = str(
                    info.get('finish_as')
                    or info.get('reason')
                    or info.get('status')
                    or ''
                ).strip().lower()
                if (
                    status in {'canceled', 'cancelled', 'expired', 'rejected'}
                    or raw_outcome in {
                        'canceled', 'cancelled', 'expired', 'failed', 'rejected'
                    }
                ):
                    continue
                # A closed auto parent without trade_id only describes the trigger
                # lifecycle; it does not prove either a fill or a zero-fill cancel.
                print(
                    f"⚠️ Gate 条件单 {order_id} 终态缺少子订单 ID，禁止立即重挂"
                )
                return None
            if filled > 0 or status in {'closed', 'filled'}:
                return order_id
            if status not in {'canceled', 'cancelled', 'expired', 'rejected'}:
                print(
                    f"⚠️ 被撤订单 {order_id} 终态不明确(status={status or 'unknown'})，"
                    "禁止立即重挂"
                )
                return None
        return ''

    def _ensure_verified_last_fill_price(
        self,
        position: Optional[Dict[str, Any]],
        *,
        force_refresh: bool = False,
        preferred_order_id: Optional[str] = None,
        preferred_client_oid: Optional[str] = None,
        expected_contract_delta: Optional[float] = None,
        previously_accounted_fill_amount: float = 0.0,
    ) -> bool:
        if not force_refresh and self._has_verified_last_fill_price():
            return True

        # 一旦掌握订单 ID，就只能接受该订单的成交。退回到“最近同方向成交”
        # 会把手工交易或其他策略订单误认成上一层成交，重新引入过近加仓风险。
        resolved_preferred_order_id = str(preferred_order_id or '').strip()
        preferred_client_id = str(preferred_client_oid or '').strip()
        if not resolved_preferred_order_id and preferred_client_id:
            try:
                resolved_preferred_order_id = (
                    self._resolve_order_id_from_client_oid(preferred_client_id) or ''
                )
            except Exception as exc:
                print(f"⚠️ 无法用 clientOid 反查成交订单 ID: {exc}")
        recovered = self._fetch_latest_entry_fill(
            position,
            preferred_order_id=resolved_preferred_order_id or None,
            preferred_client_oid=(
                preferred_client_id if not resolved_preferred_order_id else None
            ),
        )
        if recovered is None and resolved_preferred_order_id:
            # Gate records a triggered auto order under a parent ID, while fills
            # belong to the ordinary child order in info.trade_id. Resolve that
            # exact link before declaring the fill missing.
            try:
                trigger_order = self._fetch_authoritative_order(
                    resolved_preferred_order_id
                )
                ownership = self._authoritative_entry_order_ownership(
                    trigger_order,
                    resolved_preferred_order_id,
                )
                if ownership is False:
                    print("⚠️ 权威订单身份不属于机器人，拒绝采用其成交锚点")
                    trigger_order = None
                execution_order_id = self._entry_execution_order_id(trigger_order)
            except Exception:
                execution_order_id = ''
            if execution_order_id:
                parent_order_id = resolved_preferred_order_id
                self._promote_trigger_execution_order_id(
                    parent_order_id,
                    execution_order_id,
                )
                resolved_preferred_order_id = execution_order_id
                recovered = self._fetch_latest_entry_fill(
                    position,
                    preferred_order_id=execution_order_id,
                )
        if recovered is not None and resolved_preferred_order_id:
            try:
                authoritative_order = self._fetch_authoritative_order(
                    resolved_preferred_order_id
                )
            except Exception:
                # Some legacy adapters cannot retrieve completed orders after
                # the trade history has settled; retain the existing strict
                # order-id/side/amount evidence in that case.
                authoritative_order = None
            if authoritative_order is not None:
                ownership = self._authoritative_entry_order_ownership(
                    authoritative_order,
                    resolved_preferred_order_id,
                )
                if ownership is False:
                    print("⚠️ 权威订单身份不属于机器人，拒绝采用其成交锚点")
                    recovered = None
        if recovered is not None and expected_contract_delta is not None:
            expected_delta = self._safe_float(expected_contract_delta, 0.0)
            recovered_total = self._safe_float(recovered.get('amount'), 0.0)
            accounted_amount = max(
                self._safe_float(previously_accounted_fill_amount, 0.0),
                0.0,
            )
            recovered_delta = recovered_total - accounted_amount
            delta_tolerance = max(
                abs(expected_delta) * 1e-8,
                abs(recovered_total) * 1e-8,
                1e-9,
            )
            if (
                expected_delta < -delta_tolerance
                or recovered_delta < -delta_tolerance
                or abs(recovered_delta - expected_delta) > delta_tolerance
            ):
                print(
                    "⚠️ 仓位增量与目标订单真实成交量不一致，"
                    f"expected={expected_delta:.8f}, fillDelta={recovered_delta:.8f}；"
                    "拒绝晋层并等待人工/交易所状态核对"
                )
                recovered = None
        if recovered is not None:
            return self._store_verified_last_fill(recovered)

        invalidation_accounted_amount = 0.0
        if resolved_preferred_order_id:
            if (
                str(self.state.unresolved_fill_order_id or '').strip()
                == resolved_preferred_order_id
            ):
                invalidation_accounted_amount = self._safe_float(
                    self.state.unresolved_fill_accounted_amount,
                    0.0,
                )
            elif (
                str(self.state.last_fill_order_id or '').strip()
                == resolved_preferred_order_id
                and str(self.state.last_fill_price_source or '').strip().lower()
                == 'trade_history'
            ):
                invalidation_accounted_amount = self._safe_float(
                    self.state.last_fill_amount,
                    0.0,
                )
        with self.state_lock:
            self.state.last_fill_price = 0.0
            self.state.last_fill_time = ''
            self.state.last_fill_order_id = ''
            self.state.last_fill_amount = 0.0
            self.state.last_fill_price_source = ''
            self.state.unresolved_fill_order_id = resolved_preferred_order_id
            self.state.unresolved_fill_accounted_amount = max(
                invalidation_accounted_amount,
                0.0,
            )
        self._save_runtime_state()
        return False

    def _store_verified_last_fill(self, recovered: Dict[str, Any]) -> bool:
        price = self._safe_float(recovered.get('price'), 0.0)
        amount = self._safe_float(recovered.get('amount'), 0.0)
        order_id = str(recovered.get('order_id') or '').strip()
        if price <= 0 or amount <= 0 or not order_id:
            return False
        with self.state_lock:
            self.state.last_fill_price = price
            self.state.last_fill_time = (
                self._format_timestamp_ms(recovered.get('timestamp_ms')) or self._now_str()
            )
            self.state.last_fill_order_id = order_id
            self.state.last_fill_amount = amount
            self.state.last_fill_price_source = 'trade_history'
            self.state.unresolved_fill_order_id = ''
            self.state.unresolved_fill_accounted_amount = 0.0
            if self.state.zero_fill_canceled_entry_order_id == order_id:
                self.state.zero_fill_canceled_entry_order_id = ''
        self._save_runtime_state()
        print(
            f"✅ 已从成交记录确认末次加仓价: {price:.8f}"
            f" (orderId={order_id})"
        )
        return True

    def _recover_single_layer_position_fill(
        self,
        position: Optional[Dict[str, Any]],
    ) -> bool:
        """Strictly recover a lost first-layer fill without using position cost as an anchor.

        This path is intentionally limited to layer 1.  A deeper position contains
        several fills, so matching only the aggregate position cannot prove which
        order was the most recent layer.  The recovered price always comes from
        authoritative trade history; position entryPrice is only a consistency check.
        """
        if int(self.state.layer or 0) != 1 or not position:
            return False

        query_complete, recovered = self._query_latest_entry_fill(position)
        if not query_complete or recovered is None:
            return False

        position_info = position.get('info') or {}
        contracts = self._safe_float(
            position.get('contracts', position_info.get('contracts', position_info.get('size', 0.0))),
            0.0,
        )
        entry_price = self._safe_float(
            position.get('entryPrice', position_info.get('openPriceAvg', 0.0)),
            0.0,
        )
        fill_amount = self._safe_float(recovered.get('amount'), 0.0)
        fill_price = self._safe_float(recovered.get('price'), 0.0)
        fill_timestamp_ms = self._safe_float(recovered.get('timestamp_ms'), 0.0)
        order_id = str(recovered.get('order_id') or '').strip()
        position_open_ms = self._position_open_timestamp_ms(position)
        amount_tolerance = max(abs(contracts) * 1e-8, 1e-9)
        if (
            contracts <= 0
            or entry_price <= 0
            or fill_amount <= 0
            or fill_price <= 0
            or not order_id
            or abs(fill_amount - contracts) > amount_tolerance
        ):
            print("⚠️ 最近成交量无法与当前第1层仓位一一对应，拒绝自动恢复加仓锚点")
            return False
        if position_open_ms > 0 and fill_timestamp_ms + 5000.0 < position_open_ms:
            print("⚠️ 最近机器人成交早于当前仓位周期，拒绝把旧周期成交恢复为加仓锚点")
            return False

        try:
            step = self._safe_float((self._market().get('precision') or {}).get('price'), 0.0)
        except Exception:
            step = 0.0
        if step >= entry_price:
            step = 0.0
        price_tolerance = max(abs(entry_price) * 1e-7, step * 0.51, 1e-12)
        if abs(fill_price - entry_price) > price_tolerance:
            print("⚠️ 最近成交价与当前第1层仓位不一致，拒绝自动恢复加仓锚点")
            return False

        if not callable(
            getattr(self.exchange, 'fetch_order_authoritative', None)
            or getattr(self.exchange, 'fetch_order', None)
        ):
            print("⚠️ 交易所不支持按订单复核首仓来源，拒绝自动恢复加仓锚点")
            return False
        try:
            order = self._fetch_authoritative_order(order_id)
        except Exception as exc:
            print(f"⚠️ 无法复核首仓订单 {order_id}，拒绝自动恢复加仓锚点: {exc}")
            return False

        fetched_order_id, client_oid = self._entry_order_identity(order)
        order_info = order.get('info') or {}
        status = str(order.get('status') or order_info.get('status') or '').strip().lower()
        order_side = str(order.get('side') or order_info.get('side') or '').strip().lower()
        expected_side = 'sell' if str(position.get('side') or '').lower() == 'short' else 'buy'
        order_filled = self._safe_float(
            order.get('filled', order_info.get('filled', order_info.get('size', 0.0))),
            0.0,
        )
        reduce_only_value = order.get('reduceOnly', order_info.get('reduceOnly', False))
        is_reduce_only = (
            reduce_only_value is True
            or str(reduce_only_value).strip().lower() in {'1', 'true', 'yes'}
        )
        if (
            fetched_order_id != order_id
            or status not in {'closed', 'filled'}
            or order_side != expected_side
            or is_reduce_only
            or abs(order_filled - fill_amount) > amount_tolerance
            or not self._is_bot_entry_client_oid(client_oid)
        ):
            print("⚠️ 最近成交未通过机器人首仓订单身份校验，拒绝自动恢复加仓锚点")
            return False

        print("🔎 已通过成交、订单身份及第1层仓位三重校验，恢复真实首仓锚点")
        return self._store_verified_last_fill(recovered)

    def _is_sane_pending_entry_price(self, price: float) -> bool:
        price = self._safe_float(price, 0.0)
        if price <= 0:
            return False
        references = [
            self._safe_float(self.state.pending_entry_price, 0.0),
            self._safe_float(self.state.last_fill_price, 0.0),
            self._safe_float(self.state.entry_price, 0.0),
        ]
        references = [value for value in references if value > 0]
        if not references:
            return True
        anchor = min(references) if str(self.state.position_side or '').lower() == 'long' else max(references)
        if anchor <= 0:
            return True
        ratio = price / anchor
        return 0.7 <= ratio <= 1.3

    def _layer_anchor_price(
        self,
        side: str,
        current_price: float,
        avg_price: float,
        pending_entry_price: Optional[float] = None,
    ) -> float:
        # 层间距只能锚定到已确认的上一层实际成交价。持仓均价、现价和待成交价
        # 都不具备这个语义，尤其在价格反弹时会允许下一层越过上一层成交价。
        if not self._has_verified_last_fill_price():
            return 0.0
        return self._safe_float(self.state.last_fill_price, 0.0)

    def _hard_stop_safe_bound_price(
        self,
        side: str,
        avg_price: float,
        safety_ratio: float = 0.85,
    ) -> float:
        """返回相对硬止损线留有安全缓冲的最远合法补仓价（多单为下限，空单为上限）。"""
        max_loss_cfg = self._safe_float(getattr(self, 'max_loss_pct', 0.0), 0.0)
        lev_cfg = max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0)
        if max_loss_cfg <= 0 or avg_price <= 0 or safety_ratio <= 0:
            return 0.0
        stop_move_cap = (max_loss_cfg / lev_cfg) * safety_ratio
        if side == 'short':
            return avg_price * (1.0 + stop_move_cap)
        return avg_price * (1.0 - stop_move_cap)

    def _clamp_spacing_ratio_to_hard_stop(
        self,
        spacing_ratio: float,
        side: str,
        anchor_price: float,
        avg_price: float,
        safety_ratio: float = 0.85,
    ) -> float:
        """将深层最小间距收敛在硬止损安全边界内，避免 L6/L7 被挤到硬止损外侧无法成交。"""
        ratio = max(self._safe_float(spacing_ratio, 0.0), 0.0)
        if ratio <= 0 or anchor_price <= 0 or avg_price <= 0:
            return ratio
        bound_price = self._hard_stop_safe_bound_price(side, avg_price, safety_ratio=safety_ratio)
        if bound_price <= 0:
            return ratio
        if side == 'short':
            max_safe_gap = (bound_price - anchor_price) / anchor_price
        else:
            max_safe_gap = (anchor_price - bound_price) / anchor_price
        if max_safe_gap <= 0:
            return ratio
        min_floor = min(ratio, 0.005)
        return min(ratio, max(max_safe_gap, min_floor))

    def _enforce_layer_spacing(
        self,
        proposed_price: float,
        side: str,
        layer_num: int,
        current_price: float,
        avg_price: float,
        atr_value: float = 0.0,
        pending_entry_price: Optional[float] = None,
        phase: Optional[str] = None,
    ) -> float:
        spacing_ratio = self._gap_ratio(
            current_price=current_price,
            atr_value=atr_value,
            depth_scale=0.25,
            layer_num=layer_num,
            phase=phase,
            kind='spacing',
        )
        anchor_price = self._layer_anchor_price(
            side,
            current_price,
            avg_price,
            pending_entry_price=pending_entry_price,
        )
        if anchor_price <= 0:
            return 0.0

        spacing_ratio = self._clamp_spacing_ratio_to_hard_stop(
            spacing_ratio,
            side,
            anchor_price,
            avg_price,
        )
        bound_price = self._hard_stop_safe_bound_price(side, avg_price)

        if side == 'long':
            limit_price = anchor_price * (1 - spacing_ratio)
            enforced = min(proposed_price, limit_price)
            if bound_price > 0 and bound_price < anchor_price:
                enforced = max(enforced, min(bound_price, limit_price))
            return enforced
        limit_price = anchor_price * (1 + spacing_ratio)
        enforced = max(proposed_price, limit_price)
        if bound_price > 0 and bound_price > anchor_price:
            enforced = min(enforced, max(bound_price, limit_price))
        return enforced

    def _is_add_order_plan_spacing_valid(self, plan: Dict[str, Any]) -> bool:
        if not self._has_verified_last_fill_price():
            return False
        anchor_price = self._safe_float(self.state.last_fill_price, 0.0)
        entry_price = self._safe_float(plan.get('execute_price', plan.get('entry_price', 0.0)), 0.0)
        spacing_ratio = max(self._safe_float(plan.get('spacing_ratio', 0.0), 0.0), 0.0)
        if anchor_price <= 0 or entry_price <= 0:
            return False
        is_sticky = bool(
            plan.get('sticky_existing_price')
            or plan.get('sticky_existing_price_for_rebuild')
        )
        effective_spacing = spacing_ratio * (0.96 if is_sticky else 1.0)
        tolerance = max(abs(anchor_price) * 1e-12, 1e-15)
        if str(plan.get('side') or self.state.position_side or '').lower() == 'short':
            return entry_price + tolerance >= anchor_price * (1 + effective_spacing)
        return entry_price <= anchor_price * (1 - effective_spacing) + tolerance

    def _next_layer_trigger_ready(
        self,
        position: Dict[str, Any],
        current_price: float,
        next_layer: int,
        pending_entry_price: Optional[float] = None,
        phase: Optional[str] = None,
    ) -> Tuple[bool, float, float]:
        avg_price = self._safe_float(position.get('entryPrice', self.state.entry_price or current_price), current_price)
        atr_value, _ = self._extract_latest_atr(limit=80)
        trigger_ratio = self._gap_ratio(
            current_price=current_price,
            atr_value=atr_value,
            depth_scale=0.50,
            layer_num=next_layer,
            phase=phase,
            kind='trigger',
        )
        anchor_price = self._layer_anchor_price(
            self.state.position_side or 'long',
            current_price,
            avg_price,
            pending_entry_price=pending_entry_price,
        )
        if anchor_price <= 0 or current_price <= 0:
            return False, 0.0, trigger_ratio

        if self.state.position_side == 'short':
            trigger_price = anchor_price * (1 + trigger_ratio)
            return current_price >= trigger_price, trigger_price, trigger_ratio

        trigger_price = anchor_price * (1 - trigger_ratio)
        return current_price <= trigger_price, trigger_price, trigger_ratio

    def _marketable_trigger_execute_price(self, side: str, entry_price: float, trigger_price: float) -> float:
        if entry_price <= 0:
            return trigger_price
        if trigger_price <= 0:
            return entry_price
        if side == 'short':
            return min(entry_price, trigger_price)
        return max(entry_price, trigger_price)

    def _breakout_add_blocked(self, position, *, defer_boundary=False) -> Optional[bool]:
        # 5m 风控状态始终评估并落盘（首仓放量破位止损 / 4层起保本预挂依赖它）；
        # 但前三层(PHASE1)不因逆势或假突破暂停/撤销第2、3层补仓，接满进入 PHASE2 才启用。
        risk = drawdown_guard.hold(self, position, defer_boundary)
        breakout = breakout_guard.add_blocked(self, position, defer_boundary=defer_boundary)
        if not drawdown_guard.in_phase2(self):
            breakout = False
        if risk is True or breakout is True:
            return True
        return None if risk is None or breakout is None else False

    def _build_add_order_plan(
        self,
        layer_num: int,
        current_price: float,
        position: Optional[Dict[str, Any]] = None,
        balance_snapshot: Optional[Dict[str, Any]] = None,
        anchor_pending_price: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        position = position or self.get_active_position()
        if not position or position is self._POSITION_API_ERROR:
            print(f"⚠️ 无法确认真实持仓，跳过第{layer_num}层加仓计划")
            return None
        if layer_num > 1 and self._has_verified_last_fill_price():
            if not self._guard_verified_anchor_for_position(position):
                print(
                    f"🛑 第{max(layer_num - 1, 1)}层成交锚点不属于当前持仓周期，"
                    f"禁止生成第{layer_num}层加仓计划"
                )
                return None
        if layer_num > 1 and not self._has_verified_last_fill_price():
            exact_anchor_order_id = str(
                self.state.unresolved_fill_order_id
                or self.state.last_fill_order_id
                or ''
            ).strip()
            exact_anchor_client_oid = ''
            if (
                not exact_anchor_order_id
                and self.state.pending_layer <= self.state.layer
            ):
                exact_anchor_client_oid = str(
                    self.state.pending_entry_client_oid or ''
                ).strip()
            # 深层仓位无法从聚合持仓反推出“上一层”的唯一成交。没有精确订单
            # 身份时必须失败关闭，不能退回最近同向成交（可能是手工/其他策略）。
            if not exact_anchor_order_id and not exact_anchor_client_oid:
                print(
                    f"🛑 第{max(layer_num - 1, 1)}层缺少精确成交订单身份，"
                    f"禁止生成第{layer_num}层加仓计划"
                )
                return None
            if not self._ensure_verified_last_fill_price(
                position,
                preferred_order_id=exact_anchor_order_id or None,
                preferred_client_oid=exact_anchor_client_oid or None,
            ):
                print(
                    f"🛑 无法确认第{max(layer_num - 1, 1)}层的真实成交价，"
                    f"禁止生成第{layer_num}层加仓计划"
                )
                return None
        phase = self._current_phase(position, current_price=current_price)
        phase_cfg = self._phase_config(phase)
        if layer_num > phase_cfg['max_layers']:
            print(f"⚠️ 当前阶段 {phase} 最多执行到第{phase_cfg['max_layers']}层，跳过第{layer_num}层")
            return None

        if self._exit_in_progress.is_set():
            print("⚠️ 当前正在执行平仓流程，跳过本层加仓")
            return None

        balance_snapshot = balance_snapshot or self.get_balance_snapshot()
        if balance_snapshot is None:
            print("❌ 余额不足")
            return None
        equity = self._safe_float(balance_snapshot.get('equity', 0))
        if equity < self.min_balance:
            print("❌ 余额不足")
            return None

        # 使用首仓时的余额基准计算仓位，避免中途充值导致加仓过大
        base_equity = self.state.initial_balance if self.state.initial_balance > 0 else equity

        if not self.state.position_side:
            print("⚠️ 未知持仓方向，无法加仓")
            return None

        avg_price = self._safe_float(position.get('entryPrice', current_price)) if position else current_price
        side = self.state.position_side

        structure_price, sr = self._select_structure_entry_price(
            side,
            layer_num,
            current_price,
            avg_price,
            pending_entry_price=anchor_pending_price,
            phase=phase,
        )
        if structure_price is not None:
            entry_price = structure_price
            source = "STRUCTURE"
        else:
            atr_price = self._select_atr_entry_price(side, layer_num, current_price, avg_price)
            if atr_price is not None:
                entry_price = atr_price
                source = "ATR"
            else:
                entry_price = self._select_fallback_entry_price(side, layer_num, current_price, avg_price)
                source = "FALLBACK"

        sr_tf = str((sr or {}).get('timeframe') or '').strip()
        base_tf = str(getattr(self, 'timeframe', '5m') or '5m').strip()
        if sr_tf and self._timeframe_seconds(sr_tf) > self._timeframe_seconds(base_tf):
            atr_value, _ = self._extract_latest_atr(limit=80)
            if atr_value <= 0:
                atr_value = self._safe_float((sr or {}).get('atr', 0.0), 0.0)
        else:
            atr_value = self._safe_float((sr or {}).get('atr', 0.0), 0.0)
            if atr_value <= 0:
                atr_value, _ = self._extract_latest_atr(limit=80)
        spacing_ratio = self._gap_ratio(
            current_price=current_price,
            atr_value=atr_value,
            depth_scale=0.25,
            layer_num=layer_num,
            phase=phase,
            kind='spacing',
        )
        entry_price = self._enforce_layer_spacing(
            proposed_price=entry_price,
            side=side,
            layer_num=layer_num,
            current_price=current_price,
            avg_price=avg_price,
            atr_value=atr_value,
            pending_entry_price=anchor_pending_price,
            phase=phase,
        )
        if entry_price <= 0:
            print(f"🛑 第{layer_num}层缺少可靠成交锚点，禁止下单")
            return None
        spacing_anchor_price = self._safe_float(self.state.last_fill_price, 0.0)
        spacing_ratio = self._clamp_spacing_ratio_to_hard_stop(
            spacing_ratio,
            side,
            spacing_anchor_price,
            avg_price,
        )
        entry_price = self._layer_price_to_safe_precision(
            entry_price,
            side,
            spacing_anchor_price,
            spacing_ratio,
        )

        layer_multipliers = phase_cfg['layer_multipliers']
        phase_layer_index = self._resolve_phase_layer_index(phase_cfg, layer_num)
        if phase_layer_index < 0 or phase_layer_index >= len(layer_multipliers):
            print(f"⚠️ 当前阶段 {phase} 未配置第{layer_num}层倍率，跳过加仓")
            return None
        desired_margin, dynamic_sizing_note = self._compute_desired_add_layer_margin(
            phase_cfg=phase_cfg,
            layer_num=layer_num,
            phase_layer_index=phase_layer_index,
            base_equity=base_equity,
            position=position,
            avg_price=avg_price,
            entry_price=entry_price,
        )
        layer_margin = self._calculate_order_margin(
            desired_margin,
            balance_snapshot,
            f"第{layer_num}层" + (f"[{dynamic_sizing_note}]" if dynamic_sizing_note else ""),
        )
        if layer_margin < self.min_balance:
            print("❌ 当前可新增保证金不足，跳过本层加仓")
            return None

        order_side = 'sell' if side == 'short' else 'buy'
        amount = (layer_margin * self.leverage) / entry_price
        amount = self._normalize_amount(amount)
        if amount <= 0:
            print("❌ 加仓数量低于交易所最小下单量")
            return None

        execute_price = self._price_to_precision(entry_price)
        return {
            'phase': phase,
            'layer_num': layer_num,
            'order_side': order_side,
            'amount': amount,
            'entry_price': entry_price,
            'execute_price': execute_price,
            'trigger_price': 0.0,
            'trigger_ratio': 0.0,
            'ready': False,
            'source': source,
            'avg_price': avg_price,
            'current_price': current_price,
            'layer_margin': layer_margin,
            'base_equity': base_equity,
            'balance_snapshot': balance_snapshot,
            'sr': sr,
            'position': position,
            'side': side,
            'phase_layer_index': phase_layer_index,
            'spacing_ratio': spacing_ratio,
            'spacing_anchor_price': spacing_anchor_price,
        }

    def _compute_desired_add_layer_margin(
        self,
        phase_cfg: Dict[str, Any],
        layer_num: int,
        phase_layer_index: int,
        base_equity: float,
        position: Optional[Dict[str, Any]],
        avg_price: float,
        entry_price: float,
    ) -> Tuple[float, str]:
        layer_multipliers = phase_cfg['layer_multipliers']
        base_desired_margin = (
            base_equity * phase_cfg['first_order_ratio'] * layer_multipliers[phase_layer_index]
        )
        desired_margin = base_desired_margin
        dynamic_sizing_note = ""
        if (
            bool(getattr(self, 'dynamic_target_avg_sizing_enabled', False))
            and layer_num >= 2
            and position
            and avg_price > 0
            and entry_price > 0
        ):
            pos_contracts = self._safe_float(position.get('contracts', 0.0), 0.0)
            if pos_contracts > 0:
                gap_ratio_to_avg = abs(entry_price - avg_price) / avg_price
                k_base = self._safe_float(getattr(self, 'dynamic_target_rebound_base', 0.44), 0.44)
                k_min = self._safe_float(getattr(self, 'dynamic_target_rebound_min', 0.36), 0.36)
                # 层数越深或偏离均价越远，越收紧目标反弹比例 k，把补仓后新均价拉得更近以便弱反弹解套
                depth_step = max(layer_num - 2, 0) * 0.025
                gap_step = min(max((gap_ratio_to_avg - 0.008) / 0.012, 0.0), 1.0) * 0.03
                target_k = max(k_min, min(k_base - depth_step - gap_step, 0.55))
                target_contracts = pos_contracts * ((1.0 - target_k) / target_k)
                target_margin = (target_contracts * entry_price) / max(self._safe_float(self.leverage, 1.0), 1.0)
                min_scale = self._safe_float(getattr(self, 'dynamic_sizing_min_scale', 0.85), 0.85)
                max_scale = self._safe_float(getattr(self, 'dynamic_sizing_max_scale', 1.50), 1.50)
                desired_margin = min(max(target_margin, base_desired_margin * min_scale), base_desired_margin * max_scale)
                dynamic_sizing_note = f"目标反弹{target_k*100:.0f}%动态反推({desired_margin/base_desired_margin:.2f}x基准)"
        return desired_margin, dynamic_sizing_note

    def _log_add_order_plan(self, plan: Dict[str, Any]) -> None:
        layer_num = int(plan['layer_num'])
        print(
            f"📋 [{plan['phase']}] 第{layer_num}层: {plan['order_side'].upper()} {plan['amount']} @ {plan['entry_price']} "
            f"(保证金 {plan['layer_margin']:.2f} USDT, 倍率 {self._phase_config(plan['phase'])['layer_multipliers'][plan['phase_layer_index']]})"
        )
        sr_tf_label = str((plan.get('sr') or {}).get('timeframe') or '')
        source_label = (
            f"{plan['source']}[{sr_tf_label}]"
            if plan.get('source') == 'STRUCTURE' and sr_tf_label
            else str(plan.get('source'))
        )
        print(
            f"   来源: {source_label} | 持仓均价: {plan['avg_price']:.2f} "
            f"| 当前价: {plan['current_price']:.2f}"
        )
        sr = plan.get('sr')
        if sr:
            print(f"   最新阻力: {[f'{x:.2f}' for x in sr['resistance']]}")
            print(f"   最新支撑: {[f'{x:.2f}' for x in sr['support']]}")
            if sr.get('vp_levels'):
                print(f"   VP结构位: {[f'{x:.2f}' for x in sr['vp_levels']]}")
                print(f"   VP阻力: {[f'{x:.2f}' for x in sr.get('vp_resistance', [])]}")
                print(f"   VP支撑: {[f'{x:.2f}' for x in sr.get('vp_support', [])]}")
        print(f"   委托价: {plan['execute_price']:.2f}")

    def _amount_delta_ratio(self, left: float, right: float) -> float:
        left_value = abs(self._safe_float(left, 0.0))
        right_value = abs(self._safe_float(right, 0.0))
        return abs(left_value - right_value) / max(left_value, right_value, 1e-9)

    def _stabilize_plan_amount_with_existing_entry(
        self,
        plan: Dict[str, Any],
        orders: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        if len(orders) != 1:
            return plan
        existing_order = orders[0]
        if str(existing_order.get('side', '')).lower() != str(plan.get('order_side', '')).lower():
            return plan

        existing_amount = self._normalize_amount(self._safe_float(existing_order.get('amount', 0.0), 0.0))
        if existing_amount <= 0:
            return plan

        existing_price = self._price_to_precision(self._safe_float(existing_order.get('price', 0.0), 0.0))
        if existing_price > 0 and existing_price != plan.get('execute_price'):
            return plan

        if not self._is_amount_within_refresh_tolerance(existing_amount, plan.get('amount', 0.0)):
            return plan

        stabilized_plan = dict(plan)
        stabilized_plan['amount'] = existing_amount
        stabilized_plan['sticky_amount_reason'] = (
            f"沿用现有挂单数量 {existing_amount}，新候选数量 {plan['amount']} 偏差未超过容差阈值"
        )
        return stabilized_plan

    def _amount_step_tolerance(self) -> float:
        if not bool(getattr(self, 'dynamic_target_avg_sizing_enabled', False)):
            return 0.0
        step = 0.0
        try:
            market = self._market() or {}
            step = self._safe_float((market.get('precision') or {}).get('amount'), 0.0)
            if step <= 0:
                step = self._safe_float(((market.get('limits') or {}).get('amount') or {}).get('min'), 0.0)
        except Exception:
            step = 0.0
        if step <= 0:
            step = self._safe_float(getattr(self, 'amount_precision', 0.0001), 0.0001)
        return max(step, 0.0) * 1.05

    def _is_amount_within_refresh_tolerance(self, existing_amount: float, candidate_amount: float) -> bool:
        if self._amount_delta_ratio(existing_amount, candidate_amount) <= self.entry_amount_refresh_tolerance:
            return True
        step_tol = self._amount_step_tolerance()
        return step_tol > 0 and abs(
            self._safe_float(existing_amount, 0.0) - self._safe_float(candidate_amount, 0.0)
        ) <= step_tol

    def _submit_add_order_plan(self, plan: Dict[str, Any]) -> bool:
        layer_num = int(plan['layer_num'])
        try:
            # 与平仓流程共用同一把锁，确保“最终复核 -> 下单 -> 状态落盘”不会被
            # 全平流程穿插。action_lock 是 RLock，普通限价单可安全复入
            # _submit_entry_order()。
            with self.action_lock:
                if self._exit_in_progress.is_set():
                    print(f"⚠️ 第{layer_num}层加仓下单前检测到平仓流程进行中，跳过本次挂单")
                    return False
                if self.state.bot_state != "IN_STRATEGY" or self.state.layer <= 0:
                    print(
                        f"⚠️ 当前运行态不允许部署第{layer_num}层加仓单: "
                        f"bot_state={self.state.bot_state}, layer={self.state.layer}"
                    )
                    return False
                replaced_order_ids = [
                    str(order_id).strip()
                    for order_id in plan.get('replaced_entry_order_ids', [])
                    if str(order_id).strip()
                ]
                if replaced_order_ids:
                    boundary_fill_order_id: Optional[str] = ''
                    for attempt in range(3):
                        boundary_fill_order_id = self._entry_order_fill_barrier(
                            replaced_order_ids
                        )
                        if boundary_fill_order_id is None or boundary_fill_order_id:
                            break
                        if attempt < 2:
                            time.sleep(0.15)
                    if boundary_fill_order_id is None:
                        print("🛑 无法排除旧加仓单在撤单边界成交，拒绝立即重挂")
                        return False
                    if boundary_fill_order_id:
                        with self.state_lock:
                            self.state.last_fill_price = 0.0
                            self.state.last_fill_time = ''
                            self.state.last_fill_order_id = ''
                            self.state.last_fill_amount = 0.0
                            self.state.last_fill_price_source = ''
                            self.state.unresolved_fill_order_id = boundary_fill_order_id
                            self.state.unresolved_fill_accounted_amount = 0.0
                        self._save_runtime_state()
                        print(
                            f"🛑 旧加仓单 {boundary_fill_order_id} 在撤单边界已有成交，"
                            "已阻断重挂并等待仓位同步"
                        )
                        return False
                if not self._is_add_order_plan_spacing_valid(plan):
                    print(
                        f"🛑 第{layer_num}层最终委托价未满足相对真实末次成交价的层间距，拒绝下单"
                    )
                    return False
                active_position = self.get_active_position()
                if not active_position or active_position is self._POSITION_API_ERROR:
                    print(f"⚠️ 无法确认当前持仓，跳过部署第{layer_num}层加仓单")
                    return False
                expected_position = plan.get('position') or {}
                expected_contracts = self._safe_float(expected_position.get('contracts', 0.0), 0.0)
                active_contracts = self._safe_float(active_position.get('contracts', 0.0), 0.0)
                contract_tolerance = max(abs(expected_contracts) * 1e-8, 1e-9)
                expected_side = str(plan.get('side') or expected_position.get('side') or '').lower()
                active_side = str(active_position.get('side') or '').lower()
                if (
                    expected_contracts <= 0
                    or abs(active_contracts - expected_contracts) > contract_tolerance
                    or active_side != expected_side
                ):
                    print(
                        f"🛑 第{layer_num}层下单前持仓已变化 "
                        f"({expected_side} {expected_contracts} -> {active_side} {active_contracts})，"
                        "中止下单并等待重新同步成交"
                    )
                    return False
                latest_open_orders = self.fetch_open_orders()
                if latest_open_orders is None:
                    print(f"🛑 第{layer_num}层下单前无法复核挂单列表，拒绝下单")
                    return False
                if not disaster_stop.has_cover(self, active_position, latest_open_orders):
                    print("🛑 第三方交易所尚未确认当前持仓的硬止损，暂缓加仓")
                    return False
                active_entry_orders = [
                    order
                    for order in latest_open_orders
                    if not order.get('reduceOnly', False)
                ]
                if active_entry_orders:
                    print(
                        f"🛑 第{layer_num}层下单前又检测到 {len(active_entry_orders)} 个开仓挂单，"
                        "拒绝重复提交"
                    )
                    return False
                if self._breakout_add_blocked(active_position):
                    return False
                if plan['trigger_price'] <= 0:
                    order_response = self._submit_entry_order(
                        plan['order_side'],
                        plan['amount'],
                        plan['execute_price'],
                        f"第{layer_num}层", intent_layer=layer_num,
                    )
                    if order_response is None:
                        return False
                    print(f"✅ 第{layer_num}层加仓单已直接挂出")
                else:
                    order_response = self._send_planned_entry(
                        layer_num, plan['order_side'], plan['amount'], plan['execute_price'], 0.0,
                        lambda oid: self._create_trigger_order_idempotent(
                            plan['order_side'], plan['amount'], plan['trigger_price'],
                            price=plan['execute_price'], trigger_type=self.layer_trigger_type,
                            order_type='limit', params={'clientOrderId': oid},
                        ), conditional=True,
                    )
                    print(f"✅ 第{layer_num}层条件加仓单已挂出")
                order_id, client_oid = self._entry_order_identity(order_response)
                submitted_amount = self._safe_float(order_response.get('amount'), plan['amount'])
                if submitted_amount <= 0:
                    submitted_amount = plan['amount']
                with self.state_lock:
                    self.state.phase = plan['phase']
                    self.state.pending_layer = max(self.state.layer, min(layer_num, self.max_layers))
                    self.state.pending_entry_price = plan['execute_price']
                    self.state.pending_entry_amount = submitted_amount
                    self.state.pending_entry_order_id = order_id
                    self.state.pending_entry_client_oid = client_oid
                    self.state.zero_fill_canceled_entry_order_id = ''
                self._save_runtime_state()
            # 快照可能触发多次网络读取，不能占用交易锁阻塞紧急平仓。
            self._write_live_snapshot(force=True, include_market=True)
            return True
        except Exception as e:
            print(f"❌ 加仓失败: {e}")
            return False

    def _entry_orders_match_plan(self, orders: List[Dict[str, Any]], plan: Dict[str, Any]) -> bool:
        if len(orders) != 1:
            return False
        order = orders[0]
        if str(order.get('side', '')).lower() != str(plan['order_side']).lower():
            return False
        existing_amount = self._normalize_amount(self._safe_float(order.get('amount', 0.0), 0.0))
        if not self._is_amount_within_refresh_tolerance(existing_amount, plan['amount']):
            return False

        existing_price = self._price_to_precision(self._safe_float(order.get('price', 0.0), 0.0))
        if existing_price != plan['execute_price']:
            return False

        if plan['trigger_price'] <= 0:
            return str(order.get('type', '')).lower() != 'trigger'

        if str(order.get('type', '')).lower() != 'trigger':
            return False
        existing_trigger = self._price_to_precision(self._safe_float(order.get('triggerPrice', 0.0), 0.0))
        return existing_trigger == plan['trigger_price']

    def _relative_price_delta(self, current_price: float, target_price: float) -> float:
        baseline = max(abs(current_price), abs(target_price), 1e-9)
        return abs(current_price - target_price) / baseline

    def _structure_side_distance(self, side: str, current_price: float, target_price: float) -> float:
        if current_price <= 0 or target_price <= 0:
            return float("inf")
        if side == 'long':
            return max(current_price - target_price, 0.0)
        return max(target_price - current_price, 0.0)

    def _is_structure_price_valid_for_side(self, side: str, current_price: float, avg_price: float, price: float) -> bool:
        if price <= 0 or current_price <= 0 or avg_price <= 0:
            return False
        if side == 'long':
            return price < current_price and price < avg_price
        return price > current_price and price > avg_price

    def _is_materially_better_structure_price(
        self,
        side: str,
        current_price: float,
        candidate_price: float,
        reference_price: float,
    ) -> bool:
        candidate_distance = self._structure_side_distance(side, current_price, candidate_price)
        reference_distance = self._structure_side_distance(side, current_price, reference_price)
        if not math.isfinite(candidate_distance) or not math.isfinite(reference_distance):
            return False
        if candidate_distance >= reference_distance:
            return False
        if reference_distance <= 1e-9:
            return True
        improvement_ratio = (reference_distance - candidate_distance) / reference_distance
        sticky_threshold = max(self._safe_float(self.structure_refresh_threshold, 0.0), 0.0)
        return improvement_ratio >= sticky_threshold

    def _select_sticky_structure_price(
        self,
        candidate_prices: List[float],
        pending_entry_price: Optional[float] = None,
    ) -> Optional[float]:
        anchor_price = self._safe_float(pending_entry_price, 0.0)
        if anchor_price <= 0 or not candidate_prices:
            return None
        nearest_price = min(candidate_prices, key=lambda price: abs(price - anchor_price))
        sticky_delta = self._relative_price_delta(nearest_price, anchor_price)
        sticky_threshold = max(
            self._safe_float(self.structure_refresh_threshold, 0.0),
            self._safe_float(self.level_offset_pct, 0.0) * 2.0,
            0.001,
        )
        if sticky_delta <= sticky_threshold:
            return nearest_price
        return None

    def _stabilize_plan_with_existing_entry(
        self,
        plan: Dict[str, Any],
        orders: List[Dict[str, Any]],
        current_price: float,
    ) -> Dict[str, Any]:
        if len(orders) != 1:
            return plan
        existing_order = orders[0]
        existing_price = self._price_to_precision(self._safe_float(existing_order.get('price', 0.0), 0.0))
        if existing_price <= 0:
            return plan
        if str(existing_order.get('side', '')).lower() != str(plan.get('order_side', '')).lower():
            return plan
        if self._normalize_amount(self._safe_float(existing_order.get('amount', 0.0), 0.0)) != plan.get('amount'):
            return plan
        if plan.get('trigger_price', 0.0) > 0:
            return plan
        side = str(plan.get('side') or self.state.position_side or '').lower()
        avg_price = self._safe_float(plan.get('avg_price', 0.0), 0.0)
        if side not in ('long', 'short'):
            return plan
        if not self._is_structure_price_valid_for_side(side, current_price, avg_price, existing_price):
            return plan
        plan_sr_tf = str((plan.get('sr') or {}).get('timeframe') or '')
        if (
            plan.get('source') == 'STRUCTURE'
            and plan_sr_tf
            and self._timeframe_seconds(plan_sr_tf) > self._timeframe_seconds(getattr(self, 'sr_timeframe', '1h'))
            and self._relative_price_delta(existing_price, plan['execute_price']) >= max(self._safe_float(self.structure_refresh_threshold, 0.0), 0.008)
        ):
            return plan
        if self._is_materially_better_structure_price(side, current_price, plan['execute_price'], existing_price):
            layer_num = int(plan.get('layer_num', 0) or getattr(self.state, 'pending_layer', 0) or 0)
            if layer_num >= 3 and bool(getattr(self, 'deep_layer_lock_closer_move', True)):
                last_fill = (
                    self._safe_float(getattr(self.state, 'last_fill_price', 0.0), 0.0)
                    if self._has_verified_last_fill_price()
                    else 0.0
                )
                max_gap = max(
                    self._safe_float(getattr(self, 'structure_max_layer_gap_pct', 0.032), 0.032),
                    0.015,
                ) * (1.0 + max(layer_num - 4, 0) * 0.25)
                existing_gap = (
                    abs(existing_price - last_fill) / last_fill
                    if last_fill > 0
                    else 0.0
                )
                if last_fill > 0 and existing_gap > max_gap:
                    return plan
            else:
                return plan

        stabilized_plan = dict(plan)
        stabilized_plan['entry_price'] = existing_price
        stabilized_plan['execute_price'] = existing_price
        stabilized_plan['sticky_existing_price'] = True
        stabilized_plan['sticky_reason'] = (
            f"沿用现有挂单价 {existing_price:.2f}，新候选价 {plan['execute_price']:.2f} 未明显更优"
        )
        return stabilized_plan

    def _preserve_existing_entry_price_for_amount_rebuild(
        self,
        plan: Dict[str, Any],
        orders: List[Dict[str, Any]],
        current_price: float,
    ) -> Dict[str, Any]:
        if len(orders) != 1:
            return plan

        existing_order = orders[0]
        if str(existing_order.get('side', '')).lower() != str(plan.get('order_side', '')).lower():
            return plan

        existing_amount = self._normalize_amount(self._safe_float(existing_order.get('amount', 0.0), 0.0))
        if self._is_amount_within_refresh_tolerance(existing_amount, plan.get('amount', 0.0)):
            return plan

        existing_price = self._price_to_precision(self._safe_float(existing_order.get('price', 0.0), 0.0))
        if existing_price <= 0:
            return plan

        side = str(plan.get('side') or self.state.position_side or '').lower()
        avg_price = self._safe_float(plan.get('avg_price', 0.0), 0.0)
        if side not in ('long', 'short'):
            return plan
        if not self._is_sane_pending_entry_price(existing_price):
            return plan
        if not self._is_structure_price_valid_for_side(side, current_price, avg_price, existing_price):
            return plan
        plan_sr_tf = str((plan.get('sr') or {}).get('timeframe') or '')
        if (
            plan.get('source') == 'STRUCTURE'
            and plan_sr_tf
            and self._timeframe_seconds(plan_sr_tf) > self._timeframe_seconds(getattr(self, 'sr_timeframe', '1h'))
            and self._relative_price_delta(existing_price, plan['execute_price']) >= max(self._safe_float(self.structure_refresh_threshold, 0.0), 0.008)
        ):
            return plan

        stabilized_plan = dict(plan)
        stabilized_plan['entry_price'] = existing_price
        stabilized_plan['execute_price'] = existing_price
        rebuild_layer_margin = self._safe_float(plan.get('layer_margin', 0.0), 0.0)
        if (
            bool(getattr(self, 'dynamic_target_avg_sizing_enabled', False))
            and plan.get('phase')
            and int(plan.get('layer_num', 0) or 0) >= 2
            and plan.get('phase_layer_index') is not None
            and self._safe_float(plan.get('base_equity', 0.0), 0.0) > 0
            and plan.get('position')
        ):
            phase_cfg = self._phase_config(str(plan['phase']))
            recalc_desired, _ = self._compute_desired_add_layer_margin(
                phase_cfg=phase_cfg,
                layer_num=int(plan['layer_num']),
                phase_layer_index=int(plan['phase_layer_index']),
                base_equity=self._safe_float(plan['base_equity'], 0.0),
                position=plan.get('position'),
                avg_price=avg_price,
                entry_price=existing_price,
            )
            bal_snap = plan.get('balance_snapshot')
            if isinstance(bal_snap, dict):
                rebuild_layer_margin = self._calculate_order_margin(
                    recalc_desired,
                    bal_snap,
                    f"第{int(plan['layer_num'])}层[旧价重算]",
                )
            else:
                rebuild_layer_margin = recalc_desired
        adjusted_amount = self._normalize_amount(
            (rebuild_layer_margin * self.leverage) / existing_price
        )
        if adjusted_amount <= 0:
            return plan
        stabilized_plan['layer_margin'] = rebuild_layer_margin
        if self._is_amount_within_refresh_tolerance(existing_amount, adjusted_amount):
            stabilized_plan['amount'] = existing_amount
            stabilized_plan['sticky_existing_price'] = True
            stabilized_plan['sticky_reason'] = (
                f"沿用现有挂单价 {existing_price:.2f}，按旧价重算数量 {adjusted_amount} 与现有 {existing_amount} 在容差内"
            )
            return stabilized_plan
        stabilized_plan['amount'] = adjusted_amount
        stabilized_plan['sticky_existing_price_for_rebuild'] = True
        stabilized_plan['sticky_rebuild_reason'] = (
            f"数量需要重建，沿用旧挂单价 {existing_price:.2f}，"
            f"按旧价重算数量 {existing_amount} -> {adjusted_amount}"
        )
        return stabilized_plan

    def _entry_order_refresh_reason(self, orders: List[Dict[str, Any]], plan: Dict[str, Any]) -> str:
        if not orders:
            return "当前没有加仓挂单"
        if len(orders) != 1:
            return f"当前存在 {len(orders)} 个加仓挂单"

        order = orders[0]
        order_type = str(order.get('type', '')).lower()
        existing_side = str(order.get('side', '')).lower()
        if existing_side != str(plan['order_side']).lower():
            return f"方向不一致({existing_side} -> {plan['order_side']})"

        existing_amount = self._normalize_amount(self._safe_float(order.get('amount', 0.0), 0.0))
        if not self._is_amount_within_refresh_tolerance(existing_amount, plan['amount']):
            return f"数量不一致({existing_amount} -> {plan['amount']})"

        existing_price = self._price_to_precision(self._safe_float(order.get('price', 0.0), 0.0))
        existing_plan = dict(plan)
        existing_plan['entry_price'] = existing_price
        existing_plan['execute_price'] = existing_price
        existing_plan['sticky_existing_price'] = True
        if not self._is_add_order_plan_spacing_valid(existing_plan):
            return (
                f"现有委托价 {existing_price:.2f} 未满足相对真实末次成交价的最小层间距"
            )
        execute_delta = self._relative_price_delta(existing_price, plan['execute_price'])
        refresh_threshold = max(self._safe_float(self.structure_refresh_threshold, 0.0), 0.0)

        if plan['trigger_price'] <= 0:
            if order_type == 'trigger':
                return "当前挂单仍是条件单，需改为直接限价单"
            if execute_delta >= refresh_threshold:
                return (
                    f"委托价偏离过大({existing_price:.2f} -> {plan['execute_price']:.2f}, "
                    f"{execute_delta*100:.2f}%)"
                )
            return ""

        if order_type != 'trigger':
            return "当前挂单类型不是条件单"

        existing_trigger = self._price_to_precision(self._safe_float(order.get('triggerPrice', 0.0), 0.0))
        trigger_delta = self._relative_price_delta(existing_trigger, plan['trigger_price'])
        if trigger_delta >= refresh_threshold:
            return (
                f"触发价偏离过大({existing_trigger:.2f} -> {plan['trigger_price']:.2f}, "
                f"{trigger_delta*100:.2f}%)"
            )
        if execute_delta >= refresh_threshold:
            return (
                f"委托价偏离过大({existing_price:.2f} -> {plan['execute_price']:.2f}, "
                f"{execute_delta*100:.2f}%)"
            )
        return ""

    def _cancel_response_confirms_zero_fill(
        self,
        target: Dict[str, Any],
        response: Dict[str, Any],
    ) -> bool:
        if not isinstance(response, dict):
            return False
        target_order_id, _ = self._entry_order_identity(target)
        response_order_id, _ = self._entry_order_identity(response)
        if not target_order_id or response_order_id != target_order_id:
            return False

        info = response.get('info') or {}
        status = str(response.get('status') or info.get('status') or '').strip().lower()
        finish_as = str(
            info.get('finish_as') or info.get('finishAs') or ''
        ).strip().lower()
        if status not in {'canceled', 'cancelled'} and finish_as not in {
            'canceled',
            'cancelled',
        }:
            return False

        if str(target.get('type') or '').strip().lower() == 'trigger':
            # A Gate auto order can create an ordinary child at the cancellation
            # boundary.  Only an explicit trade_id=0 response proves that no child
            # exists; absence of the parsed field is not enough.
            has_execution_field = (
                'trade_id' in info or 'trade_id_string' in info
            )
            if (
                not has_execution_field
                or self._entry_execution_order_id(response)
            ):
                return False

        target_amount = self._safe_float(target.get('amount', 0.0), 0.0)
        target_filled = self._safe_float(target.get('filled', 0.0), 0.0)
        tolerance = max(abs(target_amount) * 1e-8, 1e-9)
        if target_filled > tolerance:
            return False

        filled_is_known = response.get('filled') is not None
        response_filled = self._safe_float(response.get('filled'), 0.0)
        if not filled_is_known and info.get('filled') is not None:
            filled_is_known = True
            response_filled = self._safe_float(info.get('filled'), 0.0)

        raw_size = abs(self._safe_float(info.get('size'), 0.0))
        raw_left = abs(self._safe_float(info.get('left'), 0.0))
        if not filled_is_known and raw_size > 0 and info.get('left') is not None:
            filled_is_known = True
            response_filled = max(raw_size - raw_left, 0.0)
        if not filled_is_known or response_filled > tolerance:
            return False

        if response.get('remaining') is not None and target_amount > 0:
            response_remaining = self._safe_float(response.get('remaining'), 0.0)
            if response_remaining + tolerance < target_amount:
                return False
        elif raw_size > 0 and raw_left + tolerance < raw_size:
            return False
        return True

    def _cancel_entry_orders(self, orders: List[Dict[str, Any]]) -> bool:
        targets = [order for order in orders if not order.get('reduceOnly', False)]
        if not targets:
            return True
        target_order_ids = {
            self._entry_order_identity(order)[0]
            for order in targets
            if self._entry_order_identity(order)[0]
        }
        if len(target_order_ids) != len(targets):
            print("🛑 加仓挂单缺少唯一 orderId，无法安全确认定向撤单终态")
            return False
        cancel_fn = getattr(self.exchange, 'cancel_orders', None)
        if not callable(cancel_fn):
            print("⚠️ 交易所适配器不支持定向撤单，跳过加仓单重建")
            return False
        with self.action_lock:
            try:
                cancel_result = cancel_fn(targets, self.symbol)
            except Exception as e:
                print(f"⚠️ 定向撤销加仓挂单失败: {e}")
                return False
            cancel_responses = (
                list(cancel_result)
                if isinstance(cancel_result, (list, tuple))
                else [cancel_result]
                if isinstance(cancel_result, dict)
                else []
            )
            response_by_order_id = {
                self._entry_order_identity(response)[0]: response
                for response in cancel_responses
                if isinstance(response, dict) and self._entry_order_identity(response)[0]
            }
            zero_fill_response_ids = {
                order_id
                for order_id, target in (
                    (self._entry_order_identity(target)[0], target) for target in targets
                )
                if order_id
                and order_id in response_by_order_id
                and self._cancel_response_confirms_zero_fill(
                    target,
                    response_by_order_id[order_id],
                )
            }
            for attempt in range(1, 5):
                if attempt > 1:
                    time.sleep(0.15)
                open_orders = self.fetch_open_orders()
                if open_orders is None:
                    continue
                remaining_ids = {
                    self._entry_order_identity(order)[0]
                    for order in open_orders
                    if not order.get('reduceOnly', False)
                    and self._entry_order_identity(order)[0] in target_order_ids
                }
                if not remaining_ids:
                    verified_zero_fill_ids = set()
                    for target in targets:
                        order_id, _ = self._entry_order_identity(target)
                        if order_id not in zero_fill_response_ids:
                            continue
                        target_side = str(target.get('side') or '').strip().lower()
                        position_side = 'long' if target_side == 'buy' else 'short'
                        query_complete, recovered = self._query_latest_entry_fill(
                            {'side': position_side},
                            preferred_order_id=order_id,
                        )
                        if query_complete and recovered is None:
                            verified_zero_fill_ids.add(order_id)
                    tracked_order_id = str(
                        self.state.pending_entry_order_id
                        or self.state.unresolved_fill_order_id
                        or ''
                    ).strip()
                    proof_order_id = (
                        tracked_order_id
                        if tracked_order_id in verified_zero_fill_ids
                        else next(iter(verified_zero_fill_ids))
                        if len(verified_zero_fill_ids) == 1
                        else ''
                    )
                    if proof_order_id:
                        with self.state_lock:
                            self.state.zero_fill_canceled_entry_order_id = proof_order_id
                        self._save_runtime_state()
                        print(
                            f"🔒 已记录零成交撤单终态: orderId={proof_order_id}"
                        )
                    print(f"✅ 已确认撤销 {len(targets)} 个旧加仓挂单")
                    return True
            print(
                "🛑 撤单接口已返回，但旧加仓单仍未确认消失，禁止提交替代订单: "
                f"{sorted(target_order_ids)}"
            )
            return False

    def _hold_breakout_adds(self, position, open_orders=None):
        """Pause adds and cancel only the tracked add; a disappearing order still needs reconciliation."""
        cycle_state = self.state
        blocked = self._breakout_add_blocked(position, defer_boundary=True)
        if blocked is None:
            return True  # Hold the existing order steady pending the next candle publication.
        if not blocked:
            return False
        with self.action_lock:
            if (self.state is not cycle_state or self._exit_in_progress.is_set()
                    or self.state.position_side != position.get('side')):
                return True
            pending_id = self.state.pending_entry_order_id
            pending_client = self.state.pending_entry_client_oid
            if (self.state.pending_layer <= 1 or (not pending_id and not pending_client)
                    or (pending_id and pending_id == self.state.cycle_first_order_id)
                    or (pending_client and pending_client == self.state.cycle_first_client_oid)):
                return True
            orders = self.fetch_open_orders() if open_orders is None else open_orders
            if orders is None:
                return True
            entry_side = 'buy' if position['side'] == 'long' else 'sell'
            for order in orders:
                order_id, client = self._entry_order_identity(order)
                if (order_id != pending_id if pending_id else client != pending_client):
                    continue
                # An acknowledgment binds this ID to the add. An explicit contradictory
                # client ID, ambiguous reduce-only flag or different contract cannot.
                if (order_id
                        and (not pending_client or not client or client == pending_client)
                        and order_id != self.state.cycle_first_order_id
                        and not (client and client == self.state.cycle_first_client_oid)
                        and order.get('symbol') == self.symbol and order.get('side') == entry_side
                        and order.get('reduceOnly') is False and self._is_owned_entry_order(order)
                        and not self._is_exit_protection(order)):
                    print(f"⏸ 补仓条件待恢复，定向撤销第{self.state.pending_layer}层加仓余单 {order_id}")
                    self._cancel_entry_orders([order])
                return True
            # An already filled part remains in the position. Capture its size change
            # before allowing the existing zero-fill / terminal proof to clear tracking.
            if math.isclose(self._safe_float(position.get('contracts')),
                            self._safe_float(self.state.last_known_contracts), rel_tol=1e-9, abs_tol=1e-12):
                outcome = self._resolve_missing_pending_entry_order(position)
                if outcome in {'canceled_zero_fill', 'known_terminal'}:
                    self._clear_pending_entry_tracking(
                        clear_unresolved_order_id=self.state.pending_entry_order_id or self.state.unresolved_fill_order_id,
                    )
            return True

    def _retain_residual_fill_order(
        self,
        add_orders: List[Dict[str, Any]],
        current_phase: str,
        position: Optional[Dict[str, Any]],
    ) -> bool:
        foreign_orders = [
            order for order in add_orders
            if not order.get('reduceOnly', False)
            and not self._is_owned_entry_order(order)
        ]
        if foreign_orders:
            print("🛑 残余成交校准发现外来开仓单，禁止采用、撤销或重建")
            return False
        if self._has_verified_last_fill_price() and not self._guard_verified_anchor_for_position(
            position
        ):
            print("🛑 残余订单锚点早于当前持仓周期，执行自有订单定向撤销并隔离")
            if not self._cancel_entry_orders(add_orders):
                print("⚠️ 旧残余订单尚未确认撤销，保持隔离并禁止重建")
            return False
        if not self._has_verified_last_fill_price():
            return False
        last_fill_order_id = str(self.state.last_fill_order_id or '').strip()
        if not last_fill_order_id:
            return False
        residual_fill_orders = [
            order
            for order in add_orders
            if self._entry_order_identity(order)[0] == last_fill_order_id
        ]
        if not residual_fill_orders:
            return False

        extra_orders = [
            order
            for order in add_orders
            if self._entry_order_identity(order)[0] != last_fill_order_id
        ]
        if extra_orders:
            print(
                f"🛑 检测到残余成交单之外的 {len(extra_orders)} 个额外加仓单，"
                "立即定向撤销并暂停部署下一层"
            )
            if not self._cancel_entry_orders(extra_orders):
                print("⚠️ 额外加仓单尚未确认撤销，将继续阻断新加仓")

        residual_order = residual_fill_orders[0]
        residual_order_id, residual_client_oid = self._entry_order_identity(residual_order)
        residual_layer = max(self.state.layer, self.state.pending_layer)
        residual_price = self._pending_entry_price_from_orders(residual_fill_orders)
        residual_amount = self._normalize_amount(
            self._safe_float(residual_order.get('amount', 0.0), 0.0)
        )
        with self.state_lock:
            self.state.pending_layer = residual_layer
            self.state.pending_entry_price = residual_price
            self.state.pending_entry_amount = residual_amount
            self.state.pending_entry_order_id = residual_order_id
            self.state.pending_entry_client_oid = residual_client_oid
            self.state.last_phase = current_phase
        self._save_runtime_state()
        print(
            f"⏳ 第{residual_layer}层订单仍有未成交部分，"
            "继续等待同一订单完成，不提前部署下一层"
        )
        return True

    def _reconcile_active_entry_orders(
        self,
        add_orders: List[Dict[str, Any]],
        next_layer: int,
        current_price: float,
        position: Dict[str, Any],
        reason_prefix: str = "",
    ) -> bool:
        if self._hold_breakout_adds(position, add_orders):
            return False
        _, foreign_orders = self._split_owned_entry_orders(
            add_orders,
            position.get('side'),
        )
        if foreign_orders:
            print(
                f"🛑 {reason_prefix}检测到外来同向开仓单，禁止撤销或重建"
            )
            return False
        anchor_pending_price = self._pending_entry_price_from_orders(add_orders)
        plan = self._build_add_order_plan(
            next_layer,
            current_price,
            position=position,
            anchor_pending_price=anchor_pending_price,
        )
        if plan is None:
            print(f"🛑 {reason_prefix}无法确认安全层间距，撤销现有加仓挂单")
            self._cancel_entry_orders(add_orders)
            return False
        safe_plan = dict(plan)
        plan = self._stabilize_plan_amount_with_existing_entry(plan, add_orders)
        plan = self._stabilize_plan_with_existing_entry(plan, add_orders, current_price)
        plan = self._preserve_existing_entry_price_for_amount_rebuild(plan, add_orders, current_price)
        if not self._is_add_order_plan_spacing_valid(plan):
            print(
                f"⚠️ {reason_prefix}旧挂单价格不满足真实成交间距，忽略价格粘性并采用安全新价"
            )
            plan = safe_plan
        if not self._is_add_order_plan_spacing_valid(plan):
            print(f"🛑 {reason_prefix}第{next_layer}层计划未通过最终间距校验")
            self._cancel_entry_orders(add_orders)
            return False
        if plan.get('sticky_amount_reason'):
            print(f"🧷 {reason_prefix}第{next_layer}层加仓数量保持不动: {plan['sticky_amount_reason']}")
        if plan.get('sticky_existing_price'):
            print(f"🧷 {reason_prefix}第{next_layer}层加仓挂单保持不动: {plan['sticky_reason']}")
        if plan.get('sticky_existing_price_for_rebuild'):
            print(f"🧷 {reason_prefix}第{next_layer}层加仓重建沿用旧价: {plan['sticky_rebuild_reason']}")

        if self._entry_orders_match_plan(add_orders, plan):
            pending_price = self._pending_entry_price_from_orders(add_orders)
            if pending_price > 0 and abs(pending_price - self.state.pending_entry_price) > 1e-9:
                self._set_runtime_flag('pending_entry_price', pending_price)
            return True

        refresh_reason = self._entry_order_refresh_reason(add_orders, plan)
        if not refresh_reason:
            pending_price = self._pending_entry_price_from_orders(add_orders)
            if pending_price > 0 and abs(pending_price - self.state.pending_entry_price) > 1e-9:
                self._set_runtime_flag('pending_entry_price', pending_price)
            return True

        print(f"♻️ {reason_prefix}第{next_layer}层加仓挂单需要重建: {refresh_reason}")
        replaced_order_ids = [
            self._entry_order_identity(order)[0]
            for order in add_orders
            if self._entry_order_identity(order)[0]
        ]
        if not self._cancel_entry_orders(add_orders):
            return False
        replacement_plan = dict(plan)
        replacement_plan['replaced_entry_order_ids'] = replaced_order_ids
        return self._submit_add_order_plan(replacement_plan)

    def _reconcile_startup_entry_orders(self) -> None:
        ok, position = self.enforce_exchange_position_sync(reason="启动校准")
        if not ok or not position:
            return

        open_orders = self.fetch_open_orders()
        if open_orders is None:
            print("⚠️ 启动检查时无法获取挂单，跳过加仓单校验")
            return
        if self._hold_breakout_adds(position, open_orders):
            return

        position_side = str(position.get('side', '')).lower()
        add_orders, foreign_orders = self._split_owned_entry_orders(
            open_orders,
            position_side,
        )
        if foreign_orders:
            self._mark_state_sync_required(
                "启动校准检测到外来同向开仓单"
            )
            print(
                "🛑 启动校准发现外来同向开仓单，保留其原状并暂停重建: "
                f"{[self._entry_order_identity(order)[0] or self._entry_order_identity(order)[1] for order in foreign_orders]}"
            )
            return
        if not add_orders:
            if self._has_verified_last_fill_price() and not self._guard_verified_anchor_for_position(
                position
            ):
                print("🛑 启动校准拒绝沿用早于当前持仓周期的成交锚点")
            return
        if self._retain_residual_fill_order(
            add_orders,
            self._current_phase(position),
            position,
        ):
            print("⏳ 启动检查: 最近成交订单仍有未成交部分，等待该层完成")
            return

        current_price = self._live_price_from_ws(position, allow_rest=True)
        if current_price <= 0:
            current_price = self._safe_float(position.get('markPrice', 0), self._safe_float(position.get('entryPrice', 0), 0.0))
        if current_price <= 0:
            print("⚠️ 启动检查时无法确定当前价格，跳过加仓单校验")
            return

        phase = self._current_phase(position, current_price=current_price)
        phase_cfg = self._phase_config(phase)
        next_layer = self.state.layer + 1
        if next_layer > phase_cfg['max_layers']:
            print(f"✅ 启动检查: 当前阶段 {phase} 无需保留第{next_layer}层加仓挂单")
            if add_orders:
                self._cancel_entry_orders(add_orders)
                self.sync_state_with_exchange()
            return

        if self._reconcile_active_entry_orders(
            add_orders,
            next_layer,
            current_price,
            position,
            reason_prefix=f"启动检查[{phase}] ",
        ):
            print(f"✅ 启动检查: 当前阶段 {phase} 的加仓挂单已完成校准")
        else:
            print("⚠️ 启动检查: 重挂加仓单失败，保留下一轮主循环补挂")
            return

        self.sync_state_with_exchange()

    def _round_trip_fee_rate(self) -> float:
        taker_fee = max(self._safe_float(getattr(self, 'fee_rate', 0.0005), 0.0005), 0.0)
        cfg = getattr(self, 'config', None)
        if isinstance(cfg, dict) and cfg.get('maker_fee_rate') is not None:
            maker_fee = max(self._safe_float(cfg.get('maker_fee_rate'), taker_fee), 0.0)
            return maker_fee + taker_fee
        return 2.0 * taker_fee

    def _dynamic_tp_values(
        self,
        adx: float = 0.0,
        volatility_pct: float = 0.0,
        layer: Optional[int] = None,
        *,
        counter_trend: bool = False,
        phase: Optional[str] = None,
    ) -> Tuple[float, float]:
        """Return market-dynamic trailing values, tightened by confirmed layer."""
        effective_layer = max(int(layer if layer is not None else self.state.layer), 1)
        fee_floor = self._round_trip_fee_rate() * max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0)
        is_phase2 = str(phase or '').upper() == 'PHASE2'
        if is_phase2:
            activation_floor = max(
                fee_floor + 0.0002,
                self._safe_float(
                    getattr(self, 'phase2_trailing_activation_min_pct', 0.0030),
                    0.0030,
                ),
            )
        elif effective_layer >= 2 and counter_trend:
            activation_floor = max(
                fee_floor + 0.0002,
                self._safe_float(
                    getattr(self, 'shallow_counter_trailing_activation_pct', 0.0030),
                    0.0030,
                ),
            )
        else:
            activation_floor = self._trailing_activation_floor()
        activation_cap = max(
            self._safe_float(getattr(self, 'trailing_activation_max_pct', 0.01), 0.01),
            activation_floor,
        )
        base_threshold = max(fee_floor * 1.5, activation_floor)

        if adx > 30:
            adx_multiplier = 1.5
            market_drawdown_ratio = 0.25
        elif adx > 25:
            adx_multiplier = 1.2
            market_drawdown_ratio = 0.28
        elif adx > 20:
            adx_multiplier = 1.0
            market_drawdown_ratio = 0.31
        else:
            adx_multiplier = 0.7
            market_drawdown_ratio = 0.35

        if counter_trend:
            # 逆势持仓遇到高 ADX 属于逆风冲击，不能按顺势大波段放大止盈目标
            adx_multiplier = min(adx_multiplier, 0.85)
            market_drawdown_ratio = min(market_drawdown_ratio, 0.22)

        if volatility_pct > 0.03:
            volatility_multiplier = 1.3
        elif volatility_pct > 0.02:
            volatility_multiplier = 1.1
        elif volatility_pct > 0.01:
            volatility_multiplier = 1.0
        else:
            volatility_multiplier = 0.8

        market_activation = min(
            max(base_threshold * adx_multiplier * volatility_multiplier, activation_floor),
            activation_cap,
        )
        activation_layer_multiplier = self._layer_schedule_value(
            getattr(self, 'trailing_activation_layer_multipliers', [1.0]),
            effective_layer,
            1.0,
        )
        # 只压缩高于交易成本地板的动态部分，避免深层目标低到连成本都覆盖不了。
        activate_pct = activation_floor + (
            (market_activation - activation_floor) * activation_layer_multiplier
        )
        if (is_phase2 and (counter_trend or effective_layer >= 3)) or (
            effective_layer >= 2 and counter_trend
        ):
            activate_pct = activation_floor

        drawdown_layer_multiplier = self._layer_schedule_value(
            getattr(self, 'trailing_drawdown_layer_multipliers', [1.0]),
            effective_layer,
            1.0,
        )
        trail_ratio = max(
            self._safe_float(getattr(self, 'trailing_drawdown_min_ratio', 0.10), 0.10),
            market_drawdown_ratio * drawdown_layer_multiplier,
        )
        if (is_phase2 and (counter_trend or effective_layer >= 3)) or (
            effective_layer >= 2 and counter_trend
        ):
            if bool(getattr(self, 'multi_layer_trailing_stop_enabled', False)):
                ml_ratio = self._safe_float(
                    getattr(self, 'multi_layer_trailing_drawdown_ratio', 0.28), 0.28
                )
                trail_ratio = max(trail_ratio, ml_ratio)
            else:
                trail_ratio = min(trail_ratio, 0.16)
        return activate_pct, trail_ratio

    def _trailing_activation_floor(self) -> float:
        """成本感知的激活地板：手续费+缓冲，且不低于配置下限与保护单门槛。"""
        leverage = max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0)
        fee_floor = self._round_trip_fee_rate() * leverage
        return max(
            self._safe_float(getattr(self, 'trailing_activation_min_pct', 0.005), 0.005),
            self._safe_float(getattr(self, 'protective_stop_min_profit_pct', 0.005), 0.005),
            fee_floor + 0.001,
        )

    def _structure_tp_sr(self) -> Optional[Dict[str, Any]]:
        """带 TTL 缓存的支撑/阻力数据，避免高频风控循环反复打 SR 接口。"""
        now = time.time()
        cache = getattr(self, '_structure_tp_sr_cache', None)
        if isinstance(cache, dict) and cache.get('sr') is not None:
            if now - self._safe_float(cache.get('at'), 0.0) < getattr(
                self, 'structure_tp_sr_refresh_sec', 60.0
            ):
                return cache['sr']
        sr = self.find_support_resistance()
        self._structure_tp_sr_cache = {'at': now, 'sr': sr}
        return sr

    def _structure_tp_report_transition(self, active: bool, info: Dict[str, Any]) -> None:
        last = bool(getattr(self, '_structure_tp_last_active', False))
        if active and not last:
            print(f"🎯 结构收紧激活: {info.get('reason', '')}")
        elif not active and last:
            print(f"↩️ 结构收紧解除: {info.get('reason', '')}")
        self._structure_tp_last_active = active

    def _structure_tp_adjust_values(
        self,
        position_side: Optional[str],
        current_price: float,
        activate_pct: float,
        trail_ratio: float,
        layer: Optional[int] = None,
        counter_trend: bool = False,
        rsi: Optional[float] = None,
    ) -> Tuple[float, float, Dict[str, Any]]:
        """结构收紧：价格贴近对手结构位时提前激活移动止盈并压缩回撤容忍。

        - 空头看下方最近支撑、多头看上方最近阻力（与 SR 入场闸门同一数据源）；
        - 进入 zone（ATR×倍数）内：激活阈值降到成本地板（只降不升），
          回撤比例乘收紧系数（下限 structure_tp_trail_ratio_floor），
          保护单锁利比例随 (1 - 回撤比例) 自动抬高；
        - 无持仓 / 关闭 / 无 SR 数据 / 参数异常一律 fail-open 原样返回；
        - 不改变已激活仓位的粘性回撤保护（_tighten_active_trail_ratio 只紧不松）。
        """
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'structure_tp_enabled', False)),
            'active': False,
            'side': str(position_side or '').lower(),
            'level': 0.0,
            'distance': 0.0,
            'zone': 0.0,
            'reason': '',
        }

        def _keep(reason: str) -> Tuple[float, float, Dict[str, Any]]:
            info['reason'] = reason
            self._structure_tp_report_transition(False, info)
            return activate_pct, trail_ratio, info

        if not info['enabled']:
            return _keep('结构收紧未启用')
        side = info['side']
        if side not in ('short', 'long'):
            return _keep('无持仓方向，不评估')
        price = self._safe_float(current_price, 0.0)
        if price <= 0:
            return _keep('无有效现价(fail-open)')
        try:
            sr = self._structure_tp_sr()
        except Exception as exc:
            return _keep(f'SR数据获取失败(fail-open): {exc}')
        if not sr:
            return _keep('无支撑阻力数据(fail-open)')
        atr = self._safe_float(sr.get('atr'), 0.0)
        if atr <= 0:
            return _keep('无有效ATR(fail-open)')
        is_short = side == 'short'
        raw_key_levels = sr.get('key_support' if is_short else 'key_resistance')
        levels = (
            raw_key_levels
            if raw_key_levels is not None
            else (sr.get('support') if is_short else sr.get('resistance'))
        ) or []
        valid_levels = [
            self._safe_float(lvl, 0.0)
            for lvl in levels
            if self._safe_float(lvl, 0.0) > 0
            and (
                (is_short and self._safe_float(lvl, 0.0) <= price)
                or (not is_short and self._safe_float(lvl, 0.0) >= price)
            )
        ]
        if valid_levels:
            level = max(valid_levels) if is_short else min(valid_levels)
        else:
            level = self._safe_float(levels[0], 0.0) if levels else 0.0
        if level <= 0:
            return _keep(f'无可用{"支撑" if is_short else "阻力"}(fail-open)')

        distance = (price - level) if is_short else (level - price)
        zone = atr * max(
            self._safe_float(getattr(self, 'structure_tp_zone_atr_multiplier', 0.5), 0.5),
            0.0,
        )
        info.update({'level': level, 'distance': distance, 'zone': zone})
        level_name = '支撑' if is_short else '阻力'
        eff_layer = max(int(layer if layer is not None else getattr(getattr(self, 'state', None), 'layer', 1) or 1), 1)
        rsi_val = self._safe_float(rsi, None) if rsi is not None else None
        rsi_ob = self._safe_float(getattr(self, 'rsi_tp_tighten_overbought', 0.0), 0.0)
        rsi_os = self._safe_float(getattr(self, 'rsi_tp_tighten_oversold', 0.0), 0.0)
        rsi_climax = bool(
            rsi_val is not None
            and (
                (not is_short and rsi_ob > 0 and rsi_val >= rsi_ob)
                or (is_short and rsi_os > 0 and rsi_val <= rsi_os)
            )
        )

        if distance < 0 or distance > zone:
            out_trail = trail_ratio
            open_space_mult = self._safe_float(getattr(self, 'structure_tp_open_space_atr_multiplier', 0.0), 0.0)
            open_space_boost = self._safe_float(getattr(self, 'structure_tp_open_space_drawdown_boost', 1.0), 1.0)
            # 前方真空期放宽追踪吃大肉（仅顺风第1层且未见顶狂热时生效）
            if (
                eff_layer == 1
                and not counter_trend
                and not rsi_climax
                and open_space_mult > 0
                and open_space_boost > 1.0
                and distance > atr * open_space_mult
            ):
                out_trail = min(max(trail_ratio * open_space_boost, trail_ratio), 0.35)
                info['open_space_boosted'] = True
            # 短线情绪狂热插针见顶时，主动收紧追踪回撤加速锁利
            if rsi_climax:
                floor_ratio = self._safe_float(getattr(self, 'structure_tp_trail_ratio_floor', 0.05), 0.05)
                out_trail = max(min(out_trail * 0.72, 0.20), max(floor_ratio, 0.14))
                info['rsi_climax_tightened'] = True
            info['reason'] = f'距{level_name} {level:.2f} 还有 {distance:.2f}，超 zone {zone:.2f}，不收紧'
            self._structure_tp_report_transition(False, info)
            return activate_pct, out_trail, info

        activation_floor = self._trailing_activation_floor()
        early_act = self._safe_float(getattr(self, 'structure_tp_early_activation_pct', 0.0), 0.0)
        target_floor = min(activation_floor, early_act) if early_act > 0 else activation_floor
        # 只降不升：动态阈值高于目标地板时压到目标地板，低于地板（深层已收紧）则保持
        adjusted_activate = min(self._safe_float(activate_pct, target_floor), target_floor)
        multiplier = self._safe_float(getattr(self, 'structure_tp_drawdown_multiplier', 0.5), 0.5)
        floor_ratio = self._safe_float(
            getattr(self, 'structure_tp_trail_ratio_floor', 0.05), 0.05
        )
        adjusted_trail = max(self._safe_float(trail_ratio, floor_ratio) * multiplier, floor_ratio)
        if rsi_climax:
            adjusted_trail = max(min(adjusted_trail * 0.80, 0.18), max(floor_ratio, 0.14))
            info['rsi_climax_tightened'] = True
        info.update({
            'active': True,
            'reason': (
                f'价格贴近{level_name} {level:.2f}（距离 {distance:.2f} ≤ zone {zone:.2f}），'
                f'激活阈值 {activate_pct*100:.2f}%→{adjusted_activate*100:.2f}%，'
                f'回撤容忍 {trail_ratio*100:.0f}%→{adjusted_trail*100:.0f}%'
            ),
        })
        self._structure_tp_report_transition(True, info)
        return adjusted_activate, adjusted_trail, info

    def _confirmed_breakout_pause(self, side, layer):
        anchor = getattr(self.state, 'cycle_breakout_anchor', None)
        return bool(layer >= 2 and isinstance(anchor, dict) and anchor.get('paused') is True
                    and anchor.get('side') == side and anchor.get('cycle_client_oid')
                    and anchor['cycle_client_oid'] == self.state.cycle_first_client_oid)

    def _build_risk_context(self, position_side: Optional[str] = None, layer: Optional[int] = None) -> Optional[Dict[str, float]]:
        df = self.fetch_ohlcv_df(limit=80)
        if df is None:
            return None

        df = self.add_indicators(df)
        row = df.iloc[-1]

        adx = self._safe_float(row['adx'], 20)
        current_price = self._safe_float(row['close'], 1)
        atr = self._safe_float(row['atr'], current_price * 0.02)
        ema_fast = self._safe_float(row.get('ema_fast'), 0.0)
        ema_slow = self._safe_float(row.get('ema_slow'), 0.0)
        rsi = self._safe_float(row.get('rsi'), 50.0)
        volatility_pct = atr / current_price if current_price > 0 else 0.02
        effective_side = (
            position_side if position_side is not None else (self.state.position_side or '')
        ).lower()
        effective_layer = max(int(layer if layer is not None else self.state.layer), 1)
        is_counter_trend = bool(
            ema_fast > 0
            and ema_slow > 0
            and (
                (effective_side == 'long' and ema_fast < ema_slow)
                or (effective_side == 'short' and ema_fast > ema_slow)
            )
        )
        if self._confirmed_breakout_pause(effective_side, effective_layer):
            is_counter_trend = True
        if not is_counter_trend and effective_layer >= 2:
            short_term_reversal = bool(
                ema_fast > 0
                and (
                    (effective_side == 'long' and current_price < ema_fast and rsi <= 48.0)
                    or (effective_side == 'short' and current_price > ema_fast and rsi >= 52.0)
                )
            )
            stale_multi_layer = False
            last_fill_time_str = str(getattr(self.state, 'last_fill_time', '') or '').strip()
            if last_fill_time_str:
                try:
                    fill_dt = datetime.fromisoformat(last_fill_time_str)
                    held_minutes = (datetime.now() - fill_dt).total_seconds() / 60.0
                    escape_min = max(
                        self._safe_float(getattr(self, 'shallow_layer_escape_minutes', 25.0), 25.0),
                        5.0,
                    )
                    if held_minutes >= escape_min:
                        stale_multi_layer = True
                except Exception:
                    pass
            if short_term_reversal or stale_multi_layer:
                is_counter_trend = True
        current_phase = str(getattr(self.state, 'phase', 'PHASE1') or 'PHASE1').upper()
        activate_pct, trail_ratio = self._dynamic_tp_values(
            adx,
            volatility_pct,
            layer=effective_layer,
            counter_trend=is_counter_trend,
            phase=current_phase,
        )
        base_trail_ratio = trail_ratio
        try:
            activate_pct, trail_ratio, structure_tp_info = self._structure_tp_adjust_values(
                effective_side,
                current_price,
                activate_pct,
                trail_ratio,
                layer=effective_layer,
                counter_trend=is_counter_trend,
                rsi=rsi,
            )
        except Exception as exc:
            print(f"⚠️ 结构收紧评估失败(fail-open): {exc}")
            structure_tp_info = {
                'enabled': bool(getattr(self, 'structure_tp_enabled', False)),
                'active': False,
                'reason': f'评估异常: {exc}',
            }

        window = min(30, len(df))
        recent_high = self._safe_float(df['high'].tail(window).max(), current_price)
        recent_low = self._safe_float(df['low'].tail(window).min(), current_price)

        # 防止多单补仓反弹或空单补仓回落刚激活移动止盈时，过去30根K线中包含开仓/补仓前的
        # 历史老高点/老低点，导致 recent_high - 4*ATR 高于现价而同秒误触发 ATR 止盈。
        entry_anchor = self._safe_float(getattr(self.state, 'entry_price', 0.0), 0.0)
        if entry_anchor > 0:
            peak_roe = max(
                self._safe_float(getattr(self.state, 'trailing_peak_profit_pct', 0.0) or 0.0, 0.0),
                self._safe_float(getattr(self.state, 'best_profit_pct', 0.0), 0.0),
                0.0,
            )
            lev = max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0)
            if effective_side == 'long':
                pos_peak_high = max(current_price, entry_anchor * (1.0 + peak_roe / lev))
                recent_high = min(recent_high, pos_peak_high)
            elif effective_side == 'short':
                pos_peak_low = min(current_price, entry_anchor * max(1.0 - peak_roe / lev, 0.01))
                recent_low = max(recent_low, pos_peak_low)

        atr_multiplier = 4.0 if effective_layer < 4 else 3.0

        if effective_side == 'short':
            trail_price = recent_low + atr_multiplier * atr
            trail_desc = f"做空ATR追踪: 最低{recent_low:.2f} + {atr_multiplier}*ATR({atr:.2f}) = {trail_price:.2f}"
        else:
            trail_price = recent_high - atr_multiplier * atr
            trail_desc = f"做多ATR追踪: 最高{recent_high:.2f} - {atr_multiplier}*ATR({atr:.2f}) = {trail_price:.2f}"

        return {
            'adx': adx,
            'atr': atr,
            'ema_fast': ema_fast,
            'ema_slow': ema_slow,
            'rsi': rsi,
            'counter_trend': is_counter_trend,
            'current_price': current_price,
            'volatility_pct': volatility_pct,
            'layer': effective_layer,
            'activate_pct': activate_pct,
            'trail_ratio': trail_ratio,
            'base_trail_ratio': base_trail_ratio,
            'recent_high': recent_high,
            'recent_low': recent_low,
            'atr_multiplier': atr_multiplier,
            'trail_price': trail_price,
            'trail_desc': trail_desc,
            'structure_tp': structure_tp_info,
            'tp_trend': (trend_take_profit.trend(
                df, effective_side, self.leverage, self.trailing_activation_min_pct, time.time()
            ) if getattr(self, 'trend_tp_enabled', False) and effective_layer == 1 else None),
        }

    def _live_mark_price_from_ws(self, position: Optional[Dict[str, Any]] = None) -> float:
        ex = getattr(self, 'exchange', None)
        ws = getattr(ex, 'ws', None)
        inst_id = getattr(ex, 'inst_id', None)
        if ws is not None and inst_id:
            try:
                if ws.is_fresh("public"):
                    ticker = ws.get_ticker(inst_id)
                    mark_px = self._safe_float((ticker or {}).get('markPx', 0))
                    if mark_px > 0:
                        return mark_px
            except Exception:
                pass
        if position is not None:
            mark_price = self._safe_float(position.get('markPrice', 0))
            if mark_price > 0:
                return mark_price
        return 0.0

    def _live_price_from_ws(self, position: Optional[Dict[str, Any]] = None, allow_rest: bool = False) -> float:
        ex = getattr(self, 'exchange', None)
        ws = getattr(ex, 'ws', None)
        inst_id = getattr(ex, 'inst_id', None)
        if ws is not None and inst_id:
            try:
                if ws.is_fresh("public"):
                    ticker = ws.get_ticker(inst_id)
                    price = self._safe_float((ticker or {}).get('lastPr', 0))
                    if price > 0:
                        return price
            except Exception:
                pass

        if position is not None:
            mark_price = self._safe_float(position.get('markPrice', 0))
            if mark_price > 0:
                return mark_price

        if allow_rest:
            try:
                ticker = self.exchange.fetch_ticker(self.symbol)
                return self._safe_float(ticker.get('last', 0))
            except Exception:
                return 0.0

        return 0.0

    def _ws_position_snapshot(self) -> Optional[Dict[str, Any]]:
        ws = getattr(self.exchange, 'ws', None)
        inst_id = getattr(self.exchange, 'inst_id', None)
        if ws is None or not getattr(ws, 'enabled', False) or not inst_id:
            return None
        try:
            if not ws.is_fresh("private"):
                return None
        except Exception:
            return None
        payload = ws.get_position(inst_id)
        if not payload:
            return None

        contracts = self._safe_float(payload.get('total', 0))
        if contracts <= 0:
            return None

        side = payload.get('holdSide')
        entry_price = self._safe_float(payload.get('openPriceAvg', 0))
        mark_price = self._safe_float(payload.get('markPrice', 0))
        unrealized_pnl = self._safe_float(payload.get('unrealizedPL', 0))

        return {
            'symbol': self.symbol,
            'contracts': contracts,
            'side': side,
            'entryPrice': entry_price,
            'markPrice': mark_price,
            'unrealizedPnl': unrealized_pnl,
            'percentage': 0.0,
            'liquidationPrice': self._safe_float(payload.get('liquidationPrice', 0)),
            'marginMode': payload.get('marginMode'),
            'marginSize': self._safe_float(payload.get('marginSize', 0)),
            'leverage': self._safe_float(payload.get('leverage', self.leverage), self.leverage),
            'info': payload,
        }

    def _realtime_position_snapshot(self) -> Optional[Dict[str, Any]]:
        position = self._ws_position_snapshot()
        if position:
            return position

        now = time.time()
        if (now - self._last_risk_rest_position_at) < self.ws_risk_context_refresh_sec:
            return None

        self._last_risk_rest_position_at = now
        return self.get_active_position()

    def _synthetic_runtime_position(self, current_price: float) -> Optional[Dict[str, Any]]:
        contracts = self._safe_float(self.state.last_known_contracts, 0.0)
        entry_price = self._safe_float(self.state.entry_price, 0.0)
        side = str(self.state.position_side or '').lower()
        if contracts <= 0 or entry_price <= 0 or side not in {'long', 'short'}:
            return None

        margin_size = (contracts * entry_price) / max(self.leverage, 1)
        return {
            'symbol': self.symbol,
            'contracts': contracts,
            'side': side,
            'entryPrice': entry_price,
            'markPrice': current_price,
            'unrealizedPnl': 0.0,
            'percentage': 0.0,
            'liquidationPrice': 0.0,
            'marginMode': None,
            'marginSize': margin_size,
            'leverage': float(max(self.leverage, 1)),
            'info': {},
        }

    def _refresh_realtime_risk_context(
        self,
        position: Dict[str, Any],
        force: bool = False,
    ) -> Optional[Dict[str, float]]:
        side = str(position.get('side', self.state.position_side or '')).lower()
        layer = int(self.state.layer)
        key = (side, layer, self._confirmed_breakout_pause(side, layer))
        now = time.time()
        if (
            not force
            and self._risk_context is not None
            and self._risk_context_key == key
            and (now - self._risk_context_at) < self.ws_risk_context_refresh_sec
        ):
            return self._risk_context

        try:
            context = self._build_risk_context(position_side=side, layer=layer)
        except Exception as exc:
            print(f"⚠️ 刷新移动止盈指标失败，继续使用分层回撤保护: {exc}")
            context = None
        if context is None:
            # 旧层级/旧方向的 ATR 线不能带到新仓位；调用方会用当前层级的
            # 激活阈值和回撤比例继续保护，只暂时跳过 ATR 条件。
            return self._risk_context if self._risk_context_key == key else None

        self._risk_context = context
        self._risk_context_key = key
        self._risk_context_at = now
        return context

    # =========================================================
    # 状态管理
    # =========================================================
    def _load_runtime_state(self):
        if not self.runtime_file.exists():
            return
        try:
            raw = self._load_json(self.runtime_file, default={})
            runtime_symbol = str(raw.get('symbol') or '').strip()
            if runtime_symbol and runtime_symbol != self.symbol:
                print(
                    f"⚠️ 运行态交易对与当前配置不一致: runtime={runtime_symbol}, config={self.symbol}。"
                    "将忽略旧运行态，等待按当前交易对重新同步。"
                )
                self.state = RuntimeState(symbol=self.symbol)
                self._save_runtime_state()
                return
            self.state = RuntimeState(
                symbol=runtime_symbol or self.symbol,
                layer=raw.get('layer', 0),
                pending_layer=raw.get('pending_layer', raw.get('layer', 0)),
                phase=raw.get('phase', 'PHASE1'),
                last_phase=raw.get('last_phase', raw.get('phase', 'PHASE1')),
                phase2_start_layer=raw.get('phase2_start_layer', 0),
                pending_entry_price=raw.get('pending_entry_price', 0.0),
                pending_entry_amount=raw.get('pending_entry_amount', 0.0),
                pending_entry_order_id=raw.get('pending_entry_order_id', ""),
                pending_entry_client_oid=raw.get('pending_entry_client_oid', ""),
                entry_submission=raw.get('entry_submission'),
                last_fill_price=raw.get('last_fill_price', 0.0),
                last_fill_time=raw.get('last_fill_time', ""),
                cycle_first_order_id=str(raw.get('cycle_first_order_id') or ''),
                cycle_first_client_oid=str(raw.get('cycle_first_client_oid') or ''),
                cycle_breakout_anchor=raw.get('cycle_breakout_anchor'),
                cycle_maker_guard=raw.get('cycle_maker_guard'),
                drawdown=raw.get('drawdown') if isinstance(raw.get('drawdown'), dict) else None,
                maker_reentry_after=raw.get('maker_reentry_after') or {},
                last_fill_order_id=raw.get('last_fill_order_id', ""),
                last_fill_amount=raw.get('last_fill_amount', 0.0),
                last_fill_price_source=raw.get('last_fill_price_source', ""),
                unresolved_fill_order_id=raw.get('unresolved_fill_order_id', ""),
                unresolved_fill_accounted_amount=raw.get(
                    'unresolved_fill_accounted_amount',
                    0.0,
                ),
                zero_fill_canceled_entry_order_id=raw.get(
                    'zero_fill_canceled_entry_order_id',
                    "",
                ),
                server_stop_intents=dict(raw.get('server_stop_intents') or {}),
                server_stop_receipts=dict(raw.get('server_stop_receipts') or {}),
                protective_stop_active=raw.get('protective_stop_active', False),
                protective_stop_order_id=raw.get('protective_stop_order_id', ""),
                protective_stop_client_oid=raw.get('protective_stop_client_oid', ""),
                protective_stop_price=raw.get('protective_stop_price', 0.0),
                wick_prearm_active=raw.get('wick_prearm_active', False),
                wick_prearm_order_id=raw.get('wick_prearm_order_id', ""),
                wick_prearm_client_oid=raw.get('wick_prearm_client_oid', ""),
                wick_prearm_price=raw.get('wick_prearm_price', 0.0),
                wick_prearm_contracts=raw.get('wick_prearm_contracts', 0.0),
                best_profit_pct=raw.get('best_profit_pct', 0.0),
                trailing_peak_profit_pct=raw.get('trailing_peak_profit_pct'),
                active_trailing_drawdown_ratio=raw.get('active_trailing_drawdown_ratio', 0.0),
                position_side=raw.get('position_side'),
                last_known_contracts=raw.get('last_known_contracts', 0.0),
                bot_state=raw.get('bot_state', 'IDLE'),
                activated=raw.get('activated', False),
                entry_price=raw.get('entry_price', 0.0),
                initial_balance=raw.get('initial_balance', 0.0),
                last_update=raw.get('last_update', ""),
            )
            repaired = self._repair_phase2_start_layer()
            if repaired:
                self._save_runtime_state()
            print(
                f"✅ 加载状态: layer={self.state.layer}, "
                f"best_profit={self.state.best_profit_pct*100:.2f}%, "
                f"side={self.state.position_side}, "
                f"phase={self.state.phase}"
            )
        except Exception as e:
            print(f"⚠️ 加载状态失败: {e}")

    def _save_runtime_state(self):
        save_lock = getattr(self, 'runtime_save_lock', None)
        if save_lock is None:
            # 兼容测试或旧式 __new__ 构造；正式实例会在 __init__ 中预先创建。
            save_lock = threading.Lock()
            self.runtime_save_lock = save_lock
        with save_lock:
            with self.state_lock:
                self.state.last_update = self._now_str()
                payload = asdict(self.state)
                payload['symbol'] = self.symbol
            self._save_json(self.runtime_file, payload)

    def _reset_state(self):
        with self.action_lock:
            if getattr(self.state, 'server_stop_intents', None):
                return False  # Only the confirmed-flat reconciliation can retire these intents.
            if not self._clear_protective_stop(remote=True, force_all=True):
                if (
                    self.state.protective_stop_active
                    or self.state.protective_stop_order_id
                    or self.state.protective_stop_client_oid
                ):
                    print("🛑 保护止损尚未确认撤销，保留运行态并拒绝重置为 IDLE")
                    return False
            if not self._clear_wick_prearm(remote=True, force_all=True):
                if (
                    self.state.wick_prearm_active
                    or self.state.wick_prearm_order_id
                    or self.state.wick_prearm_client_oid
                ):
                    print("🛑 插针预挂单尚未确认撤销，保留运行态并拒绝重置为 IDLE")
                    return False
            with self.state_lock:
                self.state = RuntimeState(symbol=self.symbol, entry_submission=self.state.entry_submission,
                                          maker_reentry_after=self.state.maker_reentry_after)
                self._last_risk_log_profit_pct = 0.0
                self._risk_context = None
                self._risk_context_at = 0.0
                self._risk_context_key = None
                self._last_risk_rest_position_at = 0.0
            self._save_runtime_state()
            return True

    def _has_orphan_entry_orders(self, open_orders: List[Dict[str, Any]]) -> bool:
        non_reduce_orders = [o for o in open_orders if not o.get('reduceOnly', False)]
        if not non_reduce_orders:
            return bool(open_orders)
        return (
            self.state.last_known_contracts > 0
            or self.state.layer > 1
            or self.state.pending_layer > 1
        )

    def _suspend_unprotected_adds(self):
        with self.action_lock:
            orders = self.fetch_open_orders()
            if orders is not None:
                entries = [r for r in orders if not r.get('reduceOnly') and self._is_owned_entry_order(r)]
                if entries:
                    self._cancel_entry_orders(entries)

    def _is_exit_protection(self, row):
        order_id, client = self._entry_order_identity(row)
        if disaster_stop.owned_server_stop(self, row) or client.startswith(('t-martin-hs-', 't-martin-ps-')):
            return True
        known_ids = {getattr(self.state, 'protective_stop_order_id', ''), getattr(self.state, 'wick_prearm_order_id', '')}
        known_clients = {getattr(self.state, 'protective_stop_client_oid', ''), getattr(self.state, 'wick_prearm_client_oid', '')}
        return bool((order_id and order_id in known_ids) or (client not in {'', 'api'} and client in known_clients)
                    or (row.get('reduceOnly') and str(row.get('type') or '').lower() == 'trigger'))

    def _is_owned_exit_order(self, order: Optional[Dict[str, Any]]) -> bool:
        """Return whether an open exit/entry order may be canceled by this bot."""
        if order and disaster_stop.tracked_server_id(self, order):
            return disaster_stop.owned_server_stop(self, order)
        if self._is_owned_entry_order(order):
            return True
        order_id, client_oid = self._entry_order_identity(order)
        if (
            order_id
            and order_id == str(self.state.protective_stop_order_id or '').strip()
        ):
            return True
        if (
            client_oid not in {'', 'api'}
            and client_oid == str(self.state.protective_stop_client_oid or '').strip()
        ):
            return True
        if (
            order_id
            and order_id == str(self.state.wick_prearm_order_id or '').strip()
        ):
            return True
        if (
            client_oid not in {'', 'api'}
            and client_oid == str(self.state.wick_prearm_client_oid or '').strip()
        ):
            return True
        return False

    def _cancel_owned_open_orders(
        self,
        orders: List[Dict[str, Any]],
    ) -> bool:
        """Cancel only explicitly owned orders and verify their disappearance."""
        targets = [order for order in orders if self._is_owned_exit_order(order)]
        if not targets:
            return True
        cancel_fn = getattr(self.exchange, 'cancel_orders', None)
        if not callable(cancel_fn):
            cancel_one = getattr(self.exchange, 'cancel_order', None)
            if not callable(cancel_one):
                return False
            cancel_fn = lambda rows, symbol: [
                cancel_one(
                    self._entry_order_identity(row)[0],
                    symbol,
                    {'trigger': str(row.get('type') or '').lower() == 'trigger'},
                )
                for row in rows
            ]
        try:
            cancel_fn(targets, self.symbol)
        except Exception as exc:
            print(f"⚠️ 取消机器人自有挂单失败，进入隔离: {exc}")
            return False
        target_ids = {
            self._entry_order_identity(order)[0]
            for order in targets
            if self._entry_order_identity(order)[0]
        }
        target_clients = {
            self._entry_order_identity(order)[1]
            for order in targets
            if self._entry_order_identity(order)[1] not in {'', 'api'}
        }
        if not target_ids and not target_clients:
            return False
        for _ in range(4):
            latest = self.fetch_open_orders()
            if latest is None:
                return False
            remaining = [
                order for order in latest
                if (
                    self._entry_order_identity(order)[0] in target_ids
                    or self._entry_order_identity(order)[1] in target_clients
                )
            ]
            if not remaining:
                return True
            time.sleep(0.15)
        return False

    def _finalize_full_exit(self, reason: str = "") -> bool:
        prefix = f"{reason} " if reason else ""
        orders_cleared = False
        for attempt in range(1, 4):
            open_orders = self.fetch_open_orders()
            if open_orders is None:
                print(f"⚠️ {prefix}全平后无法确认挂单状态，第 {attempt} 次清理未完成")
                continue
            if not open_orders:
                orders_cleared = True
                break
            disaster_stop.remember_open_intents(self, open_orders)
            foreign_orders = [
                order for order in open_orders
                if not self._is_owned_exit_order(order)
            ]
            owned_orders = [
                order for order in open_orders
                if self._is_owned_exit_order(order)
            ]
            if any(self._is_exit_protection(r) for r in owned_orders):
                entries = [r for r in owned_orders if not self._is_exit_protection(r)]
                if entries and not self._cancel_owned_open_orders(entries):
                    return False
                if not self._wait_for_position_close(0.0, timeout_sec=1.0):
                    print("🛑 仓位尚未确认清零，保留交易所保护单")
                    return False
                owned_orders = [r for r in owned_orders if self._is_exit_protection(r)]
            if owned_orders and not self._cancel_owned_open_orders(owned_orders):
                print(f"🛑 {prefix}机器人自有挂单未确认撤销，保留运行态")
                self._write_live_snapshot(force=True, include_market=True)
                return False
            if foreign_orders:
                print(
                    f"🛑 {prefix}发现 {len(foreign_orders)} 个外来挂单，"
                    "不执行全撤并保留运行态"
                )
                self._write_live_snapshot(force=True, include_market=True)
                return False
            time.sleep(0.2)
            print(f"ℹ️ {prefix}已请求撤销 {len(open_orders)} 个自有挂单，等待复核（第 {attempt} 轮）")

        if not orders_cleared:
            print(f"🛑 {prefix}挂单未确认清空，保留运行态与订单身份，禁止重置为 IDLE")
            self._write_live_snapshot(force=True, include_market=True)
            return False

        if not self._wait_for_position_close(0.0, timeout_sec=1.0):
            print(f"🛑 {prefix}未连续确认仓位为零，保留运行态等待重试")
            self._write_live_snapshot(force=True, include_market=True)
            return False

        if not disaster_stop.flat_intents_settled(self):
            print("🛑 有结果不明的 Gate 止损委托，保留运行态等待确认")
            return False

        # 记录本轮结束时间/方向，同方向重入冷却用（必须在 _reset_state 之前取 position_side）
        # 首仓挂单未成交即因信号失效撤单时，未产生真实持仓周期，不记破位记忆与重入冷却
        is_unfilled_cancel = (
            '信号失效' in str(reason or '')
            and self._safe_float(getattr(self.state, 'last_known_contracts', 0.0), 0.0) <= 0
            and self._safe_float(getattr(self.state, 'last_fill_price', 0.0), 0.0) <= 0
        )
        if not is_unfilled_cancel:
            self._record_cycle_end()
            if getattr(self, '_last_cycle_exit_price', 0.0) > 0 and self._last_cycle_side == self.state.position_side:
                self._maybe_record_break_memory(self._last_cycle_exit_price)

        self._structure_tp_last_active = False
        if self._reset_state() is False:
            self._write_live_snapshot(force=True, include_market=True)
            return False
        self._write_live_snapshot(force=True, include_market=True)
        return True

    def _snapshot_strategy(self, stream: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        payload = {
            'name': 'Bitget 马丁策略机器人',
            'exchange': getattr(self.exchange, 'name', 'Bitget'),
            'mode': 'sandbox' if self.config.get('sandbox', True) else 'live',
            'symbol': self.symbol,
            'timeframe': self.timeframe,
            'sr_timeframe': self.sr_timeframe,
            'max_layers': self.max_layers,
            'leverage': self.leverage,
            'phase_switch_loss_pct': self.phase_switch_loss_pct,
            'phase_switch_layer': self.phase_switch_layer,
            'trend_follow_enabled': self.trend_follow_enabled,
            'trend_follow_adx_threshold': self.trend_follow_adx_threshold,
            'mean_reversion_adx_max': self.mean_reversion_adx_max,
            'first_order_ratio': self.first_order_ratio,
            'layer_multipliers': self.layer_multipliers,
            'phase1_max_layers': self.phase1_max_layers,
            'phase1_first_order_ratio': self.phase1_first_order_ratio,
            'phase1_layer_multipliers': self.phase1_layer_multipliers,
            'phase1_layer_min_gap_pct': self.phase1_layer_min_gap_pct,
            'phase1_layer_trigger_base_pct': self.phase1_layer_trigger_base_pct,
            'phase2_extra_layers': self.phase2_extra_layers,
            'phase2_layer_multipliers': self.phase2_layer_multipliers,
            'phase2_layer_min_gap_pct': self.phase2_layer_min_gap_pct,
            'phase2_layer_trigger_base_pct': self.phase2_layer_trigger_base_pct,
            'level_offset_pct': self.level_offset_pct,
            'add_layer_base_offset_pct': self.add_layer_base_offset_pct,
            'structure_min_gap_pct': self.structure_min_gap_pct,
            'sr_entry_gate_enabled': self.sr_entry_gate_enabled,
            'sr_gate_zone_atr_multiplier': self.sr_gate_zone_atr_multiplier,
            'sr_gate_breakout_buffer_atr_multiplier': self.sr_gate_breakout_buffer_atr_multiplier,
            'rsi_extreme_entry_filter_enabled': self.rsi_extreme_entry_filter_enabled,
            'rsi_extreme_oversold_block': self.rsi_extreme_oversold_block,
            'rsi_extreme_overbought_block': self.rsi_extreme_overbought_block,
            'waterfall_override_enabled': self.waterfall_override_enabled,
            'waterfall_confirm_bars': self.waterfall_confirm_bars,
            'waterfall_close_pos_threshold': self.waterfall_close_pos_threshold,
            'v_reversal_gate_enabled': self.v_reversal_gate_enabled,
            'v_reversal_lookback_bars': self.v_reversal_lookback_bars,
            'v_reversal_washout_rsi_short': self.v_reversal_washout_rsi_short,
            'v_reversal_washout_rsi_long': self.v_reversal_washout_rsi_long,
            'v_reversal_bounce_atr_multiplier': self.v_reversal_bounce_atr_multiplier,
            'reentry_cooldown_minutes': self.reentry_cooldown_minutes,
            'last_cycle_end_ts': self._last_cycle_end_ts,
            'last_cycle_side': self._last_cycle_side,
            'sr_gate_breakout_confirm_bars': self.sr_gate_breakout_confirm_bars,
            'mr_breakout_gate_enabled': self.mr_breakout_gate_enabled,
            'adx_regime_shift_enabled': self.adx_regime_shift_enabled,
            'adx_regime_shift_rise_block': self.adx_regime_shift_rise_block,
            'adx_regime_shift_lookback_bars': self.adx_regime_shift_lookback_bars,
            'layer_min_gap_pct': self.layer_min_gap_pct,
            'layer_trigger_base_pct': self.layer_trigger_base_pct,
            'protective_stop_enabled': self.protective_stop_enabled,
            'protective_stop_trigger_type': self.protective_stop_trigger_type,
            'protective_stop_profit_lock_ratio': self.protective_stop_profit_lock_ratio,
            'protective_stop_min_profit_pct': self.protective_stop_min_profit_pct,
            'trailing_activation_min_pct': self.trailing_activation_min_pct,
            'trailing_activation_max_pct': self.trailing_activation_max_pct,
            'trailing_drawdown_min_ratio': self.trailing_drawdown_min_ratio,
            'trailing_activation_layer_multipliers': self.trailing_activation_layer_multipliers,
            'trailing_drawdown_layer_multipliers': self.trailing_drawdown_layer_multipliers,
            'structure_tp_enabled': self.structure_tp_enabled,
            'structure_tp_zone_atr_multiplier': self.structure_tp_zone_atr_multiplier,
            'structure_tp_drawdown_multiplier': self.structure_tp_drawdown_multiplier,
            'structure_tp_trail_ratio_floor': self.structure_tp_trail_ratio_floor,
            'drawdown_guard_enabled': getattr(self, 'drawdown_guard_enabled', False),
            'trend_tp_confirmation_sec': (trend_take_profit.WINDOW if getattr(self, 'trend_tp_enabled', False) else 0),
            'transport': (stream or {}).get('transport', 'rest'),
        }
        try:
            market = self._market() or {}
        except Exception:
            market = {}

        precision = market.get('precision') or {}
        limits = market.get('limits') or {}
        if precision:
            payload['price_precision'] = precision.get('price')
            payload['amount_precision'] = precision.get('amount')
        if limits:
            payload['min_amount'] = ((limits.get('amount') or {}).get('min'))
            payload['min_cost'] = ((limits.get('cost') or {}).get('min'))
        return payload

    def _snapshot_account(self) -> Optional[Dict[str, Any]]:
        snapshot = self.get_balance_snapshot()
        if snapshot is None:
            raise RuntimeError('balance unavailable')
        total = self._safe_float(snapshot.get('equity', 0))
        used = self._safe_float(snapshot.get('used', 0))
        return {
            'currency': 'USDT',
            'free': self._safe_float(snapshot.get('free', 0)),
            'used': used,
            'total': total,
            'utilization_pct': (used / total * 100) if total > 0 else 0.0,
            'tradable_margin': self._safe_float(snapshot.get('tradable_margin', 0)),
            'safe_tradable_margin': self._safe_float(snapshot.get('safe_tradable_margin', 0)),
        }

    def _snapshot_position(self, raw: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
        raw = raw or self.get_active_position()
        if not raw:
            return None

        side = str(raw.get('side', '')).lower() or None
        entry_price = self._safe_float(raw.get('entryPrice', 0))
        mark_price = self._safe_float(raw.get('markPrice', 0))
        contracts = self._safe_float(raw.get('contracts', 0))
        notional = contracts * (mark_price or entry_price)
        liquidation = self._safe_float(raw.get('liquidationPrice', 0))
        distance_to_liq_pct = 0.0
        if mark_price and liquidation:
            distance_to_liq_pct = abs(mark_price - liquidation) / mark_price * 100

        return {
            'side': side,
            'contracts': contracts,
            'entry_price': entry_price,
            'mark_price': mark_price,
            'notional': notional,
            'unrealized_pnl': self._safe_float(raw.get('unrealizedPnl', 0)),
            'percentage': self._safe_float(raw.get('percentage', 0)),
            'liquidation_price': liquidation,
            'margin_mode': raw.get('marginMode'),
            'distance_to_liquidation_pct': distance_to_liq_pct,
        }

    def _snapshot_open_orders(self, raw_orders: Optional[List[Dict[str, Any]]] = None) -> List[Dict[str, Any]]:
        rows = raw_orders if raw_orders is not None else self.fetch_open_orders()
        if rows is None:
            raise RuntimeError('open orders unavailable')
        if not rows:
            return []
        normalized = []
        for order in rows:
            normalized.append(
                {
                    'id': order.get('id'),
                    'side': order.get('side'),
                    'type': order.get('type'),
                    'price': self._safe_float(order.get('price', 0)),
                    'amount': self._safe_float(order.get('amount', 0)),
                    'filled': self._safe_float(order.get('filled', 0)),
                    'status': order.get('status'),
                    'reduceOnly': bool(order.get('reduceOnly', False)),
                    'timestamp': int(self._safe_float(order.get('timestamp', 0))),
                }
            )
        return normalized

    def _journal_update(self, operation, *args, **kwargs):
        journal = getattr(self, '_fill_journal', None)
        if journal is None:
            return
        try:
            getattr(journal, operation)(*args, **kwargs)
        except Exception as exc:
            # Telemetry failures must not change the outcome of an accepted order.
            now = time.monotonic()
            if now - getattr(self, '_last_journal_warning', -60.0) >= 60:
                self._last_journal_warning = now
                print(f"⚠️ 成交归因写入失败 ({operation}): {type(exc).__name__}")

    def _snapshot_recent_trades(self) -> List[Dict[str, Any]]:
        raw_trades = self.exchange.fetch_my_trades(self.symbol, limit=60)
        ordered = sorted(raw_trades, key=lambda item: self._safe_float(item.get('timestamp', 0)))
        trades = []
        for trade in ordered:
            fee = trade.get('fee') or {}
            info = trade.get('info') or {}
            trades.append(
                {
                    'id': trade.get('id'),
                    'order_id': trade.get('order'),
                    'timestamp_ms': self._safe_float(trade.get('timestamp', 0)),
                    'timestamp': self._format_timestamp_ms(trade.get('timestamp')),
                    'side': trade.get('side'),
                    'taker_or_maker': trade.get('takerOrMaker'),
                    'price': self._safe_float(trade.get('price', 0)),
                    'amount': self._safe_float(trade.get('amount', 0)),
                    'cost': self._safe_float(trade.get('cost', 0)),
                    'fee': self._safe_float(fee.get('cost', 0)),
                    'fee_currency': fee.get('currency'),
                    'symbol': trade.get('symbol'),
                    'reduce_only': bool(
                        trade.get('reduceOnly')
                        or info.get('reduceOnly')
                        or info.get('is_reduce_only')
                        or info.get('is_close')
                        or abs(self._safe_float(info.get('close_size'), 0.0)) > 0
                    ),
                }
            )
        self._journal_update('capture', trades, ordered)
        return trades

    def _snapshot_ledger(self) -> List[Dict[str, Any]]:
        entries = []
        for entry in self.exchange.fetch_ledger(limit=80):
            normalized = normalize_ledger_entry(entry)
            # Keep direction, raw type/change, IDs and genuinely missing values.
            # Never replace missing balances by 0: that destroys sign evidence.
            normalized['timestamp'] = self._format_timestamp_ms(entry.get('timestamp'))
            entries.append(normalized)
        return entries

    def _snapshot_price_series(self, frame: pd.DataFrame) -> Dict[str, Any]:
        points = []
        for _, row in frame.iterrows():
            points.append(
                {
                    'timestamp': self._format_timestamp_ms(row['timestamp']),
                    'close': self._safe_float(row['close']),
                    'ema_fast': self._safe_float(row['ema_fast']),
                    'ema_slow': self._safe_float(row['ema_slow']),
                    'volume': self._safe_float(row['volume']),
                }
            )
        return {'points': points}

    def _snapshot_market(self) -> Optional[Dict[str, Any]]:
        ticker = self.exchange.fetch_ticker(self.symbol)
        candles = self.fetch_ohlcv_df(limit=max(self.trend_lookback, 140))
        if candles is None:
            raise RuntimeError('market candles unavailable')

        indicators_frame = self.add_indicators(candles)
        latest = indicators_frame.iloc[-1]
        trend, signal = self._infer_signal(latest)
        support_resistance = self._quiet_call(self.find_support_resistance)
        effective_snapshot_side = (
            self.state.position_side
            if self.state.bot_state == 'IN_STRATEGY'
            and self._safe_float(getattr(self.state, 'last_known_contracts', 0.0), 0.0) > 0
            else ''
        )
        context = self._build_risk_context(position_side=effective_snapshot_side, layer=self.state.layer)
        fallback_activate_pct, fallback_trail_ratio = self._fallback_trailing_values_for_layer(self.state.layer)
        activate_pct = context['activate_pct'] if context else fallback_activate_pct
        trail_ratio = context['trail_ratio'] if context else fallback_trail_ratio
        active_trail_ratio = self._safe_float(self.state.active_trailing_drawdown_ratio, 0.0)
        if self.state.activated and active_trail_ratio > 0:
            trail_ratio = min(trail_ratio, active_trail_ratio)
        return {
            'ticker': {
                'last': self._safe_float(ticker.get('last', 0)),
                'bid': self._safe_float(ticker.get('bid', 0)),
                'ask': self._safe_float(ticker.get('ask', 0)),
                'high': self._safe_float(ticker.get('high', 0)),
                'low': self._safe_float(ticker.get('low', 0)),
                'change_pct': self._safe_float(ticker.get('percentage', 0)),
                'base_volume': self._safe_float(ticker.get('baseVolume', 0)),
                'quote_volume': self._safe_float(ticker.get('quoteVolume', 0)),
            },
            'indicators': {
                'price': self._safe_float(latest['close']),
                'ema_fast': self._safe_float(latest['ema_fast']),
                'ema_slow': self._safe_float(latest['ema_slow']),
                'rsi': self._safe_float(latest['rsi']),
                'adx': self._safe_float(latest['adx']),
                'atr': self._safe_float(latest['atr']),
                'trend': trend,
                'signal': signal,
                'dynamic_tp_activate_pct': activate_pct * 100,
                'dynamic_tp_trail_ratio': trail_ratio * 100,
                'dynamic_tp_layer': max(int(self.state.layer), 1),
            },
            'support_resistance': support_resistance
            or {'current_price': self._safe_float(latest['close']), 'support': [], 'resistance': []},
            'sr_entry_gate': self._quiet_call(
                lambda: self._sr_entry_gate_check(
                    str(signal or '').lower(),
                    {'market_state': trend, 'signal': signal},
                    support_resistance,
                    simulate=True,
                )
            ) or {
                'enabled': self.sr_entry_gate_enabled,
                'blocked': False,
                'reason': '快照评估不可用',
            },
            'ema_stretch_gate': self._quiet_call(
                lambda: self._ema_stretch_gate_check(
                    str(signal or '').lower(),
                    {
                        'market_state': trend,
                        'signal': signal,
                        'price': self._safe_float(latest['close']),
                        'ema_fast': self._safe_float(latest['ema_fast']),
                        'atr': self._safe_float(latest['atr']),
                    },
                )
            ) or {
                'enabled': bool(getattr(self, 'ema_stretch_gate_enabled', True)),
                'blocked': False,
                'reason': '快照评估不可用',
            },
            'break_memory_gate': self._quiet_call(
                lambda: self._break_memory_gate_check(
                    str(signal or '').lower(),
                    {'market_state': trend, 'signal': signal},
                    support_resistance,
                    simulate=True,
                )
            ) or {
                'enabled': bool(getattr(self, 'break_memory_enabled', True)),
                'blocked': False,
                'reason': '快照评估不可用',
            },
            'structure_tp': (context or {}).get('structure_tp') or {
                'enabled': bool(getattr(self, 'structure_tp_enabled', False)),
                'active': False,
                'reason': '暂无风险上下文',
            },
            'wick_prearm': {
                'enabled': bool(getattr(self, 'wick_prearm_enabled', False)),
                'active': bool(getattr(self.state, 'wick_prearm_active', False)),
                'price': self._safe_float(getattr(self.state, 'wick_prearm_price', 0.0), 0.0),
                'contracts': self._safe_float(getattr(self.state, 'wick_prearm_contracts', 0.0), 0.0),
                'trigger_type': str(getattr(self, 'wick_prearm_trigger_type', 'last_price')),
                'order_id': str(getattr(self.state, 'wick_prearm_order_id', '') or ''),
                'reason': (
                    '已激活，交给移动止盈+保护单'
                    if getattr(self.state, 'activated', False)
                    else (f"挂于 {self._safe_float(getattr(self.state, 'wick_prearm_price', 0.0), 0.0):.2f}" if getattr(self.state, 'wick_prearm_active', False) else '未部署')
                ),
            },
            'price_series': self._snapshot_price_series(indicators_frame.tail(72)),
        }

    def _get_live_section(
        self,
        key: str,
        builder,
        ttl: float,
        warnings: List[str],
        force: bool = False,
        default: Any = None,
    ) -> Any:
        now = time.time()
        section_key = f'{key}_section'
        ts_key = f'{key}_at'
        has_cache = section_key in self._live_snapshot_cache
        if has_cache and not force and (now - self._live_snapshot_cache.get(ts_key, 0.0)) < ttl:
            return self._live_snapshot_cache.get(section_key)

        try:
            value = builder()
        except Exception as exc:
            warnings.append(f'{key}: {exc}')
            return self._live_snapshot_cache.get(section_key, default)

        if value is None and default is not None:
            value = default
        self._live_snapshot_cache[section_key] = value
        self._live_snapshot_cache[ts_key] = now
        return value

    def _build_live_snapshot(self, force: bool = False, include_market: bool = False) -> Dict[str, Any]:
        warnings: List[str] = []
        stream = self._get_live_section(
            'stream',
            lambda: self.exchange.ws_status() if hasattr(self.exchange, 'ws_status') else {'enabled': False, 'transport': 'rest'},
            ttl=1.0,
            warnings=warnings,
            force=force,
            default={'enabled': False, 'transport': 'rest'},
        )
        strategy = self._snapshot_strategy(stream)
        account = self._get_live_section('account', self._snapshot_account, ttl=2.0, warnings=warnings, force=force, default={})
        position = self._get_live_section('position', self._snapshot_position, ttl=1.0, warnings=warnings, force=force, default=None)
        open_orders = self._get_live_section(
            'open_orders',
            self._snapshot_open_orders,
            ttl=2.0,
            warnings=warnings,
            force=force,
            default=[],
        )
        recent_trades = self._get_live_section(
            'recent_trades',
            self._snapshot_recent_trades,
            ttl=self.local_snapshot_trade_interval,
            warnings=warnings,
            force=False,
            default=[],
        )
        ledger = self._get_live_section(
            'ledger',
            self._snapshot_ledger,
            ttl=self.local_snapshot_ledger_interval,
            warnings=warnings,
            force=False,
            default=[],
        )
        market = self._get_live_section(
            'market',
            self._snapshot_market,
            ttl=self.local_snapshot_market_interval,
            warnings=warnings,
            force=force or include_market,
            default={},
        )

        with self.state_lock:
            runtime = asdict(self.state)

        return {
            'timestamp': self._now_str(),
            'source': 'martin-bot',
            'warnings': warnings,
            'strategy': strategy,
            'runtime': runtime,
            'stream': stream,
            'account': account,
            'position': position,
            'open_orders': open_orders,
            'recent_trades': recent_trades,
            'ledger': ledger,
            'market': market,
        }

    def _write_live_snapshot(self, force: bool = False, include_market: bool = False) -> bool:
        if not self.local_snapshot_enabled:
            return False

        now = time.time()
        if not force and (now - self._last_live_snapshot_at) < self.local_snapshot_interval:
            return False

        with self.snapshot_lock:
            now = time.time()
            if not force and (now - self._last_live_snapshot_at) < self.local_snapshot_interval:
                return False
            snapshot = self._build_live_snapshot(force=force, include_market=include_market)
            self._save_json(self.live_snapshot_file, snapshot)
            self._last_live_snapshot_at = now
            return True

    # =========================================================
    # 账户 / 仓位 / 订单
    # =========================================================
    def setup_account(self):
        try:
            print("--- 设置账户参数 ---")
            self.exchange.set_leverage(self.leverage, self.symbol)
            print(f"✅ 杠杆: {self.leverage}X")
        except Exception as e:
            if "leverage not change" not in str(e).lower():
                raise RuntimeError(f"Leverage setup failed; trading is blocked: {e}") from e
                print(f"⚠️ 设置杠杆失败: {e}")

    def get_wallet_balance(self) -> Optional[float]:
        snapshot = self.get_balance_snapshot()
        if snapshot is None:
            return None
        return snapshot.get('equity')

    def get_balance_snapshot(self) -> Optional[Dict[str, float]]:
        try:
            balance = self.exchange.fetch_balance({'type': 'swap'})
            usdt = balance.get('USDT', {})
            info_rows = balance.get('info') or []
            info = {}
            if isinstance(info_rows, list):
                for row in info_rows:
                    if isinstance(row, dict) and str(row.get('marginCoin', '')).upper() == 'USDT':
                        info = row
                        break
                if not info and info_rows and isinstance(info_rows[0], dict):
                    info = info_rows[0]

            equity = self._safe_float(usdt.get('total', 0))
            free = self._safe_float(usdt.get('free', 0))
            used = self._safe_float(usdt.get('used', 0))

            candidates = [
                self._safe_float(info.get('crossedMaxAvailable', 0)),
                self._safe_float(info.get('isolatedMaxAvailable', 0)),
                self._safe_float(info.get('unionAvailable', 0)),
                free,
            ]
            positive_candidates = [value for value in candidates if value > 0]
            tradable_margin = min(positive_candidates) if positive_candidates else max(free, equity, 0.0)
            safe_tradable_margin = tradable_margin * self.order_margin_safety_ratio

            return {
                'equity': equity,
                'free': free,
                'used': used,
                'tradable_margin': tradable_margin,
                'safe_tradable_margin': safe_tradable_margin,
            }
        except Exception as e:
            print(f"❌ 获取余额失败: {e}")
            return None

    def _is_insufficient_balance_error(self, error: Exception) -> bool:
        import ccxt
        if isinstance(error, ccxt.BaseError):
            return insufficient_funds_rejection(error)
        message = str(error).lower()
        keywords = [
            "insufficient",
            "available balance",
            "余额不足",
            "超出账户余额",
            "订单金额超出账户余额",
        ]
        return any(token in message for token in keywords)

    def _calculate_order_margin(self, desired_margin: float, balance_snapshot: Dict[str, float], label: str) -> float:
        safe_margin = self._safe_float(balance_snapshot.get('safe_tradable_margin', 0))
        if safe_margin <= 0:
            return 0.0
        order_margin = min(desired_margin, safe_margin)
        if order_margin < desired_margin:
            print(
                f"⚠️ {label} 目标保证金 {desired_margin:.2f} USDT 超过当前可新增保证金 "
                f"{safe_margin:.2f} USDT，已自动缩到 {order_margin:.2f} USDT"
            )
        return order_margin

    def _calculate_retry_amount(self, current_amount: float, entry_price: float) -> float:
        balance_snapshot = self.get_balance_snapshot()
        if balance_snapshot is None or entry_price <= 0:
            return 0.0

        safe_margin = self._safe_float(balance_snapshot.get('safe_tradable_margin', 0))
        if safe_margin <= 0:
            return 0.0

        margin_limited_amount = (safe_margin * self.leverage) / entry_price
        shrink_amount = current_amount * self.insufficient_balance_shrink_ratio
        retry_amount = min(margin_limited_amount, shrink_amount)
        retry_amount = self._normalize_amount(retry_amount)
        if retry_amount >= current_amount:
            retry_amount = self._normalize_amount(current_amount * self.insufficient_balance_shrink_ratio)
        return retry_amount

    def _new_client_order_id(self) -> str:
        # Gate clientOrderId/text 最多 28 个字符；t- 前缀同时符合 Gate 的自定义
        # text 约定。总长度 27，Bitget clientOid 也可直接接受。
        return f"t-martin-{uuid.uuid4().hex[:18]}"

    def _create_order_idempotent(
        self,
        order_type: str,
        side: str,
        amount: float,
        price: Optional[float] = None,
        params: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        order_params = dict(params or {})
        client_oid = str(
            order_params.get('clientOrderId')
            or order_params.get('clientOid')
            or self._new_client_order_id()
        )
        if not order_params.get('clientOrderId') and not order_params.get('clientOid'):
            order_params['clientOrderId'] = client_oid
        response = self.exchange.create_order(
            self.symbol,
            order_type,
            side,
            amount,
            price,
            order_params,
        )
        normalized = dict(response) if isinstance(response, dict) else {'raw': response}
        normalized.setdefault('clientOrderId', client_oid)
        normalized.setdefault('amount', amount)
        if order_params.get('reduceOnly') and getattr(self, '_active_exit_reason', None):
            self._journal_update('order', normalized, 'exit', self._active_exit_reason, client_oid)
        return normalized

    def _create_trigger_order_idempotent(
        self,
        side: str,
        amount: float,
        trigger_price: float,
        *,
        price: Optional[float],
        trigger_type: str,
        order_type: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        order_params = dict(params or {})
        client_oid = str(
            order_params.get('clientOrderId')
            or order_params.get('clientOid')
            or self._new_client_order_id()
        )
        if not order_params.get('clientOrderId') and not order_params.get('clientOid'):
            order_params['clientOrderId'] = client_oid
        response = self.exchange.create_trigger_order(
            self.symbol,
            side,
            amount,
            trigger_price,
            price=price,
            trigger_type=trigger_type,
            order_type=order_type,
            params=order_params,
        )
        normalized = dict(response) if isinstance(response, dict) else {'raw': response}
        normalized.setdefault('clientOrderId', client_oid)
        normalized.setdefault('amount', amount)
        return normalized

    def _submit_entry_order(
        self,
        order_side: str,
        amount: float,
        entry_price: float,
        label: str,
        order_type: str = 'limit',
        intent_layer: Optional[int] = None,
        intent_equity: float = 0.0,
        breakout_anchor: Optional[dict] = None,
        maker_guard: Optional[dict] = None,
    ) -> Optional[Dict[str, Any]]:
        with self.action_lock:
            if self._exit_in_progress.is_set():
                print(f"⚠️ {label} 下单前检测到平仓流程进行中，跳过本次挂单")
                return None
            create_price = entry_price if order_type == 'limit' else None

            def submit(size):
                if intent_layer is None:
                    return self._create_order_idempotent(order_type, order_side, size, create_price)
                return self._send_planned_entry(
                    intent_layer, order_side, size, create_price or 0.0, intent_equity,
                    lambda oid: self._create_order_idempotent(
                        order_type, order_side, size, create_price, {'clientOrderId': oid}
                    ),
                    breakout_anchor=breakout_anchor, maker_guard=maker_guard,
                )

            try:
                return submit(amount)
            except Exception as e:
                if order_type == 'limit' and self._is_insufficient_balance_error(e):
                    retry_amount = self._calculate_retry_amount(amount, entry_price)
                    if retry_amount > 0 and retry_amount < amount:
                        if intent_layer and intent_layer > 1 and self._breakout_add_blocked(
                            {'side': 'long' if order_side == 'buy' else 'short'}
                        ):
                            return None
                        print(
                            f"⚠️ {label} 下单时可用保证金不足，自动缩量重试: "
                            f"{amount:.6f} -> {retry_amount:.6f}"
                        )
                        return submit(retry_amount)
                raise

    def _has_pending_entry_order(
        self,
        side: str,
        open_orders: Optional[List[Dict[str, Any]]] = None,
    ) -> bool:
        rows = open_orders if open_orders is not None else self.fetch_open_orders()
        if rows is None:
            return True
        target_side = side.lower()
        for order in rows:
            if order.get('reduceOnly', False):
                continue
            if str(order.get('side', '')).lower() == target_side:
                return True
        state_obj = getattr(self, 'state', None)
        if state_obj is not None and str(getattr(state_obj, 'bot_state', 'IDLE') or 'IDLE') == 'IDLE':
            pending_id = str(
                getattr(state_obj, 'pending_entry_order_id', '')
                or getattr(state_obj, 'pending_entry_client_oid', '')
                or getattr(state_obj, 'unresolved_fill_order_id', '')
                or ''
            ).strip()
            if pending_id:
                return True
        return False

    def _fetch_active_position(self, suppress_error: bool = False) -> Tuple[bool, Optional[Dict[str, Any]]]:
        try:
            positions = self.exchange.fetch_positions([self.symbol])
            self._clear_state_sync_required()
            for pos in positions:
                contracts = self._safe_float(pos.get('contracts', 0))
                if contracts > 0:
                    return True, pos
            return True, None
        except Exception as e:
            self._mark_state_sync_required(f"持仓查询失败: {e}")
            if not suppress_error:
                print(f"❌ 获取持仓失败: {e}")
            return False, None

    # Sentinel value to distinguish API errors from genuine "no position"
    _POSITION_API_ERROR = {"__api_error__": True}

    def get_active_position(self) -> Optional[Dict[str, Any]]:
        """Return position dict if active, None if no position, _POSITION_API_ERROR if API call failed."""
        ok, position = self._fetch_active_position()
        if not ok:
            return self._POSITION_API_ERROR
        return position

    def fetch_open_orders(self) -> Optional[List[Dict[str, Any]]]:
        try:
            return self.exchange.fetch_open_orders(self.symbol)
        except Exception as e:
            self._mark_state_sync_required(f"挂单查询失败: {e}")
            print(f"⚠️ 获取挂单失败: {e}")
            return None

    def _wrong_direction_entry_orders(
        self,
        position_side: Optional[str],
        open_orders: Optional[List[Dict[str, Any]]] = None,
    ) -> List[Dict[str, Any]]:
        side = str(position_side or '').lower()
        if side not in {'long', 'short'}:
            return []
        rows = open_orders if open_orders is not None else self.fetch_open_orders()
        if not rows:
            return []
        wrong_side = 'sell' if side == 'long' else 'buy'
        return [
            order for order in rows
            if not order.get('reduceOnly', False)
            and str(order.get('side', '')).lower() == wrong_side
            and self._is_owned_entry_order(order)
        ]

    def _cancel_wrong_direction_entry_orders(
        self,
        position_side: Optional[str],
        open_orders: Optional[List[Dict[str, Any]]] = None,
        reason: str = "",
    ) -> bool:
        wrong_orders = self._wrong_direction_entry_orders(position_side, open_orders=open_orders)
        if not wrong_orders:
            return True
        reason_prefix = f"{reason}: " if reason else ""
        print(
            f"⚠️ {reason_prefix}检测到 {len(wrong_orders)} 个与真实持仓方向冲突的加仓挂单，准备撤销"
        )
        if not self._cancel_entry_orders(wrong_orders):
            print(f"⚠️ {reason_prefix}撤销错误方向挂单失败")
            return False
        print(f"✅ {reason_prefix}已撤销错误方向挂单")
        return True

    def _prepare_position_side_change(
        self,
        previous_side: str,
        exchange_side: str,
        open_orders: List[Dict[str, Any]],
        reason: str = "",
    ) -> bool:
        """Quarantine a direction change until every old entry order is terminal.

        The old runtime identity must remain intact while cancellation is uncertain.
        Otherwise a still-live long add order can later reduce or reverse a newly
        observed short position (and vice versa) without the bot being able to track it.
        """
        reason_prefix = f"{reason}: " if reason else ""
        if not self._cancel_wrong_direction_entry_orders(
            exchange_side,
            open_orders=open_orders,
            reason=reason or "方向切换",
        ):
            self._mark_state_sync_required("方向切换时旧加仓挂单未确认撤销")
            print(
                f"🛑 {reason_prefix}旧方向加仓挂单尚未确认撤销，"
                "保留原订单身份并暂停策略同步"
            )
            return False

        tracked_order_id = str(
            self.state.pending_entry_order_id
            or self.state.unresolved_fill_order_id
            or ''
        ).strip()
        tracked_client_oid = str(self.state.pending_entry_client_oid or '').strip()
        if not tracked_order_id and not tracked_client_oid:
            return True

        resolution = self._resolve_missing_pending_entry_order(
            {'side': previous_side}
        )
        if resolution in {'canceled_zero_fill', 'known_terminal'}:
            self._clear_pending_entry_tracking(
                reset_pending_layer=False,
                clear_unresolved_order_id=tracked_order_id,
            )
            return True

        self._mark_state_sync_required(
            f"方向切换时旧订单终态不明确: {resolution}"
        )
        print(
            f"🛑 {reason_prefix}检测到持仓方向 {previous_side} -> {exchange_side}，"
            f"但旧订单 {tracked_order_id or tracked_client_oid} 的终态为 "
            f"{resolution}；保留身份并暂停，禁止丢单后继续加仓"
        )
        return False

    def _force_sync_position_side(
        self,
        position: Optional[Dict[str, Any]],
        reason: str = "",
        sync_contracts: bool = True,
    ) -> bool:
        if not position:
            return True

        exchange_side = str(position.get('side', '')).lower()
        if exchange_side not in {'long', 'short'}:
            return True

        changed = False
        with self.state_lock:
            if self.state.position_side != exchange_side:
                print(
                    f"⚠️ {reason or '持仓同步'}: runtime.position_side={self.state.position_side}, "
                    f"exchange.position_side={exchange_side}，已以交易所为准修正"
                )
                self.state.position_side = exchange_side
                self.state.cycle_first_order_id = ''
                self.state.cycle_first_client_oid = ''
                self.state.cycle_breakout_anchor = None
                self.state.cycle_maker_guard = None
                # 方向变化代表旧策略周期身份已失效。旧 layer/pending_layer 绝不能
                # 带入新方向，否则会用旧方向的待成交层级错误晋层。
                self.state.layer = 0
                self.state.pending_layer = 0
                self.state.phase = 'PHASE1'
                self.state.last_phase = 'PHASE1'
                self.state.phase2_start_layer = 0
                self.state.initial_balance = 0.0
                self.state.best_profit_pct = 0.0
                self.state.trailing_peak_profit_pct = None
                self.state.active_trailing_drawdown_ratio = 0.0
                self.state.activated = False
                self.state.last_known_contracts = 0.0
                self.state.last_fill_price = 0.0
                self.state.last_fill_time = ''
                self.state.last_fill_order_id = ''
                self.state.last_fill_amount = 0.0
                self.state.last_fill_price_source = ''
                self.state.unresolved_fill_order_id = ''
                self.state.unresolved_fill_accounted_amount = 0.0
                self.state.pending_entry_price = 0.0
                self.state.pending_entry_amount = 0.0
                self.state.pending_entry_order_id = ''
                self.state.pending_entry_client_oid = ''
                self.state.zero_fill_canceled_entry_order_id = ''
                changed = True
            contracts = self._safe_float(position.get('contracts', 0))
            entry_price = self._safe_float(position.get('entryPrice', 0))
            if sync_contracts and abs(self.state.last_known_contracts - contracts) > 1e-9:
                self.state.last_known_contracts = contracts
                changed = True
            if entry_price > 0 and abs(self.state.entry_price - entry_price) > 1e-9:
                self.state.entry_price = entry_price
                changed = True
            if self.state.bot_state != "IN_STRATEGY":
                self.state.bot_state = "IN_STRATEGY"
                changed = True

        if changed:
            self._save_runtime_state()
        return changed

    def enforce_exchange_position_sync(
        self,
        reason: str = "",
        sync_contracts: bool = True,
    ) -> Tuple[bool, Optional[Dict[str, Any]]]:
        ok, position = self._fetch_active_position()
        if not ok:
            print("⚠️ 无法确认真实持仓，保持当前运行态，下一轮再同步")
            self._write_live_snapshot(force=True, include_market=False)
            return False, None

        if position:
            exchange_side = str(position.get('side', '')).lower()
            previous_side = str(self.state.position_side or '').lower()
            side_changed = (
                previous_side in {'long', 'short'}
                and exchange_side in {'long', 'short'}
                and previous_side != exchange_side
            )
            open_orders = self.fetch_open_orders()
            if open_orders is None:
                if side_changed:
                    self._mark_state_sync_required(
                        "方向切换时无法确认旧加仓挂单列表"
                    )
                    print(
                        "🛑 检测到持仓方向变化，但挂单查询失败；"
                        "保留旧订单身份并暂停本轮"
                    )
                    return False, position
            elif side_changed:
                if not self._prepare_position_side_change(
                    previous_side,
                    exchange_side,
                    open_orders=open_orders,
                    reason=reason or "方向校准",
                ):
                    return False, position
            elif not self._cancel_wrong_direction_entry_orders(
                exchange_side,
                open_orders=open_orders,
                reason=reason or "方向校准",
            ):
                self._mark_state_sync_required("错误方向挂单未确认撤销")
                return False, position
        self._force_sync_position_side(
            position,
            reason=reason or "主循环校准",
            sync_contracts=sync_contracts,
        )
        return True, position

    def cancel_all_orders(self):
        with self.action_lock:
            try:
                self.exchange.cancel_all_orders(self.symbol)
                print("✅ 已取消所有挂单")
                return True
            except Exception as e:
                if "not exist" not in str(e).lower():
                    print(f"⚠️ 取消挂单失败: {e}")
                return False

    def close_position(self, position, prefer_maker: bool = False):
        """限价平仓，防止插针滑点。非紧急出场支持一档 Post-Only Maker 优先挂单，超时回退 Taker 限价+市价补单。"""
        with self.action_lock:
            try:
                contracts = self._safe_float(position.get('contracts', 0))
                if contracts <= 0:
                    return False

                contracts = self._normalize_amount(contracts)
                if contracts <= 0:
                    print("⚠️ 平仓数量低于最小下单量，跳过")
                    return False

                side = str(position.get('side', '')).lower()
                close_side = 'sell' if side == 'long' else 'buy'

                # 获取当前价格
                current_price = self._live_price_from_ws(position, allow_rest=True)
                if current_price <= 0:
                    print("⚠️ 无法获取当前价格，回退到市价平仓")
                    response = self._create_order_idempotent(
                        'market', close_side, contracts, None,
                        {'reduceOnly': True}
                    )
                    print("✅ 市价平仓完成（回退）")
                    return response

                quote_started = time.monotonic()
                ticker = self.exchange.fetch_ticker(self.symbol) or {}
                fee_quote = ticker
                if prefer_maker and bool(getattr(self, 'exit_maker_first_enabled', True)):
                    bid_px = self._safe_float(ticker.get('bid', 0), 0.0)
                    ask_px = self._safe_float(ticker.get('ask', 0), 0.0)
                    step = self._price_step()
                    tick_gap = step if step > 0 else max(current_price * 0.0001, 0.1)
                    if close_side == 'buy':
                        passive_live = max(current_price - tick_gap, tick_gap)
                        maker_price = min(bid_px, passive_live) if bid_px > 0 else passive_live
                        if ask_px > 0 and maker_price >= ask_px:
                            maker_price = max(ask_px - tick_gap, tick_gap)
                    else:
                        passive_live = current_price + tick_gap
                        maker_price = max(ask_px, passive_live) if ask_px > 0 else passive_live
                        if bid_px > 0 and maker_price <= bid_px:
                            maker_price = bid_px + tick_gap
                    maker_price = self._price_to_precision(maker_price)
                    maker_wait = min(
                        max(self._safe_float(getattr(self, 'exit_maker_wait_seconds', 3.5), 3.5), 0.2),
                        10.0,
                    )
                    if maker_price > 0:
                        try:
                            print(
                                f"\n--- Maker优先平仓 {contracts} | 当前价={current_price:.2f} "
                                f"| PostOnly限价={maker_price:.2f} (等待{maker_wait:.1f}s) ---"
                            )
                            maker_resp = self._create_order_idempotent(
                                'limit',
                                close_side,
                                contracts,
                                maker_price,
                                {'reduceOnly': True, 'postOnly': True},
                            )
                            maker_oid = maker_resp.get('id') if maker_resp else None
                            if maker_oid:
                                maker_ok, maker_rem = self._resolve_limit_close_remainder(
                                    maker_oid,
                                    contracts,
                                    timeout_sec=maker_wait,
                                )
                                if not maker_ok:
                                    print("🛑 Maker 平仓单终态不明确，不盲目追加平仓单")
                                    return maker_resp
                                if maker_rem <= 0:
                                    print("✅ Maker 优先平仓已全部成交，省去 Taker 手续费")
                                    return maker_resp
                                contracts = maker_rem
                                print(f"ℹ️ Maker 平仓未完全成交，剩余 {contracts} 回退 Taker 限价平仓")
                        except Exception as maker_exc:
                            print(f"ℹ️ Maker Post-Only 挂单未接受({maker_exc})，直接回退 Taker 限价平仓")
                        quote_started = time.monotonic()
                        try:
                            fee_quote = self.exchange.fetch_ticker(self.symbol) or {}
                        except Exception:
                            fee_quote = {}
                        ticker = fee_quote or ticker

                # 滑点保护：做空买入平仓用 ask 方向偏移，做多卖出平仓用 bid 方向偏移
                slippage_pct = self._safe_float(
                    self.config.get('close_slippage_pct', 0.001), 0.001
                )
                if close_side == 'buy':
                    # 做空平仓：用 ask 价格 + 滑点，确保能成交
                    base_price = self._safe_float(ticker.get('ask', current_price), current_price)
                    limit_price = base_price * (1 + slippage_pct)
                else:
                    # 做多平仓：用 bid 价格 - 滑点，确保能成交
                    base_price = self._safe_float(ticker.get('bid', current_price), current_price)
                    limit_price = base_price * (1 - slippage_pct)

                if time.monotonic() - quote_started <= 5.0:
                    bounded_price = trailing_limit(self, position, fee_quote, limit_price)
                    if bounded_price != limit_price:
                        print(f"普通回撤平仓：费后保本限价 {bounded_price}，滑点限价 {limit_price:.2f}")
                        limit_price = bounded_price
                print(f"\n--- 限价平仓 {contracts} | 当前价={current_price:.2f} | 限价={limit_price:.2f} | 滑点={slippage_pct*100:.2f}% ---")
                response = self._create_order_idempotent(
                    'limit',
                    close_side,
                    contracts,
                    limit_price,
                    {'reduceOnly': True}
                )
                order_id = response.get('id') if response else None
                print(f"✅ 限价平仓单已挂出 (orderId={order_id})")

                safe_to_supplement, remaining = self._resolve_limit_close_remainder(
                    order_id,
                    contracts,
                    timeout_sec=5.0,
                )
                if not safe_to_supplement:
                    print("🛑 限价平仓终态不明确，不盲目追加市价单")
                    return response
                if remaining > 0:
                    latest_position = self.get_active_position()
                    if latest_position is self._POSITION_API_ERROR:
                        print("🛑 无法复核市价补单前仓位，不盲目追加")
                        return response
                    live_remaining = self._safe_float(
                        (latest_position or {}).get('contracts', 0.0),
                        0.0,
                    )
                    supplement = self._normalize_amount(min(remaining, live_remaining))
                    if supplement > 0:
                        response = self._create_order_idempotent(
                            'market', close_side, supplement, None,
                            {'reduceOnly': True}
                        )
                        print(f"✅ 市价补单完成: {supplement}")
                else:
                    print("✅ 限价平仓已完成，无需市价补单")
                return response
            except Exception as e:
                print(f"❌ 平仓失败: {e}")
                return None

    def _wait_for_order_terminal(
        self,
        order_id: str,
        timeout_sec: float = 5.0,
    ) -> Optional[Dict[str, Any]]:
        if not order_id:
            return None
        deadline = time.time() + timeout_sec
        latest: Optional[Dict[str, Any]] = None
        while time.time() < deadline:
            try:
                latest = self.exchange.fetch_order(order_id, self.symbol) or {}
                status = str(latest.get('status', '')).lower()
                if status in {
                    'closed', 'filled', 'canceled', 'cancelled', 'expired', 'rejected'
                }:
                    return latest
            except Exception:
                pass
            time.sleep(0.3)
        return latest

    def _wait_for_order_fill(self, order_id: str, timeout_sec: float = 5.0) -> bool:
        """Backward-compatible full-fill check."""
        order = self._wait_for_order_terminal(order_id, timeout_sec=timeout_sec)
        return str((order or {}).get('status') or '').lower() in {'closed', 'filled'}

    def _resolve_limit_close_remainder(
        self,
        order_id: str,
        requested_amount: float,
        timeout_sec: float = 5.0,
    ) -> Tuple[bool, float]:
        """Confirm a limit close terminal state and return its safe market remainder."""
        if not order_id:
            return False, 0.0
        requested = max(self._safe_float(requested_amount, 0.0), 0.0)
        snapshot = self._wait_for_order_terminal(order_id, timeout_sec=timeout_sec)
        observed_filled = self._safe_float((snapshot or {}).get('filled', 0.0), 0.0)
        status = str((snapshot or {}).get('status') or '').lower()
        if status in {'closed', 'filled'}:
            return True, 0.0

        if status not in {'canceled', 'cancelled', 'expired', 'rejected'}:
            try:
                self.exchange.cancel_order(order_id, self.symbol)
            except Exception as exc:
                print(f"⚠️ 限价减仓单 {order_id} 撤单响应不确定，继续查询终态: {exc}")
            final_snapshot = self._wait_for_order_terminal(order_id, timeout_sec=2.0)
            if final_snapshot:
                observed_filled = max(
                    observed_filled,
                    self._safe_float(final_snapshot.get('filled', 0.0), 0.0),
                )
                snapshot = final_snapshot
                status = str(final_snapshot.get('status') or '').lower()

        if status in {'closed', 'filled'}:
            return True, 0.0
        if status not in {'canceled', 'cancelled', 'expired', 'rejected'}:
            return False, 0.0

        observed_filled = min(max(observed_filled, 0.0), requested)
        remaining = self._normalize_amount(max(requested - observed_filled, 0.0))
        return True, remaining

    def _wait_for_position_close(self, _expected_contracts: float, timeout_sec: float = 3.0) -> bool:
        deadline = time.time() + max(timeout_sec, 0.5)
        empty_confirmations = 0
        while time.time() < deadline:
            latest = self.get_active_position()
            if latest is self._POSITION_API_ERROR:
                empty_confirmations = 0
                time.sleep(0.2)
                continue
            if not latest:
                empty_confirmations += 1
                if empty_confirmations >= 2:
                    return True
                time.sleep(0.2)
                continue
            remaining = self._safe_float(latest.get('contracts', 0.0), 0.0)
            if remaining <= 0:
                empty_confirmations += 1
                if empty_confirmations >= 2:
                    return True
            else:
                empty_confirmations = 0
            time.sleep(0.2)
        return False

    def _execute_exit_pipeline(
        self,
        reason: str,
        position: Optional[Dict[str, Any]] = None,
        prefer_maker: Optional[bool] = None,
    ) -> bool:
        if self._exit_in_progress.is_set():
            return False

        with self.action_lock:
            if self._exit_in_progress.is_set():
                return False

            self._exit_in_progress.set()
            self._active_exit_reason = reason
            try:
                pending_maker = bool(getattr(self, '_pending_exit_prefer_maker', False))
                self._pending_exit_prefer_maker = False
                use_maker_first = (
                    bool(prefer_maker)
                    if prefer_maker is not None
                    else (pending_maker or ('超时保本撤退' in str(reason or '')))
                )
                print(f"🎯 {reason}")
                # Existing exchange stops stay live until the residual position is confirmed flat.
                open_orders = self.fetch_open_orders()
                if open_orders is None:
                    print("🛑 平仓前无法读取挂单，拒绝全撤并进入隔离")
                    self._write_live_snapshot(force=True, include_market=True)
                    return False
                owned_orders = [
                    order for order in open_orders
                    if self._is_owned_exit_order(order) and not self._is_exit_protection(order)
                ]
                foreign_orders = [
                    order for order in open_orders
                    if not self._is_owned_exit_order(order)
                ]
                if owned_orders and not self._cancel_owned_open_orders(owned_orders):
                    print("🛑 机器人自有挂单未确认撤销，拒绝继续平仓并进入隔离")
                    self._write_live_snapshot(force=True, include_market=True)
                    return False
                if foreign_orders:
                    print(
                        "🛑 平仓前发现外来挂单，保留其原状并进入隔离，"
                        "不执行全撤回退"
                    )
                    self._write_live_snapshot(force=True, include_market=True)
                    return False

                # 必须在拿到 action_lock 且完成撤单后重取仓位。调用方传入的快照
                # 可能在等待锁期间因加仓成交而过期。
                latest_position = self.get_active_position()
                if latest_position is self._POSITION_API_ERROR:
                    live_position = (
                        position
                        if position and position is not self._POSITION_API_ERROR
                        else None
                    )
                    if live_position:
                        print("⚠️ 平仓前实时仓位查询失败，暂按调用方快照下单；不会据此确认全平")
                    else:
                        print("🛑 平仓前无法获取任何可信仓位快照，本次不清除运行态")
                        return False
                else:
                    live_position = latest_position

                if reason == drawdown_guard.EARLY_EXIT and (
                        self.state.pending_entry_order_id or self.state.pending_entry_client_oid):
                    # PHASE1 不再提前撤第2层补仓单：此处已撤单，先证明零成交、清理跟踪，再严格复核后平仓。
                    if not drawdown_guard.same_position(self, latest_position):
                        print("⏸ 首仓破位止损：撤补仓单后仓位已变化，放弃本次止损")
                        return False
                    outcome = self._resolve_missing_pending_entry_order(latest_position)
                    if outcome not in {'canceled_zero_fill', 'known_terminal'}:
                        print(f"⏸ 首仓破位止损：补仓单撤销结果待确认({outcome})，暂缓平仓")
                        return False
                    self._clear_pending_entry_tracking(
                        clear_unresolved_order_id=self.state.pending_entry_order_id or self.state.unresolved_fill_order_id,
                    )
                if reason == drawdown_guard.EARLY_EXIT and not drawdown_guard.early_valid(self, latest_position):
                    print("⏸ 首仓破位止损复核未通过，等待新仓位同步")
                    return False
                if not live_position:
                    return self._finalize_full_exit(reason="未检测到持仓")

                if use_maker_first:
                    try:
                        close_response = self.close_position(live_position, prefer_maker=True)
                    except TypeError:
                        close_response = self.close_position(live_position)
                else:
                    close_response = self.close_position(live_position)
                closed = self._wait_for_position_close(self._safe_float(live_position.get('contracts', 0.0), 0.0))
                if closed:
                    closed = self._finalize_full_exit(reason="平仓完成后")
                elif close_response:
                    print("⚠️ 平仓单已提交，但短时间内未确认平仓，跳过全撤单以免撤掉减仓单")
                    self.sync_state_with_exchange()
                    self._write_live_snapshot(force=True, include_market=True)
                else:
                    self.sync_state_with_exchange()
                    self._write_live_snapshot(force=True, include_market=True)
                return closed
            finally:
                self._active_exit_reason = None
                self._exit_in_progress.clear()

    # =========================================================
    # K线 / 指标
    # =========================================================
    def fetch_ohlcv_df(self, timeframe=None, limit=100) -> Optional[pd.DataFrame]:
        timeframe = timeframe or self.timeframe
        try:
            ohlcv = self.exchange.fetch_ohlcv(self.symbol, timeframe, limit=limit)
            if not ohlcv or len(ohlcv) < 20:
                return None
            df = pd.DataFrame(
                ohlcv,
                columns=['timestamp', 'open', 'high', 'low', 'close', 'volume']
            )
            return df
        except Exception as e:
            print(f"❌ 获取K线失败: {e}")
            return None

    def add_indicators(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()

        # EMA
        df['ema_fast'] = df['close'].ewm(span=self.fast_ema_period, adjust=False).mean()
        df['ema_slow'] = df['close'].ewm(span=self.slow_ema_period, adjust=False).mean()

        # RSI
        delta = df['close'].diff()
        gain = delta.clip(lower=0)
        loss = -delta.clip(upper=0)
        avg_gain = gain.rolling(self.rsi_period).mean()
        avg_loss = loss.rolling(self.rsi_period).mean()
        rs = avg_gain / avg_loss.replace(0, pd.NA)
        df['rsi'] = 100 - (100 / (1 + rs))

        # ATR
        prev_close = df['close'].shift(1)
        tr1 = df['high'] - df['low']
        tr2 = (df['high'] - prev_close).abs()
        tr3 = (df['low'] - prev_close).abs()
        df['tr'] = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
        df['atr'] = df['tr'].rolling(self.atr_period).mean()

        # ADX
        up_move = df['high'].diff()
        down_move = -df['low'].diff()

        plus_dm = pd.Series(0.0, index=df.index)
        minus_dm = pd.Series(0.0, index=df.index)

        plus_dm[(up_move > down_move) & (up_move > 0)] = up_move
        minus_dm[(down_move > up_move) & (down_move > 0)] = down_move

        atr = df['atr'].replace(0, pd.NA)
        plus_di = 100 * (plus_dm.rolling(self.adx_period).mean() / atr)
        minus_di = 100 * (minus_dm.rolling(self.adx_period).mean() / atr)

        dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, pd.NA)
        df['adx'] = dx.rolling(self.adx_period).mean()

        if 'volume' in df.columns:
            vol_series = df['volume'].astype(float)
            vol_ma20 = vol_series.rolling(20, min_periods=5).mean()
            df['vol_ma20'] = vol_ma20
            df['rvol'] = vol_series / vol_ma20.replace(0, pd.NA)

        return df

    def _infer_signal(self, row) -> Tuple[str, str]:
        return self._entry_bias_from_row(row)

    def get_trend_context(self) -> Optional[Dict[str, Any]]:
        df = self.fetch_ohlcv_df(limit=self.trend_lookback)
        if df is None:
            return None

        df = self.add_indicators(df)
        row = df.iloc[-1]

        current_price = self._safe_float(row['close'])
        fast_ema_val = self._safe_float(row['ema_fast'])
        slow_ema_val = self._safe_float(row['ema_slow'])
        rsi_val = self._safe_float(row['rsi'])
        adx_val = self._safe_float(row['adx'])

        market_state, signal = self._infer_signal(row)

        live_rvol = self._safe_float(row.get('rvol'), 1.0)
        closed_rvol = live_rvol
        up_vol_sum = 0.0
        down_vol_sum = 0.0
        if len(df) >= 4 and 'rvol' in df.columns:
            recent_closed_rvol = df['rvol'].iloc[-3:-1].dropna()
            if not recent_closed_rvol.empty:
                closed_rvol = self._safe_float(recent_closed_rvol.mean(), live_rvol)
        rvol_val = max(closed_rvol, live_rvol) if closed_rvol > 0 else live_rvol
        if len(df) >= 7 and 'volume' in df.columns:
            closed_win = df.iloc[-7:-1]
            for r_item in closed_win.itertuples(index=False):
                v_item = max(self._safe_float(getattr(r_item, 'volume', 0.0), 0.0), 0.0)
                c_item = self._safe_float(getattr(r_item, 'close', 0.0), 0.0)
                o_item = self._safe_float(getattr(r_item, 'open', 0.0), 0.0)
                if c_item >= o_item:
                    up_vol_sum += v_item
                else:
                    down_vol_sum += v_item

        print(
            f"📊 价格={current_price:.2f} "
            f"EMA{self.fast_ema_period}={fast_ema_val:.2f} "
            f"EMA{self.slow_ema_period}={slow_ema_val:.2f} "
            f"RSI={rsi_val:.1f} "
            f"ADX={adx_val:.1f} "
            f"RVOL={rvol_val:.2f}"
        )
        print(f"📈 市场状态: {market_state} | 信号: {signal}")
        adx_series = [
            self._safe_float(v)
            for v in df['adx'].tail(self.adx_regime_shift_lookback_bars + 1).tolist()
        ]
        live_open_val = self._safe_float(row.get('open'), 0.0)
        prev_open_val = (
            self._safe_float(df['open'].iloc[-2], 0.0)
            if len(df) >= 2 and 'open' in df.columns
            else 0.0
        )
        prev_close_val = (
            self._safe_float(df['close'].iloc[-2], 0.0)
            if len(df) >= 2 and 'close' in df.columns
            else 0.0
        )
        return {
            'market_state': market_state,
            'signal': signal,
            'price': current_price,
            'live_open': live_open_val,
            'prev_open': prev_open_val,
            'prev_close': prev_close_val,
            'ema_fast': fast_ema_val,
            'ema_slow': slow_ema_val,
            'rsi': rsi_val,
            'adx': adx_val,
            'atr': self._safe_float(row.get('atr'), 0.0),
            'rvol': rvol_val,
            'up_vol_sum': up_vol_sum,
            'down_vol_sum': down_vol_sum,
            'adx_series': adx_series,
        }

    def get_trend(self) -> Tuple[Optional[str], Optional[float]]:
        context = self.get_trend_context()
        if not context:
            return None, None
        return context['signal'], context['price']

    def _first_entry_requires_trend_pullback(
        self,
        side: str,
        trend_context: Optional[Dict[str, Any]],
    ) -> bool:
        if not self.strong_trend_entry_enabled or not trend_context:
            return False
        signal = str(trend_context.get('signal') or '').upper()
        market_state = str(trend_context.get('market_state') or '').upper()
        trend_state = 'TREND_UP' if side == 'long' else 'TREND_DOWN'
        if signal != side.upper() or (market_state and market_state != trend_state):
            return False
        adx = self._safe_float(trend_context.get('adx'))
        if not math.isfinite(adx) or adx < self.strong_trend_entry_adx:
            return False
        rsi = self._safe_float(trend_context.get('rsi'))
        return (70.0 <= rsi <= 100.0) if side == 'long' else (0.0 < rsi <= 30.0)

    def _first_entry_should_use_aggressive_trend_plan(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
    ) -> bool:
        if not self.strong_trend_entry_enabled or not trend_context:
            return False
        signal = str(trend_context.get('signal') or '').upper()
        adx = self._safe_float(trend_context.get('adx'), 0.0)
        desired_signal = 'LONG' if trade_side.lower() == 'long' else 'SHORT'
        if signal != desired_signal or adx < self.strong_trend_entry_adx:
            return False
        if self._first_entry_requires_trend_pullback(trade_side.lower(), trend_context):
            return False
        # 防止在强趋势末端（如 ADX > 42）或动能已开始反弹修复时直接市价追尾，改为挂回踩限价单
        max_adx = self._safe_float(getattr(self, 'strong_trend_max_adx', 42.0), 42.0)
        if max_adx > 0 and adx > max_adx:
            return False
        rsi = self._safe_float(trend_context.get('rsi'), 0.0)
        if rsi > 0:
            if desired_signal == 'SHORT' and rsi > self.strong_trend_short_max_rsi:
                return False
            if desired_signal == 'LONG' and rsi < self.strong_trend_long_min_rsi:
                return False
        adx_series = trend_context.get('adx_series') or []
        if len(adx_series) >= 2:
            if self._safe_float(adx_series[-1], 0.0) < self._safe_float(adx_series[-2], 0.0):
                return False
        return True

    def _is_pending_entry_signal_compatible(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
    ) -> bool:
        if not trend_context:
            return False
        signal = str(trend_context.get('signal') or '').upper()
        market_state = str(trend_context.get('market_state') or '').upper()
        side = trade_side.lower()
        if side == 'long':
            if signal == 'LONG':
                return True
            return self.keep_pending_entry_on_stretched and market_state == 'BULLISH_BUT_STRETCHED'
        if side == 'short':
            if signal == 'SHORT':
                return True
            return self.keep_pending_entry_on_stretched and market_state == 'BEARISH_BUT_STRETCHED'
        return False

    def _sr_gate_closed_break_confirmed(self, breakout_price: float, side: str) -> Optional[bool]:
        confirmation = self._sr_breakout_confirmation_timeframe(breakout_price, side)
        return None if confirmation is None else bool(confirmation)

    def _sr_breakout_confirmation_timeframe(self, breakout_price: float, side: str) -> Optional[str]:
        """Return the confirming closed-candle timeframe, '' for unconfirmed, or None for missing data."""
        timeframe = str(getattr(self, 'sr_timeframe', '1h') or '1h')
        confirm_bars = max(
            1,
            int(self._safe_float(getattr(self, 'sr_gate_breakout_confirm_bars', 1), 1)),
        )
        df = self.fetch_ohlcv_df(
            timeframe=timeframe,
            limit=confirm_bars + 30,
        )
        if df is None or len(df) < confirm_bars + 1:
            return None
        closed = df['close'].iloc[-(confirm_bars + 1):-1]
        if len(closed) < confirm_bars:
            return None
        if side == 'short':
            confirmed_1h = bool((closed < breakout_price).all())
        else:
            confirmed_1h = bool((closed > breakout_price).all())
        if confirmed_1h:
            return timeframe
        if bool(getattr(self, 'sr_gate_fast_confirm_enabled', False)):
            fast_tf = str(getattr(self, 'timeframe', '5m') or '5m')
            fast_bars = max(2, int(getattr(self, 'sr_gate_fast_confirm_bars', 2) or 2))
            if fast_tf != timeframe:
                df_fast = self.fetch_ohlcv_df(timeframe=fast_tf, limit=max(20, fast_bars + 10))
                if df_fast is not None and len(df_fast) >= fast_bars + 1:
                    closed_fast = df_fast.iloc[-(fast_bars + 1):-1]
                    if len(closed_fast) >= fast_bars:
                        closes_f = closed_fast['close']
                        last_o = self._safe_float(closed_fast['open'].iloc[-1], 0.0)
                        last_c = self._safe_float(closes_f.iloc[-1], 0.0)
                        if side == 'short' and bool((closes_f < breakout_price).all()) and last_c < last_o:
                            return fast_tf
                        if side == 'long' and bool((closes_f > breakout_price).all()) and last_c > last_o:
                            return fast_tf
        return ''

    def _sr_entry_gate_check(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
        sr: Optional[Dict[str, Any]],
        simulate: bool = False,
    ) -> Dict[str, Any]:
        """趋势首仓的支撑/阻力闸门。

        下跌趋势贴着关键支撑时不追空，等 sr_timeframe 收盘有效跌破支撑再放行；
        上涨趋势贴着关键阻力时对称处理。
        - 只约束 TREND_UP/TREND_DOWN 趋势首仓，均值回归路径不受影响；
        - 无支撑阻力数据时 fail-open 保持旧行为；
        - simulate=True 时只读评估，不修改 watch 状态（供快照使用）。
        """
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'sr_entry_gate_enabled', True)),
            'active': False,
            'blocked': False,
            'side': str(trade_side or '').lower(),
            'level': 0.0,
            'breakout_price': 0.0,
            'reason': '',
        }

        def _allow(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        def _block(level: float, breakout_price: float, reason: str) -> Dict[str, Any]:
            info.update({
                'active': True,
                'blocked': True,
                'level': level,
                'breakout_price': breakout_price,
                'reason': reason,
            })
            return info

        if not info['enabled']:
            return _allow('闸门未启用')
        if not trend_context:
            return _allow('无趋势上下文(fail-open)')
        market_state = str(trend_context.get('market_state') or '').upper()
        if market_state not in ('TREND_UP', 'TREND_DOWN'):
            return _allow(f'非趋势信号({market_state or "N/A"})不受闸门限制')
        if not sr:
            return _allow('无支撑阻力数据(fail-open)')
        atr = self._safe_float(sr.get('atr'), 0.0)
        price = self._safe_float(sr.get('current_price'), 0.0)
        if atr <= 0 or price <= 0:
            return _allow('无有效ATR/价格(fail-open)')

        side = str(trade_side or '').lower()
        if side not in ('short', 'long'):
            return _allow(f'未知方向 {side}')
        is_short = side == 'short'
        zone_mult = self._safe_float(getattr(self, 'sr_gate_zone_atr_multiplier', 0.5), 0.5)
        ema_fast_5m = self._safe_float(trend_context.get('ema_fast'), 0.0)
        atr_5m = self._safe_float(trend_context.get('atr'), 0.0)
        rsi_5m = self._safe_float(trend_context.get('rsi'), 0.0)
        if ema_fast_5m > 0 and atr_5m > 0 and rsi_5m > 0:
            if not is_short and abs(price - ema_fast_5m) <= 0.85 * atr_5m and 48.0 <= rsi_5m <= 66.0:
                zone_mult *= 0.55
            elif is_short and abs(ema_fast_5m - price) <= 0.85 * atr_5m and 34.0 <= rsi_5m <= 52.0:
                zone_mult *= 0.55
        zone = atr * zone_mult
        buffer_width = atr * self._safe_float(
            getattr(self, 'sr_gate_breakout_buffer_atr_multiplier', 0.25), 0.25
        )
        level_name = '支撑' if is_short else '阻力'
        timeframe_label = str(getattr(self, 'sr_timeframe', '1h') or '1h')

        watch_timeframe = None
        watch = getattr(self, '_sr_gate_watch', None)
        if not isinstance(watch, dict):
            watch = None
        if watch and str(watch.get('side') or '') != side:
            watch = None
            if not simulate:
                self._sr_gate_watch = None

        if watch:
            level = self._safe_float(watch.get('level'), 0.0)
            breakout_price = self._safe_float(watch.get('breakout_price'), 0.0)
            if level <= 0 or breakout_price <= 0:
                watch = None
                if not simulate:
                    self._sr_gate_watch = None
            else:
                # 价格完全回到结构位另一侧之外，或盘中假刺穿上方阻力/下方支撑后重回趋势侧（未收盘站稳）：解除关注
                obsolete = price >= level + zone if is_short else price <= level - zone
                role_flipped = False
                if not obsolete and ((is_short and price < level) or (not is_short and price > level)):
                    opp_levels = (
                        sr.get('key_resistance' if is_short else 'key_support')
                        or sr.get('resistance' if is_short else 'support')
                        or []
                    )
                    tol = max(abs(level) * 1e-5, 0.5)
                    in_opp = any(abs(self._safe_float(x, 0.0) - level) <= tol for x in opp_levels)
                    if in_opp and self._sr_closed_candles_on_trend_side(level, side, bars=2):
                        watch_timeframe = self._sr_breakout_confirmation_timeframe(breakout_price, side)
                        role_flipped = not watch_timeframe
                if obsolete or role_flipped:
                    if not simulate:
                        self._sr_gate_watch = None
                        if role_flipped:
                            print(f"↩️ SR闸门: 关注位 {level:.2f} 已回落为对侧结构(未收盘站稳)，解除误锁")
                        else:
                            print(f"↩️ SR闸门: 价格离开{level_name} {level:.2f} 区域，解除关注")
                    watch = None

        def evaluate(level: float, breakout_price: float, timeframe: Optional[str] = None) -> Dict[str, Any]:
            if timeframe is None:
                timeframe = self._sr_breakout_confirmation_timeframe(breakout_price, side)
            if timeframe is None:
                return _block(
                    level, breakout_price, f'贴近{level_name} {level:.2f} 且破位确认K线不可用，保守拦截',
                )
            if not timeframe:
                return _block(
                    level, breakout_price,
                    f"等 {timeframe_label} 收盘{'<' if is_short else '>'} {breakout_price:.2f} 破位确认"
                    f'（当前关注{level_name} {level:.2f}）',
                )
            anchor = {'side': side, 'level': level, 'breakout_price': breakout_price, 'timeframe': timeframe}
            reason = f"{level_name} {level:.2f} 已收盘破位({'<' if is_short else '>'} {breakout_price:.2f})，放行"
            return {**info, 'breakout_anchor': anchor, 'reason': reason}

        previous = None
        if watch:
            previous = evaluate(level, breakout_price, watch_timeframe)
            if previous['blocked']:
                return previous

        # An older level may be confirmed while the current price is already at the next obstacle.
        key = 'support' if is_short else 'resistance'
        levels = sr.get('key_' + key, sr.get(key)) or []
        vp_levels = sr.get('vp_levels') or []
        result = previous
        for value in levels:  # find_support_resistance orders levels nearest first.
            candidate = self._safe_float(value, 0.0)
            if candidate <= 0:
                continue
            if previous and (candidate >= level if is_short else candidate <= level):
                continue
            distance = (price - candidate) if is_short else (candidate - price)
            if distance > zone:
                if previous is None:
                    return _allow(f'距{level_name} {candidate:.2f} 还有 {distance:.2f}，超 zone {zone:.2f}，不拦截')
                break
            tolerance = max(abs(candidate) * 1e-5, 0.5)
            is_vp = any(abs(self._safe_float(vp, 0.0) - candidate) <= tolerance for vp in vp_levels)
            if is_vp and self._sr_closed_candles_on_trend_side(candidate, side, bars=2):
                continue
            threshold = candidate - buffer_width if is_short else candidate + buffer_width
            result = evaluate(candidate, threshold)
            if result['blocked'] and not simulate:
                self._sr_gate_watch = {'side': side, 'level': candidate, 'breakout_price': threshold}
                print(f"⏸ SR闸门: 趋势{'空' if is_short else '多'}贴近{level_name} {candidate:.2f} "
                      f"(zone {zone:.2f})，{result['reason']}")
            break

        if result is None:
            return _allow(f'无可用{level_name}(fail-open)')
        if not result['blocked'] and not simulate:
            self._sr_gate_watch = None
            print(f"✅ SR闸门: {result['reason']}（{result['breakout_anchor']['timeframe']}）")
        return result

    def _sr_closed_candles_on_trend_side(self, level: float, side: str, bars: int = 2) -> bool:
        if level <= 0 or side not in ('short', 'long'):
            return False
        try:
            tf = str(getattr(self, 'sr_timeframe', '1h') or '1h')
            df = self.fetch_ohlcv_df(timeframe=tf, limit=max(bars + 5, 10))
            if df is None or len(df) < 2:
                return False
            closed = df.iloc[:-1].tail(max(bars, 1))
            if closed.empty:
                return False
            closes = closed['close'].astype(float)
            if side == 'short':
                return bool((closes < level).all())
            return bool((closes > level).all())
        except Exception:
            return False

    def _v_reversal_gate_check(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """V反转闸门：洗盘后V型反弹中禁止趋势追单（多空对称）。

        判定（主周期K线，最后一根未收盘不参与统计；现价/ATR取 trend_context）：
        - 空单：lookback 窗口内出现过洗盘级超卖（RSI ≤ washout_rsi_short）且
          现价已从窗口最低点反弹 ≥ bounce_atr × ATR → 底部V反弹进行中，不追空；
        - 多单：窗口内出现过狂热超买（RSI ≥ washout_rsi_long）且现价已从窗口
          最高点回落 ≥ 阈值 → 顶部V反转进行中，不追多。
        反弹夭折（价格跌回低点/涨回高点阈值内）或窗口滚出清洗K线后自动解除；
        无趋势上下文/无数据 fail-open。
        """
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'v_reversal_gate_enabled', True)),
            'blocked': False,
            'side': str(trade_side or '').lower(),
            'washout_rsi': None,
            'extreme_price': None,
            'bounce': 0.0,
            'threshold': 0.0,
            'reason': '',
        }

        def _allow(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        def _block(reason: str) -> Dict[str, Any]:
            info['blocked'] = True
            info['reason'] = reason
            return info

        if not info['enabled']:
            return _allow('V反转闸未启用')
        if not trend_context:
            return _allow('无趋势上下文(fail-open)')
        market_state = str(trend_context.get('market_state') or '').upper()
        if market_state not in ('TREND_UP', 'TREND_DOWN'):
            return _allow(f'非趋势信号({market_state or "N/A"})不受V反转闸限制')
        price = self._safe_float(trend_context.get('price'), 0.0)
        atr = self._safe_float(trend_context.get('atr'), 0.0)
        if price <= 0 or atr <= 0:
            return _allow('无有效价格/ATR(fail-open)')

        lookback = max(10, int(getattr(self, 'v_reversal_lookback_bars', 48) or 48))
        df = self.fetch_ohlcv_df(timeframe=str(getattr(self, 'timeframe', '5m') or '5m'),
                                 limit=lookback + 40)
        if df is None or len(df) < 20:
            return _allow('K线数据不足(fail-open)')
        df = self.add_indicators(df)
        closed = df.iloc[:-1].tail(lookback)  # 最后一根未收盘，不参与统计
        if len(closed) < 10:
            return _allow('已收盘K线不足(fail-open)')

        rsi_series = closed['rsi'].dropna()
        if rsi_series.empty:
            return _allow('RSI数据不足(fail-open)')

        side = str(trade_side or '').lower()
        if getattr(self, 'waterfall_override_enabled', False):
            waterfall = self._waterfall_override_check(side)
            if waterfall.get('confirmed'):
                return _allow(
                    f"瀑布流放行（{waterfall.get('reason')}）；顺势推进不按V反转拦截"
                )
        multiplier = self._safe_float(getattr(self, 'v_reversal_bounce_atr_multiplier', 0.5), 0.5)
        threshold = atr * multiplier
        info['threshold'] = threshold
        ema_fast = self._safe_float(trend_context.get('ema_fast'), 0.0)

        live_bar = df.iloc[-1] if len(df) >= 1 else None
        live_rsi = self._safe_float(live_bar['rsi'], None) if live_bar is not None and 'rsi' in df.columns else None
        live_open = self._safe_float(live_bar['open'], 0.0) if live_bar is not None and 'open' in df.columns else 0.0
        live_low = self._safe_float(live_bar['low'], 0.0) if live_bar is not None else 0.0
        live_high = self._safe_float(live_bar['high'], 0.0) if live_bar is not None else 0.0
        ctx_rsi = self._safe_float(trend_context.get('rsi'), None)
        counter_atr_ratio = self._safe_float(getattr(self, 'live_candle_counter_atr_ratio', 0.45), 0.45)
        if counter_atr_ratio > 0 and atr > 0:
            counter_thresh = atr * counter_atr_ratio
            if live_open > 0:
                if side == 'short' and (price - live_open) >= counter_thresh:
                    return _block(
                        f'当前实盘5mK线正强力阳线反抽(+{price - live_open:.2f}≥{counter_thresh:.2f}，'
                        f'{counter_atr_ratio:.2f}×ATR)，禁止顶着拉盘阳线追空'
                    )
                if side == 'long' and (live_open - price) >= counter_thresh:
                    return _block(
                        f'当前实盘5mK线正强力阴线砸盘(-{live_open - price:.2f}≥{counter_thresh:.2f}，'
                        f'{counter_atr_ratio:.2f}×ATR)，禁止顶着砸盘阴线追多'
                    )
            # 刚收盘的前一根5mK线若为逆向强实体，在现价尚未修复半幅前延续拦截，防止换线瞬间接飞刀
            if len(closed) >= 1 and 'open' in closed.columns and 'close' in closed.columns:
                prev_bar = closed.iloc[-1]
                prev_open = self._safe_float(prev_bar['open'], 0.0)
                prev_close = self._safe_float(prev_bar['close'], 0.0)
                if prev_open > 0 and prev_close > 0:
                    if side == 'short':
                        prev_rise = prev_close - prev_open
                        reclaim_px = prev_close - prev_rise * 0.5
                        if prev_rise >= counter_thresh and price > reclaim_px:
                            return _block(
                                f'刚收盘5mK线强力阳线反抽(+{prev_rise:.2f}≥{counter_thresh:.2f}，'
                                f'{counter_atr_ratio:.2f}×ATR)且现价尚未回落半幅({reclaim_px:.2f})，禁止换线逆势追空'
                            )
                    elif side == 'long':
                        prev_drop = prev_open - prev_close
                        reclaim_px = prev_close + prev_drop * 0.5
                        if prev_drop >= counter_thresh and price < reclaim_px:
                            return _block(
                                f'刚收盘5mK线强力阴线砸盘(-{prev_drop:.2f}≥{counter_thresh:.2f}，'
                                f'{counter_atr_ratio:.2f}×ATR)且现价尚未修复半幅({reclaim_px:.2f})，禁止换线接刀追多'
                            )

        def _check_consecutive_counter_drift() -> Optional[Dict[str, Any]]:
            if counter_atr_ratio <= 0 or atr <= 0 or len(closed) < 3:
                return None
            if 'open' not in closed.columns or 'close' not in closed.columns:
                return None
            recent3 = closed.tail(3)
            opens3 = [self._safe_float(v, 0.0) for v in recent3['open'].tolist()]
            closes3 = [self._safe_float(v, 0.0) for v in recent3['close'].tolist()]
            if any(v <= 0 for v in opens3 + closes3):
                return None
            drift_thresh = atr * counter_atr_ratio * 1.5
            if side == 'long':
                all_bear = all(c < o for o, c in zip(opens3, closes3))
                cum_drop = opens3[0] - closes3[-1]
                if all_bear and cum_drop >= drift_thresh and price < opens3[-1]:
                    return _block(
                        f'近3根已收盘5mK线连续收阴回落(-{cum_drop:.2f}≥{drift_thresh:.2f})'
                        f'且现价未站回前阴开盘({opens3[-1]:.2f})，禁止逆势接刀追多'
                    )
            elif side == 'short':
                all_bull = all(c > o for o, c in zip(opens3, closes3))
                cum_rise = closes3[-1] - opens3[0]
                if all_bull and cum_rise >= drift_thresh and price > opens3[-1]:
                    return _block(
                        f'近3根已收盘5mK线连续收阳反抽(+{cum_rise:.2f}≥{drift_thresh:.2f})'
                        f'且现价未跌破前阳开盘({opens3[-1]:.2f})，禁止逆势追空'
                    )
            return None

        if side == 'short':
            # 将当前未收盘K线的盘中极值纳入洗盘低点与RSI统计，避免5m插针底当根K线暴力V反被漏判
            rsi_candidates = [self._safe_float(rsi_series.min(), 100.0)]
            if live_rsi is not None and live_rsi > 0:
                rsi_candidates.append(live_rsi)
            if ctx_rsi is not None and ctx_rsi > 0:
                rsi_candidates.append(ctx_rsi)
            washout = min(rsi_candidates)
            info['washout_rsi'] = round(washout, 2)
            washout_limit = self._safe_float(getattr(self, 'v_reversal_washout_rsi_short', 20.0), 20.0)
            closed_low = self._safe_float(closed['low'].min(), 0.0)
            washout_low = min(closed_low, live_low) if (closed_low > 0 and live_low > 0) else (closed_low or live_low)
            info['extreme_price'] = washout_low
            bounce = price - washout_low
            info['bounce'] = round(bounce, 2)
            # 即使RSI已在当根K线反弹脱离超卖，只要当前未收盘K线盘中插针后单根反弹 >= 1.25×ATR，也按底部暴力V反拦截
            intrabar_v_bounce = (
                live_low > 0
                and (price - live_low) >= max(threshold, atr * 1.25)
                and (washout <= washout_limit + 6.0)
            )
            if washout > washout_limit and not intrabar_v_bounce:
                drift_block = _check_consecutive_counter_drift()
                if drift_block is not None:
                    return drift_block
                return _allow(f'窗口内无洗盘超卖（RSI最低 {washout:.1f}）')
            if bounce < threshold:
                drift_block = _check_consecutive_counter_drift()
                if drift_block is not None:
                    return drift_block
                return _allow(
                    f'距洗盘低点 {washout_low:.2f} 仅 {bounce:.2f} < {threshold:.2f}，V反弹未确立'
                )
            # 若最近已收盘K线已回抽贴近EMA快线（≤0.85×ATR）、停止反弹并重新收跌，说明回踩修复完成并恢复下跌趋势
            pullback_ema_ok = (ema_fast <= 0) or (abs(price - ema_fast) <= atr * 0.85)
            if len(closed) >= 2 and self._safe_float(rsi_series.tail(2).min(), 100.0) > washout_limit:
                last_c = self._safe_float(closed['close'].iloc[-1], 0.0)
                last_o = self._safe_float(closed['open'].iloc[-1], 0.0)
                prev_c = self._safe_float(closed['close'].iloc[-2], 0.0)
                if (
                    last_c < last_o
                    and last_c < prev_c
                    and price <= last_c
                    and (live_open <= 0 or price <= live_open)
                    and (ema_fast <= 0 or price < ema_fast)
                    and pullback_ema_ok
                ):
                    return _allow(
                        f'洗盘后反弹已回抽EMA并重新收阴转跌（最新收盘 {last_c:.2f} < {prev_c:.2f}），放行顺势空'
                    )
            return _block(
                f'洗盘RSI低至 {washout:.1f} 后已从 {washout_low:.2f} 反弹 {bounce:.2f}'
                f'≥{threshold:.2f}（{multiplier:.2f}×ATR），V反弹进行中不追空；'
                f'跌回 {washout_low + threshold:.2f} 下方自动解除'
            )
        if side == 'long':
            rsi_candidates = [self._safe_float(rsi_series.max(), 0.0)]
            if live_rsi is not None and live_rsi > 0:
                rsi_candidates.append(live_rsi)
            if ctx_rsi is not None and ctx_rsi > 0:
                rsi_candidates.append(ctx_rsi)
            blowoff = max(rsi_candidates)
            info['washout_rsi'] = round(blowoff, 2)
            blowoff_limit = self._safe_float(getattr(self, 'v_reversal_washout_rsi_long', 80.0), 80.0)
            closed_high = self._safe_float(closed['high'].max(), 0.0)
            washout_high = max(closed_high, live_high) if (closed_high > 0 and live_high > 0) else (closed_high or live_high)
            info['extreme_price'] = washout_high
            drop = washout_high - price
            info['bounce'] = round(drop, 2)
            intrabar_v_drop = (
                live_high > 0
                and (live_high - price) >= max(threshold, atr * 1.25)
                and (blowoff >= blowoff_limit - 6.0)
            )
            if blowoff < blowoff_limit and not intrabar_v_drop:
                drift_block = _check_consecutive_counter_drift()
                if drift_block is not None:
                    return drift_block
                return _allow(f'窗口内无狂热超买（RSI最高 {blowoff:.1f}）')
            if drop < threshold:
                drift_block = _check_consecutive_counter_drift()
                if drift_block is not None:
                    return drift_block
                return _allow(
                    f'距狂热高点 {washout_high:.2f} 仅 {drop:.2f} < {threshold:.2f}，V反转未确立'
                )
            # 若最近已收盘K线已回踩贴近EMA快线（≤0.85×ATR）、停止回落并重新收阳，说明回踩修复完成并恢复上涨趋势
            pullback_ema_ok = (ema_fast <= 0) or (abs(price - ema_fast) <= atr * 0.85)
            if len(closed) >= 2 and self._safe_float(rsi_series.tail(2).max(), 0.0) < blowoff_limit:
                last_c = self._safe_float(closed['close'].iloc[-1], 0.0)
                last_o = self._safe_float(closed['open'].iloc[-1], 0.0)
                prev_c = self._safe_float(closed['close'].iloc[-2], 0.0)
                if (
                    last_c > last_o
                    and last_c > prev_c
                    and price >= last_c
                    and (live_open <= 0 or price >= live_open)
                    and (ema_fast <= 0 or price > ema_fast)
                    and pullback_ema_ok
                ):
                    return _allow(
                        f'冲高回踩已贴近EMA并重新收阳转涨（最新收盘 {last_c:.2f} > {prev_c:.2f}），放行顺势多'
                    )
            return _block(
                f'狂热RSI高至 {blowoff:.1f} 后已从 {washout_high:.2f} 回落 {drop:.2f}'
                f'≥{threshold:.2f}（{multiplier:.2f}×ATR），V反转进行中不追多；'
                f'涨回 {washout_high - threshold:.2f} 上方自动解除'
            )
        return _allow(f'未知方向 {side}')

    def _waterfall_override_check(self, trade_side: str) -> Dict[str, Any]:
        """瀑布流识别：区分"持续瀑布"与"插针"，供防追单闸门放行。

        判定（以已收盘的 sr_timeframe K线为准，最后一根未收盘不参与）：
        - 空单：最近 N 根收盘价逐级走低 + 最新收盘K线为阴线且收盘价位于
          当根区间下沿 waterfall_close_pos_threshold 以内（收最低区=无下影修复）；
        - 多单：收盘价逐级走高 + 最新收盘K线为阳线且收在上沿以内（对称）。
        满足即视为瀑布流：RSI 极端/EMA 拉伸是趋势形态而非反转信号，放行。
        插针的收盘K线通常带长下影收在中上部，不满足条件照常拦截。
        K线不可用时返回未确认（保守，闸门维持原行为）。结果按方向缓存30秒。
        """
        side = str(trade_side or '').lower()
        bars_needed = max(2, int(getattr(self, 'waterfall_confirm_bars', 3) or 3))
        pos_threshold = self._safe_float(getattr(self, 'waterfall_close_pos_threshold', 0.30), 0.30)
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'waterfall_override_enabled', True)),
            'confirmed': False,
            'side': side,
            'bars': bars_needed,
            'close_pos': None,
            'reason': '',
        }

        def _miss(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        if not info['enabled']:
            return _miss('瀑布放行未启用')
        if side not in ('short', 'long'):
            return _miss(f'未知方向 {side}')

        cache = getattr(self, '_waterfall_override_cache', None)
        now = time.time()
        if (
            isinstance(cache, dict)
            and cache.get('side') == side
            and now - self._safe_float(cache.get('ts'), 0.0) < 30.0
            and isinstance(cache.get('info'), dict)
        ):
            return cache['info']

        df = self.fetch_ohlcv_df(
            timeframe=str(getattr(self, 'sr_timeframe', '1h') or '1h'),
            limit=bars_needed + 30,
        )
        if df is None or len(df) < bars_needed + 1:
            return _miss('K线数据不足')
        closed = df.iloc[-(bars_needed + 1):-1]  # 最后一根未收盘，不参与
        if len(closed) < bars_needed:
            return _miss('已收盘K线数量不足')

        closes = [self._safe_float(v, 0.0) for v in closed['close'].tolist()]
        if any(c <= 0 for c in closes):
            return _miss('收盘价数据异常')
        if side == 'short':
            if not all(closes[i + 1] < closes[i] for i in range(len(closes) - 1)):
                return _miss('收盘价未逐级走低')
        else:
            if not all(closes[i + 1] > closes[i] for i in range(len(closes) - 1)):
                return _miss('收盘价未逐级走高')

        last = closed.iloc[-1]
        o = self._safe_float(last.get('open'), 0.0)
        h = self._safe_float(last.get('high'), 0.0)
        low = self._safe_float(last.get('low'), 0.0)
        c = self._safe_float(last.get('close'), 0.0)
        rng = h - low
        if rng <= 0:
            return _miss('最新收盘K线区间为零')
        close_pos = (c - low) / rng
        info['close_pos'] = round(close_pos, 4)

        if side == 'short':
            if c >= o:
                return _miss('最新收盘K线非阴线')
            if close_pos > pos_threshold:
                return _miss(
                    f'收盘位置 {close_pos:.2f} > {pos_threshold:.2f}，下影修复迹象（插针风险）'
                )
            info['confirmed'] = True
            info['reason'] = (
                f'{bars_needed}根1h收盘逐级走低，最新阴线收在低位区{close_pos:.2f}'
            )
        else:
            if c <= o:
                return _miss('最新收盘K线非阳线')
            if close_pos < 1.0 - pos_threshold:
                return _miss(
                    f'收盘位置 {close_pos:.2f} 偏低，上影修复迹象（插针风险）'
                )
            info['confirmed'] = True
            info['reason'] = (
                f'{bars_needed}根1h收盘逐级走高，最新阳线收在高位区{close_pos:.2f}'
            )
        self._waterfall_override_cache = {'side': side, 'ts': now, 'info': info}
        return info

    def _rsi_extreme_gate_check(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """趋势首仓的 RSI 极端过滤。

        恐慌踩踏刚结束（RSI 严重超卖）时不追空、狂拉刚结束（严重超买）时不追多，
        等情绪修复后再进，专治插针底部/顶部追单。
        - 只约束 TREND_UP/TREND_DOWN 趋势首仓，均值回归路径不受影响；
        - 无趋势上下文或无 RSI 数据时 fail-open。
        """
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'rsi_extreme_entry_filter_enabled', True)),
            'blocked': False,
            'rsi': None,
            'threshold': 0.0,
            'reason': '',
        }

        def _allow(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        def _block(rsi: float, threshold: float, reason: str) -> Dict[str, Any]:
            info.update({'blocked': True, 'rsi': rsi, 'threshold': threshold, 'reason': reason})
            return info

        if not info['enabled']:
            return _allow('RSI极端过滤未启用')
        if not trend_context:
            return _allow('无趋势上下文(fail-open)')
        market_state = str(trend_context.get('market_state') or '').upper()
        if market_state not in ('TREND_UP', 'TREND_DOWN'):
            return _allow(f'非趋势信号({market_state or "N/A"})不受RSI极端过滤限制')
        raw_rsi = trend_context.get('rsi')
        if raw_rsi is None:
            return _allow('无RSI数据(fail-open)')
        rsi = self._safe_float(raw_rsi, 0.0)

        side = str(trade_side or '').lower()
        oversold = self._safe_float(getattr(self, 'rsi_extreme_oversold_block', 25.0), 25.0)
        overbought = self._safe_float(getattr(self, 'rsi_extreme_overbought_block', 75.0), 75.0)
        if side == 'short' and rsi < oversold:
            waterfall = self._waterfall_override_check('short')
            if waterfall.get('confirmed'):
                return _allow(
                    f"瀑布流放行（{waterfall.get('reason')}）；RSI={rsi:.1f} 为趋势形态非插针"
                )
            return _block(
                rsi, oversold,
                f'RSI={rsi:.1f} < {oversold:.0f} 恐慌超卖未修复，不追空（插针底风险）',
            )
        if side == 'long' and rsi > overbought:
            waterfall = self._waterfall_override_check('long')
            if waterfall.get('confirmed'):
                return _allow(
                    f"瀑布流放行（{waterfall.get('reason')}）；RSI={rsi:.1f} 为趋势形态非插针"
                )
            return _block(
                rsi, overbought,
                f'RSI={rsi:.1f} > {overbought:.0f} 狂拉超买未修复，不追多（插针顶风险）',
            )
        return _allow(f'RSI={rsi:.1f} 未达极端阈值')

    def _ema_stretch_gate_check(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """趋势首仓的 EMA 拉伸闸门。

        趋势信号描述的是已经走完的行情：价格偏离 EMA fast 超过 k×ATR 时
        追首仓等于在拉伸位接刀/接针，拦截等回踩修复再进。
        - 只约束 TREND_UP/TREND_DOWN 趋势首仓，均值回归路径不受影响；
        - 多空对称：空单看价格跌破 EMA 的拉伸，多单看价格升破 EMA 的拉伸；
        - 无趋势上下文/无 ATR/EMA 数据时 fail-open。
        """
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'ema_stretch_gate_enabled', True)),
            'blocked': False,
            'side': str(trade_side or '').lower(),
            'deviation': 0.0,
            'threshold': 0.0,
            'multiplier': self._safe_float(getattr(self, 'ema_stretch_atr_multiplier', 1.5), 1.5),
            'reason': '',
        }

        def _allow(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        def _block(deviation: float, threshold: float, reason: str) -> Dict[str, Any]:
            info.update({'blocked': True, 'deviation': deviation, 'threshold': threshold, 'reason': reason})
            return info

        if not info['enabled']:
            return _allow('拉伸闸未启用')
        if not trend_context:
            return _allow('无趋势上下文(fail-open)')
        market_state = str(trend_context.get('market_state') or '').upper()
        if market_state not in ('TREND_UP', 'TREND_DOWN'):
            return _allow(f'非趋势信号({market_state or "N/A"})不受拉伸闸限制')
        price = self._safe_float(trend_context.get('price'), 0.0)
        ema_fast = self._safe_float(trend_context.get('ema_fast'), 0.0)
        atr = self._safe_float(trend_context.get('atr'), 0.0)
        if price <= 0 or ema_fast <= 0 or atr <= 0:
            return _allow('无有效价格/EMA/ATR(fail-open)')

        side = str(trade_side or '').lower()
        multiplier = self._safe_float(info['multiplier'], 1.5)
        rsi = self._safe_float(trend_context.get('rsi'), 0.0)
        if bool(getattr(self, 'ema_stretch_exhaustion_enabled', False)) and rsi > 0:
            short_rsi_cap = self._safe_float(
                getattr(self, 'ema_stretch_exhaustion_short_rsi', 32.0), 32.0
            )
            long_rsi_floor = self._safe_float(
                getattr(self, 'ema_stretch_exhaustion_long_rsi', 68.0), 68.0
            )
            exhaust_mult = self._safe_float(
                getattr(self, 'ema_stretch_exhaustion_atr_multiplier', 0.95), 0.95
            )
            if side == 'short' and rsi <= short_rsi_cap:
                multiplier = min(multiplier, exhaust_mult)
                info['multiplier'] = multiplier
            elif side == 'long' and rsi >= long_rsi_floor:
                multiplier = min(multiplier, exhaust_mult)
                info['multiplier'] = multiplier
        threshold = atr * multiplier
        deviation = (ema_fast - price) if side == 'short' else (price - ema_fast)
        info['deviation'] = deviation
        info['threshold'] = threshold
        if side == 'short':
            if deviation > threshold:
                waterfall = self._waterfall_override_check('short')
                if waterfall.get('confirmed'):
                    return _allow(
                        f"瀑布流放行（{waterfall.get('reason')}）；拉伸 {deviation:.2f} 为趋势形态"
                    )
                return _block(
                    deviation, threshold,
                    f'价格偏离EMA{self.fast_ema_period} 下方 {deviation:.2f} > {threshold:.2f}'
                    f'（{multiplier:.2f}×ATR），拉伸过大不追空，等回踩',
                )
        elif side == 'long':
            if deviation > threshold:
                waterfall = self._waterfall_override_check('long')
                if waterfall.get('confirmed'):
                    return _allow(
                        f"瀑布流放行（{waterfall.get('reason')}）；拉伸 {deviation:.2f} 为趋势形态"
                    )
                return _block(
                    deviation, threshold,
                    f'价格偏离EMA{self.fast_ema_period} 上方 {deviation:.2f} > {threshold:.2f}'
                    f'（{multiplier:.2f}×ATR），拉伸过大不追多，等回踩',
                )
        else:
            return _allow(f'未知方向 {side}')
        return _allow(
            f'偏离EMA{self.fast_ema_period} {abs(ema_fast - price):.2f} ≤ {threshold:.2f}'
            f'（{multiplier:.2f}×ATR），未拉伸'
        )

    def _persist_entry_gate_state(self) -> None:
        """冷却信息 + 破位记忆落盘（重启后仍有效）。"""
        try:
            self.entry_gate_state_file.parent.mkdir(parents=True, exist_ok=True)
            payload: Dict[str, Any] = {
                'last_cycle_end_ts': self._safe_float(getattr(self, '_last_cycle_end_ts', 0.0), 0.0),
                'last_cycle_side': str(getattr(self, '_last_cycle_side', '') or '').lower(),
                **gate_anchor_fields(
                    getattr(self, '_fill_journal', None), getattr(self, '_last_cycle_side', None),
                    getattr(self, '_last_cycle_exit_price', 0.0), getattr(self, '_last_cycle_exit_evidence', None),
                ),
            }
            memory = getattr(self, '_break_memory', None)
            if isinstance(memory, dict) and memory.get('side') in ('long', 'short'):
                payload['break_memory'] = memory
            self._save_json(self.entry_gate_state_file, payload)
        except Exception as exc:
            print(f"⚠️ 写入入场闸门状态失败（不影响交易，仅重启后失效）: {exc}")

    def _maybe_record_break_memory(self, price: float) -> None:
        """全平时若价格贴近关键结构位，记破位记忆。

        必须在 _reset_state 之前调用（依赖 position_side）。
        空单贴近支撑离场 -> 该支撑被收盘跌破前禁新空；多单对阻力对称。
        不区分止盈/止损：贴近关键位离场后立刻同向再进，踩的都是同一块雷。
        全程 try/except fail-open，只影响记忆不干扰平仓流程。
        """
        if not getattr(self, 'break_memory_enabled', True):
            return
        try:
            side = str(getattr(self.state, 'position_side', '') or '').lower()
            if side not in ('long', 'short'):
                return
            sr = self._structure_tp_sr()
            if not sr:
                return
            atr = self._safe_float(sr.get('atr'), 0.0)
            if atr <= 0 or price <= 0:
                return
            zone = atr * self._safe_float(
                getattr(self, 'break_memory_zone_atr_multiplier', 0.5), 0.5
            )
            buffer_width = atr * self._safe_float(
                getattr(self, 'sr_gate_breakout_buffer_atr_multiplier', 0.25), 0.25
            )
            is_short = side == 'short'
            if is_short:
                levels = sr.get('key_support') if 'key_support' in sr else sr.get('support')
            else:
                levels = sr.get('key_resistance') if 'key_resistance' in sr else sr.get('resistance')
            levels = levels or []
            level = self._safe_float(levels[0], 0.0) if levels else 0.0
            if level <= 0:
                return
            if abs(price - level) > zone:
                return
            breakout_price = (level - buffer_width) if is_short else (level + buffer_width)
            self._break_memory = {
                'side': side,
                'level': level,
                'breakout_price': breakout_price,
                'atr': atr,
                'recorded_ts': time.time(),
            }
            level_name = '支撑' if is_short else '阻力'
            timeframe_label = str(getattr(self, 'sr_timeframe', '1h') or '1h')
            print(
                f"🧠 破位记忆: {'空' if is_short else '多'}单在{level_name} {level:.2f} 附近离场，"
                f"{timeframe_label} 收盘{'<' if is_short else '>'} {breakout_price:.2f} 破位确认前不再同向首仓"
            )
            self._persist_entry_gate_state()
        except Exception as exc:
            print(f'⚠️ 记录破位记忆失败（忽略，不影响平仓）: {exc}')

    def _clear_break_memory(self, reason: str, simulate: bool = False) -> None:
        if not simulate and getattr(self, '_break_memory', None) is not None:
            self._break_memory = None
            print(f"↩️ 破位记忆解除: {reason}")
            self._persist_entry_gate_state()

    def _break_memory_gate_check(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
        sr: Optional[Dict[str, Any]],
        simulate: bool = False,
    ) -> Dict[str, Any]:
        """破位记忆闸门：同方向趋势首仓的"关键位有效性"检查。

        上一轮空单在支撑附近离场（说明该支撑刚被验证有效），在该支撑被
        sr_timeframe 收盘确认跌破前，不再开新空——"到关键位不开仓，等破位确认"
        原则的跨周期延伸。多单对阻力对称。
        - 只约束 TREND_UP/TREND_DOWN 趋势首仓；
        - 收盘破位确认 / 价格反向离开超过 invalidate×ATR / TTL 到期 -> 解除；
        - 无记忆/无上下文 fail-open，确认K线不可用时保守拦截（与 SR 闸门一致）。
        """
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'break_memory_enabled', True)),
            'active': False,
            'blocked': False,
            'side': str(trade_side or '').lower(),
            'level': 0.0,
            'breakout_price': 0.0,
            'reason': '',
        }

        def _allow(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        def _block(level: float, breakout_price: float, reason: str) -> Dict[str, Any]:
            info.update({
                'active': True,
                'blocked': True,
                'level': level,
                'breakout_price': breakout_price,
                'reason': reason,
            })
            return info

        if not info['enabled']:
            return _allow('破位记忆未启用')
        if not trend_context:
            return _allow('无趋势上下文(fail-open)')
        market_state = str(trend_context.get('market_state') or '').upper()
        if market_state not in ('TREND_UP', 'TREND_DOWN'):
            return _allow(f'非趋势信号({market_state or "N/A"})不受破位记忆限制')

        memory = getattr(self, '_break_memory', None)
        if not isinstance(memory, dict):
            return _allow('无破位记忆')
        side = str(trade_side or '').lower()
        if str(memory.get('side') or '') != side:
            return _allow('反向记忆不适用')

        level = self._safe_float(memory.get('level'), 0.0)
        breakout_price = self._safe_float(memory.get('breakout_price'), 0.0)
        atr_recorded = self._safe_float(memory.get('atr'), 0.0)
        recorded_ts = self._safe_float(memory.get('recorded_ts'), 0.0)
        if level <= 0 or breakout_price <= 0 or recorded_ts <= 0:
            self._clear_break_memory('记忆数据不完整', simulate=simulate)
            return _allow('记忆数据不完整，清除')

        ttl = self._safe_float(getattr(self, 'break_memory_ttl_sec', 172800.0), 172800.0)
        if time.time() - recorded_ts > ttl:
            self._clear_break_memory('记忆过期', simulate=simulate)
            return _allow('破位记忆已过期，清除')

        price = self._safe_float((sr or {}).get('current_price'), 0.0)
        if price <= 0:
            price = self._safe_float(trend_context.get('price'), 0.0)
        invalidate_atr = atr_recorded * self._safe_float(
            getattr(self, 'break_memory_invalidate_atr_multiplier', 1.0), 1.0
        )
        is_short = side == 'short'
        ema_fast_5m = self._safe_float(trend_context.get('ema_fast'), 0.0)
        atr_5m = self._safe_float(trend_context.get('atr'), 0.0)
        if ema_fast_5m > 0 and atr_5m > 0 and price > 0 and atr_recorded > 0:
            if abs(price - ema_fast_5m) <= 0.85 * atr_5m:
                invalidate_atr = min(invalidate_atr, atr_recorded * 0.40)
        if price > 0 and invalidate_atr > 0:
            invalidated = price >= level + invalidate_atr if is_short else price <= level - invalidate_atr
            if invalidated:
                level_name = '支撑' if is_short else '阻力'
                self._clear_break_memory(
                    f'价格离开{level_name} {level:.2f} 超过 {invalidate_atr:.2f}，结构已变',
                    simulate=simulate,
                )
                return _allow(f'价格已远离{level_name}，记忆作废')

        timeframe_label = str(getattr(self, 'sr_timeframe', '1h') or '1h')
        confirmed_tf = self._sr_breakout_confirmation_timeframe(breakout_price, side)
        if confirmed_tf is None:
            return _block(
                level, breakout_price,
                f'破位确认K线不可用，保守拦截（关注位 {level:.2f}）',
            )
        if confirmed_tf:
            self._clear_break_memory(f'{confirmed_tf} 收盘破位确认', simulate=simulate)
            level_name = '支撑' if is_short else '阻力'
            info['breakout_anchor'] = dict(side=side, level=level, breakout_price=breakout_price,
                                           timeframe=confirmed_tf)
            return _allow(f'{level_name} {level:.2f} 已收盘破位，放行')
        level_name = '支撑' if is_short else '阻力'
        return _block(
            level, breakout_price,
            f"{'空' if is_short else '多'}单离场位{level_name} {level:.2f} 未破位确认，"
            f"等 {timeframe_label} 收盘{'<' if is_short else '>'} {breakout_price:.2f}",
        )

    def _load_entry_gate_state(self) -> None:
        """从磁盘恢复上一轮结束时间/方向（重启后冷却期仍然有效）。"""
        try:
            if not self.entry_gate_state_file.exists():
                return
            data = json.loads(self.entry_gate_state_file.read_text(encoding='utf-8'))
            ts = self._safe_float(data.get('last_cycle_end_ts'), 0.0)
            side = str(data.get('last_cycle_side') or '').lower()
            if ts > 0 and ts <= time.time() + 3600:
                self._last_cycle_end_ts = ts
            if side in ('long', 'short'):
                self._last_cycle_side = side
            anchor = restore_gate_anchor(getattr(self, '_fill_journal', None), data)
            self._last_cycle_exit_price = anchor['last_cycle_exit_price']
            self._last_cycle_exit_evidence = anchor['last_cycle_exit_evidence']
            memory = data.get('break_memory')
            if isinstance(memory, dict) and memory.get('side') in ('long', 'short'):
                level = self._safe_float(memory.get('level'), 0.0)
                breakout_price = self._safe_float(memory.get('breakout_price'), 0.0)
                recorded_ts = self._safe_float(memory.get('recorded_ts'), 0.0)
                if level > 0 and breakout_price > 0 and recorded_ts > 0:
                    self._break_memory = {
                        'side': str(memory.get('side')).lower(),
                        'level': level,
                        'breakout_price': breakout_price,
                        'atr': self._safe_float(memory.get('atr'), 0.0),
                        'recorded_ts': recorded_ts,
                    }
            if ('exit_anchor_version' not in data
                    or data.get('last_cycle_exit_evidence') != anchor['last_cycle_exit_evidence']
                    or data.get('last_cycle_exit_price') != anchor['last_cycle_exit_price']):
                # Preserve other persisted gate metadata while migrating the price evidence.
                self._save_json(self.entry_gate_state_file, {**data, **anchor})
        except Exception as exc:
            print(f"⚠️ 读取入场闸门状态失败（忽略，冷却期从零开始）: {exc}")

    def _record_cycle_end(self) -> None:
        """Called after confirmed flat. A limit, quote or last tick is not a fill."""
        side = str(getattr(self.state, 'position_side', '') or '').lower()
        if side not in ('long', 'short'):
            return
        first_id = str(getattr(self.state, 'cycle_first_order_id', '') or '')
        journal = getattr(self, '_fill_journal', None)
        first = 'order:' + first_id if first_id else ''
        end = time.time()
        old = getattr(self, '_last_cycle_exit_evidence', None) or {}
        if first and old.get('first_order') == first and old.get('side') == side:
            # A retry after a failed reset must not restart the cooldown.
            end = getattr(self, '_last_cycle_end_ts', 0.0) or end
        evidence = None
        if first and journal is not None:
            evidence = dict(status='pending', first_order=first, side=side)
            try:
                self._snapshot_recent_trades()
            except Exception as exc:
                print(f"成交同步稍后重试: {type(exc).__name__}")
            try:
                fills = journal.verified_cycle_exit(first, side)
                if not fills and getattr(self.state, 'server_stop_receipts', None):
                    disaster_stop.journal_finished_receipts(self)
                    fills = journal.verified_cycle_exit(first, side)
                if fills:
                    evidence = fills
            except Exception as exc:
                print(f"本轮离场均价待核验: {type(exc).__name__}")
        anchor = gate_anchor_fields(journal, side, (evidence or {}).get('price', 0), evidence)
        with getattr(self, 'state_lock', contextlib.nullcontext()):
            self._last_cycle_end_ts = end
            self._last_cycle_side = side
            self._last_cycle_exit_evidence = anchor['last_cycle_exit_evidence']
            self._last_cycle_exit_price = anchor['last_cycle_exit_price']
            self._next_exit_evidence_check = 0.0
            self._persist_entry_gate_state()

    def _retry_pending_exit_anchor(self):
        evidence = getattr(self, '_last_cycle_exit_evidence', None)
        if not evidence or evidence.get('status') != 'pending':
            return
        now = time.monotonic()
        if now < getattr(self, '_next_exit_evidence_check', 0.0):
            return
        self._next_exit_evidence_check = now + 6.0
        side = evidence['side']
        journal = getattr(self, '_fill_journal', None)
        saved = gate_anchor_fields(journal, side, 0, evidence)
        anchor = restore_gate_anchor(journal, dict(saved, last_cycle_side=side))
        if anchor['last_cycle_exit_evidence']['status'] != 'verified':
            return
        with getattr(self, 'state_lock', contextlib.nullcontext()):
            if getattr(self, '_last_cycle_exit_evidence', None) == evidence:
                self._last_cycle_exit_evidence = anchor['last_cycle_exit_evidence']
                self._last_cycle_exit_price = anchor['last_cycle_exit_price']
                self._persist_entry_gate_state()

    def _wave_reset_gate_check(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """同向波段空间重置校验：上一轮止盈离场后，再次同向首仓需满足均线回踩重置或健康破位。"""
        self._retry_pending_exit_anchor()
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'wave_reset_enabled', False)),
            'blocked': False,
            'side': str(trade_side or '').lower(),
            'last_exit_price': self._safe_float(getattr(self, '_last_cycle_exit_price', 0.0), 0.0),
            'reason': '',
        }

        def _allow(reason: str, clear: bool = False) -> Dict[str, Any]:
            if clear and getattr(self, '_last_cycle_exit_price', 0.0) > 0:
                self._last_cycle_exit_price = 0.0
                self._persist_entry_gate_state()
            info['reason'] = reason
            return info

        if not info['enabled']:
            return _allow('波段重置未启用')
        if not trend_context:
            return _allow('无趋势上下文(fail-open)')
        last_side = str(getattr(self, '_last_cycle_side', '') or '').lower()
        last_exit_price = info['last_exit_price']
        side = info['side']
        if last_side not in ('long', 'short') or last_exit_price <= 0:
            return _allow('无上一轮待重置离场锚点')
        if side != last_side:
            return _allow(f'方向相反（上一轮 {last_side}），无需同向波段重置')
        last_ts = self._safe_float(getattr(self, '_last_cycle_end_ts', 0.0), 0.0)
        ttl_sec = self._safe_float(getattr(self, 'wave_reset_ttl_sec', 7200.0), 7200.0)
        if last_ts > 0 and (time.time() - last_ts) >= ttl_sec:
            return _allow('上一轮离场锚点已超期，结构已刷新', clear=True)

        price = self._safe_float(trend_context.get('price'), 0.0)
        ema_fast = self._safe_float(trend_context.get('ema_fast'), 0.0)
        atr = self._safe_float(trend_context.get('atr'), 0.0)
        rsi = self._safe_float(trend_context.get('rsi'), 0.0)
        if price <= 0 or ema_fast <= 0 or atr <= 0:
            return _allow('无有效价格/EMA/ATR(fail-open)')

        pullback_mult = self._safe_float(
            getattr(self, 'wave_reset_pullback_atr_multiplier', 0.75), 0.75
        )
        pullback_band = atr * pullback_mult
        dist_to_ema = abs(price - ema_fast)
        rsi_healthy = (rsi <= 0) or (34.0 <= rsi <= 66.0)
        min_pullback_sec = self._safe_float(
            getattr(self, 'wave_reset_min_pullback_sec', 180.0), 180.0
        )
        elapsed_ok = (last_ts <= 0) or ((time.time() - last_ts) >= min_pullback_sec)
        retrace_mult = self._safe_float(
            getattr(self, 'wave_reset_retrace_atr_multiplier', 0.45), 0.45
        )
        retrace_band = atr * retrace_mult
        if side == 'short':
            retraced_from_exit = (price >= last_exit_price + retrace_band) or (price >= ema_fast)
        else:
            retraced_from_exit = (price <= last_exit_price - retrace_band) or (price <= ema_fast)
        if dist_to_ema <= pullback_band and rsi_healthy and elapsed_ok and retraced_from_exit:
            return _allow(
                f'已回踩EMA{self.fast_ema_period}完成波段重置（偏离 {dist_to_ema:.2f} ≤ {pullback_band:.2f}）',
                clear=True,
            )

        break_mult = self._safe_float(
            getattr(self, 'wave_reset_breakout_atr_multiplier', 0.30), 0.30
        )
        break_band = atr * break_mult
        short_rsi_cap = self._safe_float(
            getattr(self, 'ema_stretch_exhaustion_short_rsi', 32.0), 32.0
        )
        long_rsi_floor = self._safe_float(
            getattr(self, 'ema_stretch_exhaustion_long_rsi', 68.0), 68.0
        )
        break_ema_cap = atr * 1.10
        v_rev_blocked = bool(
            self._v_reversal_gate_check(side, trend_context).get('blocked')
        )
        live_open = self._safe_float(trend_context.get('live_open'), 0.0)
        prev_open = self._safe_float(trend_context.get('prev_open'), 0.0)
        prev_close = self._safe_float(trend_context.get('prev_close'), 0.0)
        if side == 'short':
            break_target = last_exit_price - break_band
            breakout_momentum_ok = (
                (live_open <= 0 or price <= live_open)
                and (prev_close <= 0 or price <= prev_close)
                and not (prev_open > 0 and prev_close > prev_open and price >= prev_open)
            )
            if (
                price <= break_target
                and (rsi <= 0 or rsi > short_rsi_cap)
                and dist_to_ema <= break_ema_cap
                and breakout_momentum_ok
                and not v_rev_blocked
            ):
                return _allow(
                    f'已健康跌破前单离场价 {last_exit_price:.2f}（现价 {price:.2f} ≤ {break_target:.2f}，RSI={rsi:.1f}）',
                    clear=True,
                )
            info['blocked'] = True
            info['reason'] = (
                f'上一轮空单离场于 {last_exit_price:.2f}，当前 {price:.2f} 既未回踩'
                f'EMA{self.fast_ema_period}({ema_fast:.2f}±{pullback_band:.0f})修复，'
                f'也未健康破低(≤{break_target:.2f}、RSI>{short_rsi_cap:.0f}、距EMA≤{break_ema_cap:.0f}且顺势非V反，当前RSI={rsi:.1f})，拒绝尾浪重开'
            )
            return info

        break_target = last_exit_price + break_band
        breakout_momentum_ok = (
            (live_open <= 0 or price >= live_open)
            and (prev_close <= 0 or price >= prev_close)
            and not (prev_open > 0 and prev_close < prev_open and price <= prev_open)
        )
        if (
            price >= break_target
            and (rsi <= 0 or rsi < long_rsi_floor)
            and dist_to_ema <= break_ema_cap
            and breakout_momentum_ok
            and not v_rev_blocked
        ):
            return _allow(
                f'已健康突破前单离场价 {last_exit_price:.2f}（现价 {price:.2f} ≥ {break_target:.2f}，RSI={rsi:.1f}）',
                clear=True,
            )
        info['blocked'] = True
        info['reason'] = (
            f'上一轮多单离场于 {last_exit_price:.2f}，当前 {price:.2f} 既未回踩'
            f'EMA{self.fast_ema_period}({ema_fast:.2f}±{pullback_band:.0f})修复，'
            f'也未健康破高(≥{break_target:.2f}、RSI<{long_rsi_floor:.0f}且顺势非V反，当前RSI={rsi:.1f})，拒绝尾浪重开'
        )
        return info

    def _reentry_cooldown_check(self, trade_side: str) -> Dict[str, Any]:
        """同方向重入冷却：上一轮结束后 N 分钟内禁止同方向首仓。"""
        info: Dict[str, Any] = {
            'enabled': self._safe_float(getattr(self, 'reentry_cooldown_minutes', 0.0), 0.0) > 0,
            'blocked': False,
            'remaining_minutes': 0.0,
            'reason': '',
        }

        def _allow(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        minutes = self._safe_float(getattr(self, 'reentry_cooldown_minutes', 0.0), 0.0)
        if minutes <= 0:
            return _allow('冷却期未启用')
        last_ts = self._safe_float(getattr(self, '_last_cycle_end_ts', 0.0), 0.0)
        last_side = str(getattr(self, '_last_cycle_side', '') or '').lower()
        if last_ts <= 0 or last_side not in ('long', 'short'):
            return _allow('无上一轮结束记录')
        side = str(trade_side or '').lower()
        if side != last_side:
            return _allow(f'方向相反（上一轮 {last_side}），不冷却')
        elapsed_min = (time.time() - last_ts) / 60.0
        remaining = minutes - elapsed_min
        if remaining <= 0:
            return _allow(f'冷却期已过（{elapsed_min:.0f} 分钟 > {minutes:.0f} 分钟）')
        info.update({
            'blocked': True,
            'remaining_minutes': remaining,
            'reason': (
                f'上一轮 {last_side} 结束仅 {elapsed_min:.0f} 分钟，'
                f'冷却 {minutes:.0f} 分钟内禁同方向首仓（剩 {remaining:.0f} 分钟）'
            ),
        })
        return info

    def _mr_breakout_gate_check(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
        sr: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """均值回归首仓的突破逆势闸。

        均值回归空单的前提是价格仍在价值区间内高抛；若现价已越过全部 VP 结构位
        （上方价值区被整体突破、单边拉升进行中），再开空就是接飞刀，直接拦截。
        做多方向对称：现价跌破全部 VP 结构位时拦截均值回归多单。
        - 只约束 RANGE_MEAN_REVERSION 首仓，趋势/其他市场状态不受影响；
        - 无 VP 结构位或价格数据时 fail-open 保持旧行为。
        """
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'mr_breakout_gate_enabled', True)),
            'blocked': False,
            'side': str(trade_side or '').lower(),
            'price': 0.0,
            'top_level': 0.0,
            'bottom_level': 0.0,
            'reason': '',
        }

        def _allow(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        def _block(reason: str) -> Dict[str, Any]:
            info['blocked'] = True
            info['reason'] = reason
            return info

        if not info['enabled']:
            return _allow('均值回归突破闸未启用')
        if not trend_context:
            return _allow('无趋势上下文(fail-open)')
        market_state = str(trend_context.get('market_state') or '').upper()
        if market_state != 'RANGE_MEAN_REVERSION':
            return _allow(f'非均值回归信号({market_state or "N/A"})不受突破闸限制')
        if not sr:
            return _allow('无支撑阻力数据(fail-open)')
        vp_levels = sr.get('vp_levels') or []
        price = self._safe_float(sr.get('current_price'), 0.0)
        levels = [self._safe_float(v, 0.0) for v in vp_levels]
        levels = [v for v in levels if v > 0]
        if not levels or price <= 0:
            return _allow('无VP结构位数据(fail-open)')

        info['price'] = price
        info['top_level'] = max(levels)
        info['bottom_level'] = min(levels)

        side = str(trade_side or '').lower()
        if side == 'short' and price > max(levels):
            return _block(
                f'现价 {price:.2f} 已越过全部VP结构位(最高 {max(levels):.2f})，'
                '单边拉升中不做均值回归空'
            )
        if side == 'long' and price < min(levels):
            return _block(
                f'现价 {price:.2f} 已跌破全部VP结构位(最低 {min(levels):.2f})，'
                '单边下杀中不做均值回归多'
            )
        return _allow(f'价格仍在VP结构位区间内({min(levels):.2f} ~ {max(levels):.2f})')

    def _adx_regime_shift_check(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """变盘熔断：ADX 短时间快速抬升时暂停均值回归首仓。

        均值回归靠横盘吃饭；近 N 根 K 线内 ADX 抬升超过阈值说明行情正从横盘
        切换到单边，此时逆着新方向开均值回归单容易被趋势碾压，等斜率放缓再进。
        - 只约束 RANGE_MEAN_REVERSION 首仓；
        - 无 ADX 序列或序列过短时 fail-open。
        """
        lookback_bars = max(2, int(self._safe_float(
            getattr(self, 'adx_regime_shift_lookback_bars', 6), 6
        )))
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'adx_regime_shift_enabled', True)),
            'blocked': False,
            'adx': 0.0,
            'rise': 0.0,
            'lookback_bars': lookback_bars,
            'reason': '',
        }

        def _allow(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        def _block(adx: float, rise: float, reason: str) -> Dict[str, Any]:
            info.update({'blocked': True, 'adx': adx, 'rise': rise, 'reason': reason})
            return info

        if not info['enabled']:
            return _allow('变盘熔断未启用')
        if not trend_context:
            return _allow('无趋势上下文(fail-open)')
        market_state = str(trend_context.get('market_state') or '').upper()
        if market_state != 'RANGE_MEAN_REVERSION':
            return _allow(f'非均值回归信号({market_state or "N/A"})不受变盘熔断限制')
        series = trend_context.get('adx_series') or []
        values = [self._safe_float(v, 0.0) for v in series]
        values = [v for v in values if v > 0]
        if len(values) < 2:
            return _allow('无ADX序列(fail-open)')

        adx_now = values[-1]
        base = values[-min(lookback_bars + 1, len(values))]
        rise = adx_now - base
        info['adx'] = adx_now
        info['rise'] = rise
        threshold = self._safe_float(getattr(self, 'adx_regime_shift_rise_block', 10.0), 10.0)
        if rise >= threshold:
            return _block(
                adx_now, rise,
                f'ADX 近{min(lookback_bars + 1, len(values))}根从 {base:.1f} 抬升到 '
                f'{adx_now:.1f}（+{rise:.1f} ≥ {threshold:.0f}），横盘转单边，暂停均值回归首仓',
            )
        return _allow(f'ADX抬升 {rise:+.1f} 未达阈值 {threshold:.0f}')

    def _htf_trend_gate_check(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """大周期（sr_timeframe，默认 1h）趋势过滤：禁止 5m 假突破在 1h 强反向趋势压制下逆势追首仓。"""
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'htf_trend_gate_enabled', False)),
            'blocked': False,
            'side': str(trade_side or '').lower(),
            'reason': '',
        }

        def _allow(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        if not info['enabled']:
            return _allow('大周期趋势门未启用')
        if not trend_context:
            return _allow('无趋势上下文(fail-open)')
        market_state = str(trend_context.get('market_state') or '').upper()
        if market_state not in ('TREND_UP', 'TREND_DOWN'):
            return _allow(f'非趋势信号({market_state or "N/A"})不受大周期趋势门限制')

        htf = str(getattr(self, 'sr_timeframe', '1h') or '1h')
        slow_p = int(getattr(self, 'slow_ema_period', 50) or 50)
        df_htf = self.fetch_ohlcv_df(timeframe=htf, limit=max(65, slow_p + 15))
        if df_htf is None or len(df_htf) < 25:
            return _allow('大周期K线不可用(fail-open)')
        try:
            fast_p = int(getattr(self, 'fast_ema_period', 20) or 20)
            atr_p = int(getattr(self, 'atr_period', 14) or 14)
            closes = df_htf['close'].astype(float)
            highs = df_htf['high'].astype(float)
            lows = df_htf['low'].astype(float)
            htf_fast = self._safe_float(closes.ewm(span=fast_p, adjust=False).mean().iloc[-1], 0.0)
            htf_slow = self._safe_float(closes.ewm(span=slow_p, adjust=False).mean().iloc[-1], 0.0)
            prev_close = closes.shift(1)
            tr = (highs - lows).combine((highs - prev_close).abs(), max).combine((lows - prev_close).abs(), max)
            htf_atr = self._safe_float(tr.rolling(atr_p).mean().iloc[-1], 0.0)
            price = self._safe_float(trend_context.get('price'), self._safe_float(closes.iloc[-1], 0.0))
        except Exception as exc:
            return _allow(f'大周期指标异常(fail-open): {exc}')

        if htf_fast <= 0 or htf_slow <= 0 or price <= 0:
            return _allow('大周期均线无效(fail-open)')

        buf_mult = self._safe_float(getattr(self, 'htf_trend_gate_atr_buffer', 0.15), 0.15)
        buf = htf_atr * buf_mult if htf_atr > 0 else 0.0
        side = info['side']
        # 大周期极端 RSI 硬锁：使用标准 Wilder 平滑(RMA)与交易所图表对齐，避免 SMA 虚高误锁
        try:
            rsi_p = max(2, int(getattr(self, 'rsi_period', 14) or 14))
            delta = closes.diff()
            gain = delta.clip(lower=0.0).ewm(alpha=1.0 / rsi_p, adjust=False, min_periods=rsi_p).mean()
            loss = (-delta.clip(upper=0.0)).ewm(alpha=1.0 / rsi_p, adjust=False, min_periods=rsi_p).mean()
            last_gain = self._safe_float(gain.iloc[-1], 0.0)
            last_loss = self._safe_float(loss.iloc[-1], 0.0)
            if last_loss > 0:
                htf_rsi = 100.0 - (100.0 / (1.0 + (last_gain / last_loss)))
            elif last_gain > 0:
                htf_rsi = 100.0
            else:
                htf_rsi = 50.0
        except Exception:
            htf_rsi = 50.0
        htf_oversold = self._safe_float(getattr(self, 'htf_rsi_extreme_oversold_block', 26.0), 26.0)
        htf_overbought = self._safe_float(getattr(self, 'htf_rsi_extreme_overbought_block', 74.0), 74.0)
        if side == 'short' and htf_oversold > 0 and htf_rsi < htf_oversold:
            info['blocked'] = True
            info['reason'] = (
                f'{htf} 大周期 RSI={htf_rsi:.1f} < {htf_oversold:.0f} 极端超卖，暴跌末端随时暴力V反，禁止追空地板'
            )
            return info
        if side == 'long' and htf_overbought > 0 and htf_rsi > htf_overbought:
            info['blocked'] = True
            info['reason'] = (
                f'{htf} 大周期 RSI={htf_rsi:.1f} > {htf_overbought:.0f} 极端超买，狂拉末端随时插针回落，禁止顶部追多'
            )
            return info

        if side == 'long' and htf_fast < htf_slow and price < (htf_fast - buf):
            info['blocked'] = True
            info['reason'] = (
                f'{htf} 处于空头压制(EMA{self.fast_ema_period}={htf_fast:.2f} < '
                f'EMA{self.slow_ema_period}={htf_slow:.2f}，现价 {price:.2f} 未站上 {htf} EMA{self.fast_ema_period})，'
                f'拒绝 5m 逆大势追多'
            )
            return info
        if side == 'short' and htf_fast > htf_slow and price > (htf_fast + buf):
            info['blocked'] = True
            info['reason'] = (
                f'{htf} 处于多头排列(EMA{self.fast_ema_period}={htf_fast:.2f} > '
                f'EMA{self.slow_ema_period}={htf_slow:.2f}，现价 {price:.2f} 未跌破 {htf} EMA{self.fast_ema_period})，'
                f'拒绝 5m 逆大势追空'
            )
            return info
        return _allow(f'{htf} 大周期方向兼容')

    def _volume_flow_gate_check(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """量能确认门（RVOL 相对成交量比率 + 阴阳量比）：拦截横盘缩量假金叉/死叉与无量死猫跳。"""
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'volume_flow_gate_enabled', False)),
            'blocked': False,
            'side': str(trade_side or '').lower(),
            'rvol': 1.0,
            'reason': '',
        }

        def _allow(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        if not info['enabled']:
            return _allow('量能确认门未启用')
        if not trend_context:
            return _allow('无趋势上下文(fail-open)')
        market_state = str(trend_context.get('market_state') or '').upper()
        if market_state not in ('TREND_UP', 'TREND_DOWN'):
            return _allow(f'非趋势信号({market_state or "N/A"})不受量能门限制')
        if 'rvol' not in trend_context or trend_context.get('rvol') is None:
            return _allow('无RVOL数据(fail-open)')

        rvol = self._safe_float(trend_context.get('rvol'), 1.0)
        info['rvol'] = rvol
        if rvol <= 0:
            return _allow('RVOL无效(fail-open)')

        min_rvol = self._safe_float(getattr(self, 'volume_gate_min_rvol', 0.65), 0.65)
        if rvol < min_rvol:
            info['blocked'] = True
            info['reason'] = (
                f'当前相对量能 RVOL={rvol:.2f} < {min_rvol:.2f}（成交量萎缩），'
                f'拒绝缩量假突破追{"多" if info["side"] == "long" else "空"}'
            )
            return info

        up_vol = self._safe_float(trend_context.get('up_vol_sum'), 0.0)
        down_vol = self._safe_float(trend_context.get('down_vol_sum'), 0.0)
        dir_ratio = self._safe_float(
            getattr(self, 'volume_gate_directional_min_ratio', 0.80), 0.80
        )
        if up_vol > 0 and down_vol > 0 and rvol < 1.05:
            if info['side'] == 'long' and (up_vol / down_vol) < dir_ratio:
                info['blocked'] = True
                info['reason'] = (
                    f'近6根阳线量/阴线量={up_vol/down_vol:.2f} < {dir_ratio:.2f} 且 RVOL={rvol:.2f} 未放量，'
                    '属缩量反抽诱多，拒绝开多'
                )
                return info
            if info['side'] == 'short' and (down_vol / up_vol) < dir_ratio:
                info['blocked'] = True
                info['reason'] = (
                    f'近6根阴线量/阳线量={down_vol/up_vol:.2f} < {dir_ratio:.2f} 且 RVOL={rvol:.2f} 未放量，'
                    '属缩量回调诱空，拒绝开空'
                )
                return info

        return _allow(f'量能健康(RVOL={rvol:.2f})')

    def _fetch_derivatives_snapshot(self) -> Optional[Dict[str, Any]]:
        """获取 Gate.io 原生衍生品数据（主动买卖比 lsr_taker、持仓量 OI 变化率、资金费率与盘口前20档买卖比）。"""
        now = time.time()
        cache = getattr(self, '_derivatives_snapshot_cache', None)
        if isinstance(cache, dict) and (now - self._safe_float(cache.get('ts'), 0.0)) < 20.0:
            return cache.get('data')

        ex = getattr(self, 'exchange', None)
        if ex is None:
            return None

        snapshot: Dict[str, Any] = {}
        stats_fn = getattr(ex, 'publicFuturesGetSettleContractStats', None)
        if callable(stats_fn):
            try:
                contract_name = str(getattr(self, 'symbol', 'BTC/USDT:USDT')).split(':')[0].replace('/', '_')
                rows = stats_fn({'settle': 'usdt', 'contract': contract_name, 'interval': '5m', 'limit': 6})
                if isinstance(rows, list) and len(rows) >= 2:
                    last_row = rows[-1] or {}
                    prev_row = rows[-2] or {}
                    lsr_last = self._safe_float(last_row.get('lsr_taker'), 0.0)
                    lsr_prev = self._safe_float(prev_row.get('lsr_taker'), lsr_last)
                    taker_lsr = (lsr_last * 0.6 + lsr_prev * 0.4) if (lsr_last > 0 and lsr_prev > 0) else lsr_last
                    oi_now = self._safe_float(last_row.get('open_interest'), 0.0)
                    base_idx = max(0, len(rows) - 4)
                    oi_base = self._safe_float((rows[base_idx] or {}).get('open_interest'), 0.0)
                    oi_change_pct = ((oi_now - oi_base) / oi_base) if (oi_now > 0 and oi_base > 0) else 0.0
                    funding_rate = self._safe_float(last_row.get('last_funding_rate'), 0.0)
                    snapshot['taker_lsr'] = taker_lsr
                    snapshot['oi_change_pct'] = oi_change_pct
                    snapshot['funding_rate'] = funding_rate
            except Exception as exc:
                print(f"⚠️ 获取合约统计数据失败(fail-open): {exc}")

        if bool(getattr(self, 'orderbook_gate_enabled', True)):
            ob_fn = getattr(ex, 'fetch_order_book', None)
            if callable(ob_fn):
                try:
                    ob_depth = min(
                        max(10, int(self._safe_float(getattr(self, 'orderbook_depth_limit', 50), 50))),
                        100,
                    )
                    ob = ob_fn(self.symbol, limit=ob_depth)
                    bids = (ob or {}).get('bids') or []
                    asks = (ob or {}).get('asks') or []
                    bid_vol = sum(self._safe_float(b[1], 0.0) for b in bids[:ob_depth] if len(b) >= 2)
                    ask_vol = sum(self._safe_float(a[1], 0.0) for a in asks[:ob_depth] if len(a) >= 2)
                    if bid_vol > 0 and ask_vol > 0:
                        snapshot['bid_ask_ratio'] = bid_vol / ask_vol
                        snapshot['orderbook_depth_limit'] = ob_depth
                except Exception as exc:
                    print(f"⚠️ 获取盘口深度数据失败(fail-open): {exc}")

        if not snapshot:
            return None
        self._derivatives_snapshot_cache = {'ts': now, 'data': snapshot}
        return snapshot

    def _derivatives_flow_gate_check(
        self,
        trade_side: str,
        trend_context: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """衍生品筹码与盘口流向门：校验主动买卖比(Taker LSR)、持仓量(OI)变化、极端资金费率及盘口深度墙。"""
        info: Dict[str, Any] = {
            'enabled': bool(getattr(self, 'derivatives_flow_gate_enabled', False)),
            'blocked': False,
            'side': str(trade_side or '').lower(),
            'reason': '',
        }

        def _allow(reason: str) -> Dict[str, Any]:
            info['reason'] = reason
            return info

        if not info['enabled']:
            return _allow('衍生品流向门未启用')
        if not trend_context:
            return _allow('无趋势上下文(fail-open)')
        market_state = str(trend_context.get('market_state') or '').upper()
        if market_state not in ('TREND_UP', 'TREND_DOWN'):
            return _allow(f'非趋势信号({market_state or "N/A"})不受衍生品流向门限制')

        snap = self._fetch_derivatives_snapshot()
        if not snap:
            return _allow('衍生品快照不可用(fail-open)')

        side = info['side']
        taker_lsr = self._safe_float(snap.get('taker_lsr'), 0.0)
        oi_change_pct = self._safe_float(snap.get('oi_change_pct'), 0.0)
        funding_rate = self._safe_float(snap.get('funding_rate'), 0.0)
        bid_ask_ratio = self._safe_float(snap.get('bid_ask_ratio'), 0.0)

        long_min_lsr = self._safe_float(getattr(self, 'derivatives_long_min_taker_lsr', 0.72), 0.72)
        short_max_lsr = self._safe_float(getattr(self, 'derivatives_short_max_taker_lsr', 1.38), 1.38)
        oi_drop_block = self._safe_float(getattr(self, 'derivatives_oi_drop_block_pct', 0.0035), 0.0035)
        funding_extreme = self._safe_float(getattr(self, 'funding_rate_extreme_block', 0.0004), 0.0004)
        ob_depth = min(
            max(
                10,
                int(
                    self._safe_float(
                        snap.get('orderbook_depth_limit', getattr(self, 'orderbook_depth_limit', 50)),
                        50,
                    )
                ),
            ),
            100,
        )
        ob_long_min = self._safe_float(getattr(self, 'orderbook_long_min_bid_ask_ratio', 0.30), 0.30)
        ob_short_max = self._safe_float(getattr(self, 'orderbook_short_max_bid_ask_ratio', 3.30), 3.30)
        ob_wall_cooldown = max(
            self._safe_float(getattr(self, 'orderbook_wall_cooldown_sec', 60.0), 60.0),
            0.0,
        )
        ob_clear_polls = max(
            1, int(self._safe_float(getattr(self, 'orderbook_wall_clear_confirm_polls', 2), 2))
        )
        ob_strong_clear_long = max(
            self._safe_float(getattr(self, 'orderbook_wall_strong_clear_long_ratio', 1.20), 1.20),
            1.0,
        )
        ob_strong_clear_short = min(
            max(
                self._safe_float(getattr(self, 'orderbook_wall_strong_clear_short_ratio', 0.83), 0.83),
                0.05,
            ),
            1.0,
        )
        wall_mem_map = getattr(self, '_orderbook_wall_memory', None)
        if not isinstance(wall_mem_map, dict):
            wall_mem_map = {}
            self._orderbook_wall_memory = wall_mem_map
        now_ts = time.time()

        if side == 'long':
            if taker_lsr > 0 and taker_lsr < long_min_lsr:
                info['blocked'] = True
                info['reason'] = (
                    f'主动买卖比 Taker LSR={taker_lsr:.2f} < {long_min_lsr:.2f}（主动砸盘卖单明显占优），'
                    '拒绝逆资金流追多'
                )
                return info
            if oi_drop_block > 0 and oi_change_pct <= -oi_drop_block and (taker_lsr <= 0 or taker_lsr < 0.95):
                info['blocked'] = True
                info['reason'] = (
                    f'合约持仓量 OI 近15m下降 {oi_change_pct*100:.2f}% (≤-{oi_drop_block*100:.2f}%) '
                    f'且主动买盘偏弱(LSR={taker_lsr:.2f})，属空头平仓减仓反抽，拒绝追多'
                )
                return info
            if funding_extreme > 0 and funding_rate >= funding_extreme:
                info['blocked'] = True
                info['reason'] = (
                    f'当前资金费率 {funding_rate*100:.4f}% >= {funding_extreme*100:.4f}%（多头极度拥挤），拒绝高位追多'
                )
                return info
            if bool(getattr(self, 'orderbook_gate_enabled', True)) and bid_ask_ratio > 0:
                if bid_ask_ratio < ob_long_min:
                    wall_mem_map['long'] = {
                        'ts': now_ts,
                        'ratio': bid_ask_ratio,
                        'healthy_polls': 0,
                    }
                    info['blocked'] = True
                    info['reason'] = (
                        f'盘口前{ob_depth}档买/卖墙比={bid_ask_ratio:.2f} < {ob_long_min:.2f}（上方卖单压盘墙过厚），暂缓开多'
                    )
                    return info
                if ob_wall_cooldown > 0 and 'long' in wall_mem_map:
                    mem = wall_mem_map['long']
                    elapsed = now_ts - self._safe_float(mem.get('ts'), 0.0)
                    if 0.0 <= elapsed < ob_wall_cooldown:
                        if bid_ask_ratio >= ob_strong_clear_long:
                            wall_mem_map.pop('long', None)
                        else:
                            clear_threshold = min(ob_long_min / 0.70, 0.85)
                            if bid_ask_ratio >= clear_threshold:
                                mem['healthy_polls'] = int(mem.get('healthy_polls', 0)) + 1
                            else:
                                mem['healthy_polls'] = 0
                            if mem['healthy_polls'] < ob_clear_polls:
                                info['blocked'] = True
                                info['reason'] = (
                                    f"盘口压盘墙记忆冷却中(前值={self._safe_float(mem.get('ratio'), 0.0):.2f}, "
                                    f"当前={bid_ask_ratio:.2f}, 已过{int(elapsed)}s/{int(ob_wall_cooldown)}s, "
                                    f"恢复确认={mem['healthy_polls']}/{ob_clear_polls})，防瞬时撤单诱多"
                                )
                                return info
                            wall_mem_map.pop('long', None)
                    else:
                        wall_mem_map.pop('long', None)
        elif side == 'short':
            if taker_lsr > 0 and taker_lsr > short_max_lsr:
                info['blocked'] = True
                info['reason'] = (
                    f'主动买卖比 Taker LSR={taker_lsr:.2f} > {short_max_lsr:.2f}（主动扫货买盘明显占优），'
                    '拒绝逆资金流追空'
                )
                return info
            if oi_drop_block > 0 and oi_change_pct <= -oi_drop_block and taker_lsr > 1.05:
                info['blocked'] = True
                info['reason'] = (
                    f'合约持仓量 OI 近15m下降 {oi_change_pct*100:.2f}% (≤-{oi_drop_block*100:.2f}%) '
                    f'且主动买盘占优(LSR={taker_lsr:.2f})，属多头减仓洗盘非真破位，拒绝追空'
                )
                return info
            if funding_extreme > 0 and funding_rate <= -funding_extreme:
                info['blocked'] = True
                info['reason'] = (
                    f'当前资金费率 {funding_rate*100:.4f}% <= -{funding_extreme*100:.4f}%（空头极度拥挤防逼空），拒绝地板追空'
                )
                return info
            if bool(getattr(self, 'orderbook_gate_enabled', True)) and bid_ask_ratio > 0:
                if bid_ask_ratio > ob_short_max:
                    wall_mem_map['short'] = {
                        'ts': now_ts,
                        'ratio': bid_ask_ratio,
                        'healthy_polls': 0,
                    }
                    info['blocked'] = True
                    info['reason'] = (
                        f'盘口前{ob_depth}档买/卖墙比={bid_ask_ratio:.2f} > {ob_short_max:.2f}（下方买单托盘墙过厚），暂缓开空'
                    )
                    return info
                if ob_wall_cooldown > 0 and 'short' in wall_mem_map:
                    mem = wall_mem_map['short']
                    elapsed = now_ts - self._safe_float(mem.get('ts'), 0.0)
                    if 0.0 <= elapsed < ob_wall_cooldown:
                        if bid_ask_ratio <= ob_strong_clear_short:
                            wall_mem_map.pop('short', None)
                        else:
                            clear_threshold = max(ob_short_max * 0.70, 1.25)
                            if bid_ask_ratio <= clear_threshold:
                                mem['healthy_polls'] = int(mem.get('healthy_polls', 0)) + 1
                            else:
                                mem['healthy_polls'] = 0
                            if mem['healthy_polls'] < ob_clear_polls:
                                info['blocked'] = True
                                info['reason'] = (
                                    f"盘口托盘墙记忆冷却中(前值={self._safe_float(mem.get('ratio'), 0.0):.2f}, "
                                    f"当前={bid_ask_ratio:.2f}, 已过{int(elapsed)}s/{int(ob_wall_cooldown)}s, "
                                    f"恢复确认={mem['healthy_polls']}/{ob_clear_polls})，防瞬时闪断空在吸收底"
                                )
                                return info
                            wall_mem_map.pop('short', None)
                    else:
                        wall_mem_map.pop('short', None)

        return _allow(
            f'衍生品流向健康(LSR={taker_lsr:.2f}, OI变化={oi_change_pct*100:+.2f}%, 费率={funding_rate*100:.4f}%, 盘口比={bid_ask_ratio:.2f})'
        )

    def _check_layer1_stale_escape(
        self,
        position: Dict[str, Any],
        current_profit_pct: float,
        context: Optional[Dict[str, Any]],
    ) -> bool:
        """第 1 层超时 & 动能转弱微利保本撤退：避免首仓买在反弹顶部横盘数小时后挨瀑布。"""
        if not bool(getattr(self, 'layer1_stale_escape_enabled', False)):
            return False
        if int(getattr(self.state, 'layer', 0) or 0) != 1 or bool(getattr(self.state, 'activated', False)):
            return False
        last_fill_str = str(getattr(self.state, 'last_fill_time', '') or '').strip()
        if not last_fill_str:
            return False
        try:
            fill_dt = datetime.fromisoformat(last_fill_str)
            held_min = (datetime.now() - fill_dt).total_seconds() / 60.0
        except Exception:
            return False
        stale_min = self._safe_float(getattr(self, 'layer1_stale_escape_minutes', 45.0), 45.0)
        if held_min < stale_min:
            return False
        ultra_min = max(
            self._safe_float(getattr(self, 'layer1_ultra_stale_escape_minutes', 60.0), 60.0),
            stale_min,
        )
        adx_val = self._safe_float((context or {}).get('adx'), 25.0)
        if held_min >= ultra_min and (adx_val < 22.0 or held_min >= ultra_min * 1.5):
            min_profit = self._safe_float(
                getattr(self, 'layer1_ultra_stale_min_profit_pct', -0.0005),
                -0.0005,
            )
        else:
            min_profit = self._safe_float(getattr(self, 'layer1_stale_breakeven_pct', 0.0018), 0.0018)
        if current_profit_pct < min_profit:
            return False
        pos_side = str(position.get('side') or getattr(self.state, 'position_side', '') or '').lower()
        is_counter = bool((context or {}).get('counter_trend', False))
        rsi = self._safe_float((context or {}).get('rsi'), 50.0)
        # 顺势推进中禁止因持仓超时误杀主浪（空单 RSI < 45 或多单 RSI > 55 且非逆势）
        momentum_pushing = (
            not is_counter
            and (
                (pos_side == 'long' and rsi > 55.0)
                or (pos_side == 'short' and rsi > 0 and rsi < 45.0)
            )
        )
        if momentum_pushing:
            return False
        momentum_weak = (
            is_counter
            or (pos_side == 'long' and rsi > 0 and rsi < 48.0)
            or (pos_side == 'short' and rsi > 52.0)
            or held_min >= stale_min * 2.0
        )
        if not momentum_weak:
            return False
        print(
            f"🎯 首仓超时保本撤退触发: 第1层已持仓 {held_min:.0f} 分钟(≥{stale_min:.0f}m)未激活常规止盈且动能转弱，"
            f"当前收益 {current_profit_pct*100:.2f}% >= 保本线 {min_profit*100:.2f}%，执行微利撤退"
        )
        self._pending_exit_prefer_maker = True
        return True

    def _build_first_entry_plan(
        self,
        trade_side: str,
        current_price: float,
        sr: Optional[Dict[str, Any]],
        trend_context: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        side = trade_side.lower()
        order_side = 'sell' if side == 'short' else 'buy'
        plan = {
            'entry_type': 'limit',
            'entry_price': 0.0,
            'source': 'structure',
            'order_side': order_side,
        }
        maker_offset = min(max(self.level_offset_pct * 0.5, 0.00015), 0.0003)

        if self._first_entry_should_use_aggressive_trend_plan(side, trend_context):
            if self.strong_trend_entry_mode == 'market':
                plan['entry_type'] = 'market'
                plan['entry_price'] = current_price
                plan['source'] = 'strong_trend_market'
                return plan

            if self.strong_trend_entry_mode == 'passive_limit':
                if side == 'long':
                    plan['entry_price'] = current_price * (1 - maker_offset)
                else:
                    plan['entry_price'] = current_price * (1 + maker_offset)
                plan['source'] = 'strong_trend_passive_maker'
                return plan

            offset = self.strong_trend_limit_offset_pct
            if side == 'long':
                plan['entry_price'] = current_price * (1 + offset)
            else:
                plan['entry_price'] = current_price * (1 - offset)
            plan['source'] = 'strong_trend_marketable_limit'
            return plan

        atr_value = self._safe_float((trend_context or {}).get('atr'), 0.0)
        atr_pullback_ratio = (atr_value / current_price) * self.strong_trend_pullback_atr_ratio if current_price > 0 else 0.0
        allowed_pullback_pct = max(
            self.level_offset_pct,
            min(self.strong_trend_max_pullback_pct, atr_pullback_ratio) if atr_pullback_ratio > 0 else self.level_offset_pct,
        )

        if self._first_entry_requires_trend_pullback(side, trend_context):
            label = '阻力' if side == 'short' else '支撑'
            plan.update(
                source='strong_trend_structure_pullback',
                blocked=True,
                reason=f'强趋势 RSI 热区缺少足够远的{label}，等待结构回撤',
            )
            if not math.isfinite(current_price) or current_price <= 0:
                return plan

            # 热区报价必须锚定结构，且经价格精度处理后仍深于普通回撤报价。
            min_distance = current_price * max(allowed_pullback_pct, maker_offset)
            direction = 1 if side == 'short' else -1
            levels = (sr or {}).get('resistance' if side == 'short' else 'support') or []
            candidates = []
            for level in levels:
                structure_price = self._safe_float(level) * (1 - direction * self.level_offset_pct)
                if not (0 < structure_price < math.inf
                        and direction * (structure_price - current_price) > min_distance):
                    continue
                rounded_price = self._price_to_precision(structure_price)
                if (0 < rounded_price < math.inf
                        and direction * (rounded_price - current_price) > min_distance):
                    candidates.append(rounded_price)
            if candidates:
                nearest_price = min(candidates) if side == 'short' else max(candidates)
                plan.update(entry_price=nearest_price, blocked=False, reason='')
            return plan

        if sr:
            if side == 'short':
                levels = sr['resistance']
                if levels:
                    preferred_price = levels[0] * (1 - self.level_offset_pct)
                    if trend_context and str(trend_context.get('signal') or '').upper() == 'SHORT':
                        max_chase_price = current_price * (1 + allowed_pullback_pct)
                        plan['entry_price'] = min(preferred_price, max_chase_price)
                        plan['source'] = 'structure_clamped_short'
                    else:
                        min_entry_price = current_price * (1 + self.level_offset_pct)
                        plan['entry_price'] = max(preferred_price, min_entry_price)
                else:
                    plan['entry_price'] = current_price * (1 + self.level_offset_pct)
                    plan['source'] = 'fallback_short'
            else:
                levels = sr['support']
                if levels:
                    preferred_price = levels[0] * (1 + self.level_offset_pct)
                    if trend_context and str(trend_context.get('signal') or '').upper() == 'LONG':
                        min_chase_price = current_price * (1 - allowed_pullback_pct)
                        plan['entry_price'] = max(preferred_price, min_chase_price)
                        plan['source'] = 'structure_clamped_long'
                    else:
                        max_entry_price = current_price * (1 - self.level_offset_pct)
                        plan['entry_price'] = min(preferred_price, max_entry_price)
                else:
                    plan['entry_price'] = current_price * (1 - self.level_offset_pct)
                    plan['source'] = 'fallback_long'
        else:
            plan['entry_price'] = current_price * (
                (1 + self.level_offset_pct) if side == 'short' else (1 - self.level_offset_pct)
            )
            plan['source'] = 'no_structure_fallback'

        return plan

    # =========================================================
    # 支撑阻力
    # =========================================================
    def _dedupe_price_levels(self, levels: List[float], min_gap_ratio=0.002) -> List[float]:
        """
        去重 / 合并过近价位
        min_gap_ratio = 0.2%
        """
        if not levels:
            return []

        levels = sorted(levels)
        merged = [levels[0]]
        for lv in levels[1:]:
            if abs(lv - merged[-1]) / merged[-1] >= min_gap_ratio:
                merged.append(lv)
        return merged

    def _timeframe_seconds(self, timeframe: Optional[str]) -> float:
        value = str(timeframe or self.timeframe).strip().lower()
        try:
            if value.endswith("m"):
                return float(value[:-1]) * 60
            if value.endswith("h"):
                return float(value[:-1]) * 3600
            if value.endswith("d"):
                return float(value[:-1]) * 86400
            if value.endswith("w"):
                return float(value[:-1]) * 604800
        except ValueError:
            return float("inf")
        return float("inf")

    def _structure_timeframes_for_layer(self, layer_num: int) -> List[str]:
        candidates: List[str] = [str(self.sr_timeframe)]
        if int(layer_num or 1) == 2:
            candidates.append(str(self.timeframe))
        sr_sec = self._timeframe_seconds(self.sr_timeframe)
        for fallback_tf in getattr(self, 'sr_fallback_timeframes', ['4h', '1d', '3d', '1w']) or []:
            tf_str = str(fallback_tf or '').strip()
            if tf_str and self._timeframe_seconds(tf_str) > sr_sec:
                candidates.append(tf_str)

        unique: List[str] = []
        for timeframe in sorted(candidates, key=self._timeframe_seconds):
            if timeframe not in unique:
                unique.append(timeframe)
        return unique

    def _find_volume_profile_levels(self, timeframe=None, lookback=100) -> List[float]:
        timeframe = str(timeframe or self.sr_timeframe)
        lookback = max(int(lookback or 100), 20)
        fetch_limit = max(lookback, self.atr_period + 20)
        df = self.fetch_ohlcv_df(timeframe=timeframe, limit=fetch_limit)
        if df is None or df.empty:
            return []

        df = self.add_indicators(df)
        closed_df = df.iloc[:-1] if len(df) > 1 else df
        window = closed_df.tail(lookback).copy()
        if window.empty:
            return []

        price_min = self._safe_float(window['low'].min(), 0.0)
        price_max = self._safe_float(window['high'].max(), 0.0)
        price_range = max(price_max - price_min, 0.0)
        if price_min <= 0 or price_max <= 0 or price_range <= 0:
            return []

        atr_value = self._safe_float(window['atr'].iloc[-1], 0.0)
        fallback_width = price_range / 50 if price_range > 0 else 0.0
        bin_width = max(atr_value * 0.5, fallback_width, price_min * 0.0005)
        if bin_width <= 0:
            return []

        bin_count = max(int(price_range / bin_width) + 1, 1)
        volume_bins = [0.0] * bin_count

        for row in window.itertuples(index=False):
            candle_low = self._safe_float(getattr(row, 'low', 0.0), 0.0)
            candle_high = self._safe_float(getattr(row, 'high', 0.0), 0.0)
            volume = max(self._safe_float(getattr(row, 'volume', 0.0), 0.0), 0.0)
            if volume <= 0:
                continue

            start_price = min(candle_low, candle_high)
            end_price = max(candle_low, candle_high)
            start_idx = min(max(int((start_price - price_min) / bin_width), 0), bin_count - 1)
            end_idx = min(max(int((end_price - price_min) / bin_width), 0), bin_count - 1)

            touched_bins = max(end_idx - start_idx + 1, 1)
            volume_per_bin = volume / touched_bins
            for idx in range(start_idx, end_idx + 1):
                volume_bins[idx] += volume_per_bin

        non_empty = [
            (idx, volume)
            for idx, volume in enumerate(volume_bins)
            if volume > 0
        ]
        if not non_empty:
            return []
        avg_vol = sum(v for _, v in non_empty) / len(non_empty)
        ranked_bins = sorted(
            non_empty,
            key=lambda item: (-item[1], item[0]),
        )
        major_bins = [item for item in ranked_bins if item[1] >= avg_vol * 1.25][:2]
        if not major_bins:
            major_bins = ranked_bins[:1]
        top_levels = [
            price_min + (idx + 0.5) * bin_width
            for idx, _ in major_bins
        ]
        return self._dedupe_price_levels(top_levels, min_gap_ratio=0.004)

    def find_support_resistance(self, lookback=30, timeframe: Optional[str] = None):
        """
        返回支撑 / 阻力候选
        来源：
        - recent high / low & 5-bar fractal swing highs / lows
        - pivot r1/r2/r3, s1/s2/s3 (非跨大周期回退时)
        - Volume Profile 筹码峰
        - EMA20 上下偏移
        """
        timeframe = str(timeframe or self.sr_timeframe)
        is_htf = self._timeframe_seconds(timeframe) > self._timeframe_seconds(
            getattr(self, 'sr_timeframe', '1h')
        )
        effective_lookback = (
            max(int(lookback or 30), int(getattr(self, 'sr_htf_lookback', 100) or 100))
            if is_htf
            else int(lookback or 30)
        )
        df = self.fetch_ohlcv_df(timeframe=timeframe, limit=effective_lookback + 40)
        if df is None:
            return None

        current_price = self._safe_float(df['close'].iloc[-1])
        high = df['high']
        low = df['low']
        close = df['close']
        prev_close = close.shift(1)

        closed_df = df.iloc[:-1] if len(df) > 1 else df
        window_df = closed_df.tail(effective_lookback)
        recent_high = window_df['high'].max()
        recent_low = window_df['low'].min()

        swing_highs: List[float] = []
        swing_lows: List[float] = []
        high_vals = [self._safe_float(v, 0.0) for v in window_df['high'].tolist()]
        low_vals = [self._safe_float(v, 0.0) for v in window_df['low'].tolist()]
        for idx in range(2, len(window_df) - 2):
            h_val = high_vals[idx]
            l_val = low_vals[idx]
            if h_val > 0 and h_val >= max(high_vals[idx - 2 : idx]) and h_val >= max(high_vals[idx + 1 : idx + 3]):
                swing_highs.append(h_val)
            if l_val > 0 and l_val <= min(low_vals[idx - 2 : idx]) and l_val <= min(low_vals[idx + 1 : idx + 3]):
                swing_lows.append(l_val)

        tr1 = high - low
        tr2 = (high - prev_close).abs()
        tr3 = (low - prev_close).abs()
        atr = self._safe_float(pd.concat([tr1, tr2, tr3], axis=1).max(axis=1).rolling(self.atr_period).mean().iloc[-1], 0.0)
        structure_gap_ratio = self._gap_ratio(
            current_price=current_price,
            atr_value=atr,
            base_pct=self.structure_min_gap_pct,
            atr_multiplier=self.structure_min_gap_atr_multiplier,
        )
        if is_htf:
            structure_gap_ratio = min(
                structure_gap_ratio,
                max(self._safe_float(self.structure_min_gap_pct, 0.005) * 1.5, 0.008),
            )

        last = closed_df.iloc[-1]
        pivot = (last['high'] + last['low'] + last['close']) / 3

        r1 = 2 * pivot - last['low']
        s1 = 2 * pivot - last['high']
        r2 = pivot + (last['high'] - last['low'])
        s2 = pivot - (last['high'] - last['low'])
        r3 = last['high'] + 2 * (pivot - last['low'])
        s3 = last['low'] - 2 * (last['high'] - pivot)

        ema20 = close.ewm(span=20, adjust=False).mean().iloc[-1]

        if is_htf:
            # 跨大周期（4h/1d/3d/1w）回退寻址时，只采用真实历史波段高低点与筹码峰，剔除单根K线算出的虚轴点(Pivot)
            raw_res = [recent_high] + swing_highs
            raw_sup = [recent_low] + swing_lows
        else:
            # 小周期 Pivot 仅保留落在历史真实最高/最低区间内的日内轴点；超出当前周期高低点极值的虚轴点一律剔除，交由大周期真实结构寻址
            in_range_res = [r for r in (r1, r2, r3) if r <= recent_high]
            in_range_sup = [s for s in (s1, s2, s3) if s >= recent_low]
            raw_res = in_range_res + [recent_high] + swing_highs
            raw_sup = in_range_sup + [recent_low] + swing_lows
        if self.use_ema_structure:
            raw_res.append(ema20 * 1.01)
            raw_sup.append(ema20 * 0.99)

        vp_levels = self._find_volume_profile_levels(timeframe=timeframe, lookback=max(100, effective_lookback))
        vp_resistance = [x for x in vp_levels if x > current_price]
        vp_support = [x for x in vp_levels if x < current_price]
        raw_res.extend(vp_resistance)
        raw_sup.extend(vp_support)

        resistance_candidates = [x for x in raw_res if x > current_price]
        support_candidates = [x for x in raw_sup if x < current_price]

        resistance_candidates = self._dedupe_price_levels(
            sorted(set(resistance_candidates)),
            min_gap_ratio=structure_gap_ratio,
        )
        support_candidates = self._dedupe_price_levels(
            sorted(set(support_candidates), reverse=False),
            min_gap_ratio=structure_gap_ratio,
        )

        # support 要从“离当前最近”往下排，所以逆序
        support_candidates = sorted(support_candidates, reverse=True)

        # 供 SR 入场闸门使用的关键结构位：包含真实 VP 筹码峰、全局前高/前低以及近 8 根已收盘 K 线局部高低点，剔除单根 Pivot 噪音
        local_window = closed_df.tail(min(8, len(closed_df)))
        local_high = float(local_window['high'].max()) if len(local_window) > 0 else recent_high
        local_low = float(local_window['low'].min()) if len(local_window) > 0 else recent_low
        key_res_raw = [x for x in (list(vp_resistance) + [recent_high, local_high] + swing_highs) if x > current_price]
        key_sup_raw = [x for x in (list(vp_support) + [recent_low, local_low] + swing_lows) if x < current_price]
        key_resistance = self._dedupe_price_levels(
            sorted(set(key_res_raw)),
            min_gap_ratio=structure_gap_ratio,
        )
        key_support = sorted(
            self._dedupe_price_levels(
                sorted(set(key_sup_raw), reverse=False),
                min_gap_ratio=structure_gap_ratio,
            ),
            reverse=True,
        )

        max_cands = 10 if is_htf else 5
        result = {
            'timeframe': timeframe,
            'current_price': current_price,
            'gap_ratio': structure_gap_ratio,
            'atr': atr,
            'vp_levels': vp_levels,
            'vp_resistance': sorted(vp_resistance),
            'vp_support': sorted(vp_support, reverse=True),
            'key_resistance': key_resistance[:max_cands],
            'key_support': key_support[:max_cands],
            'resistance': resistance_candidates[:max_cands],
            'support': support_candidates[:max_cands]
        }

        sr_log_cache = getattr(self, '_sr_log_cache', None)
        if not isinstance(sr_log_cache, dict):
            sr_log_cache = {}
            self._sr_log_cache = sr_log_cache
        sr_sig = (
            tuple(round(float(x), 0) for x in vp_levels),
            tuple(round(float(x), 0) for x in result['resistance']),
            tuple(round(float(x), 0) for x in result['support']),
        )
        now_sr = time.time()
        last_sr_entry = sr_log_cache.get(timeframe)
        if (
            not last_sr_entry
            or last_sr_entry[0] != sr_sig
            or (now_sr - float(last_sr_entry[1])) >= 300.0
        ):
            sr_log_cache[timeframe] = (sr_sig, now_sr)
            print(f"📊 支撑阻力[{timeframe}]: 当前价={current_price:.2f}")
            print(f"  VP结构位: {[f'{x:.2f}' for x in vp_levels]}")
            print(f"  阻力: {[f'{x:.2f}' for x in result['resistance']]}")
            print(f"  支撑: {[f'{x:.2f}' for x in result['support']]}")

        return result

    def _select_structure_entry_price(
        self,
        side: str,
        layer_num: int,
        current_price: float,
        avg_price: float,
        pending_entry_price: Optional[float] = None,
        phase: Optional[str] = None,
    ):
        """
        根据最新支撑阻力，选择“下一层”挂单价
        规则：
        - 做多：优先找低于当前价、低于均价的支撑位
        - 做空：优先找高于当前价、高于均价的阻力位
        - 若已有实际成交价，仅检查候选结构位与 last_fill_price 的最小间距
        """
        last_sr = None
        last_fill_price = (
            self._safe_float(self.state.last_fill_price, 0.0)
            if self._has_verified_last_fill_price()
            else 0.0
        )
        pending_anchor_price = self._safe_float(pending_entry_price, 0.0)
        base_min_gap = max(self._safe_float(self._phase_config(phase).get('layer_min_gap_pct', 0.0), 0.0), 0.0)
        is_phase2 = str(phase or '').upper() == 'PHASE2'
        base_depth_layer = (
            max(int(getattr(self, 'phase_switch_layer', 4) or 4), 2)
            if is_phase2
            else 2
        )
        depth_scale = 0.25 if int(layer_num or 1) >= 2 else 0.0
        scale = 1.0 + max(int(layer_num or 1) - base_depth_layer, 0) * depth_scale
        if is_phase2:
            max_phase2_scale = self._safe_float(
                getattr(self, 'phase2_spacing_depth_scale_cap', 1.25), 1.25
            )
            if max_phase2_scale >= 1.0:
                scale = min(scale, max_phase2_scale)
        min_gap_ratio = base_min_gap * scale
        if last_fill_price > 0 and avg_price > 0:
            min_gap_ratio = self._clamp_spacing_ratio_to_hard_stop(
                min_gap_ratio,
                side,
                last_fill_price,
                avg_price,
            )
        max_gap_base = max(
            self._safe_float(getattr(self, 'structure_max_layer_gap_pct', 0.032), 0.032),
            min_gap_ratio * 1.35,
        )
        max_gap_ratio = max_gap_base * (1.0 + max(int(layer_num or 1) - 4, 0) * 0.25)
        far_fallback_candidate = None
        max_loss_cfg = self._safe_float(getattr(self, 'max_loss_pct', 0.0), 0.0)
        lev_cfg = max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0)
        stop_move_cap = (max_loss_cfg / lev_cfg) * 0.85 if (max_loss_cfg > 0 and avg_price > 0) else 0.0

        def _within_hard_stop(candidate_price: float) -> bool:
            if stop_move_cap <= 0:
                return True
            if side == 'short':
                return candidate_price < avg_price * (1.0 + stop_move_cap)
            return candidate_price > avg_price * (1.0 - stop_move_cap)

        for timeframe in self._structure_timeframes_for_layer(layer_num):
            sr = self.find_support_resistance(timeframe=timeframe)
            if not sr:
                continue
            last_sr = sr

            if side == 'long':
                candidates = sorted(
                    [s for s in sr['support'] if s < current_price and s < avg_price],
                    reverse=True,
                )
                if not candidates:
                    continue

                max_entry_price = min(current_price, avg_price) * (1 - self.level_offset_pct)
                valid_prices: List[float] = []
                in_band_prices: List[float] = []
                for candidate in candidates:
                    preferred_price = min(candidate * (1 + self.level_offset_pct), max_entry_price)
                    if not _within_hard_stop(preferred_price):
                        continue
                    if last_fill_price > 0 and min_gap_ratio > 0:
                        gap_ratio = (last_fill_price - preferred_price) / last_fill_price
                        if gap_ratio < min_gap_ratio:
                            continue
                        if gap_ratio <= max_gap_ratio:
                            in_band_prices.append(preferred_price)
                    else:
                        in_band_prices.append(preferred_price)
                    valid_prices.append(preferred_price)
                if in_band_prices:
                    sticky_price = self._select_sticky_structure_price(
                        in_band_prices,
                        pending_entry_price=pending_anchor_price,
                    )
                    if sticky_price is not None:
                        return sticky_price, sr
                    return in_band_prices[0], sr
                if valid_prices and far_fallback_candidate is None:
                    far_fallback_candidate = (valid_prices[0], sr)
                continue

            candidates = sorted(
                [r for r in sr['resistance'] if r > current_price and r > avg_price]
            )
            if not candidates:
                continue

            min_entry_price = max(current_price, avg_price) * (1 + self.level_offset_pct)
            valid_prices = []
            in_band_prices = []
            for candidate in candidates:
                preferred_price = max(candidate * (1 - self.level_offset_pct), min_entry_price)
                if not _within_hard_stop(preferred_price):
                    continue
                if last_fill_price > 0 and min_gap_ratio > 0:
                    gap_ratio = (preferred_price - last_fill_price) / last_fill_price
                    if gap_ratio < min_gap_ratio:
                        continue
                    if gap_ratio <= max_gap_ratio:
                        in_band_prices.append(preferred_price)
                else:
                    in_band_prices.append(preferred_price)
                valid_prices.append(preferred_price)
            if in_band_prices:
                sticky_price = self._select_sticky_structure_price(
                    in_band_prices,
                    pending_entry_price=pending_anchor_price,
                )
                if sticky_price is not None:
                    return sticky_price, sr
                return in_band_prices[0], sr
            if valid_prices and far_fallback_candidate is None:
                far_fallback_candidate = (valid_prices[0], sr)

        if far_fallback_candidate is not None:
            fb_price, fb_sr = far_fallback_candidate
            fb_gap = (
                abs(fb_price - last_fill_price) / last_fill_price
                if last_fill_price > 0
                else 0.0
            )
            # 计算硬止损价格边界：补仓单绝不能挂在硬止损价之外（否则还没成交就被硬止损砍仓）
            max_loss = self._safe_float(getattr(self, 'max_loss_pct', 0.0), 0.0)
            lev = max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0)
            beyond_hard_stop = False
            if max_loss > 0 and avg_price > 0:
                stop_move_ratio = (max_loss / lev) * 0.85
                if side == 'short' and fb_price >= avg_price * (1.0 + stop_move_ratio):
                    beyond_hard_stop = True
                elif side == 'long' and fb_price <= avg_price * (1.0 - stop_move_ratio):
                    beyond_hard_stop = True
            # 若远端结构位超出硬止损边界，放弃远端结构位并回退到 ATR 合理间距补仓，避免挂单永远无法成交就被硬止损砍仓
            if not beyond_hard_stop:
                return fb_price, fb_sr
        return None, last_sr

    def _select_atr_entry_price(self, side: str, layer_num: int, current_price: float, avg_price: float):
        """
        当没有合适结构位时，用 ATR 作为第二优先级
        """
        df = self.fetch_ohlcv_df(limit=80)
        if df is None:
            return None

        df = self.add_indicators(df)
        row = df.iloc[-1]
        atr = self._safe_float(row['atr'], current_price * 0.02)

        # 层数越深，距离越远
        # 第2层: 1.0 ATR
        # 第3层: 1.5 ATR
        # 第4层: 2.0 ATR
        # 第5层: 2.5 ATR
        atr_mult = 1.0 + max(layer_num - 2, 0) * 0.5
        distance = atr * atr_mult

        if side == 'long':
            price = min(avg_price, current_price) - distance
        else:
            price = max(avg_price, current_price) + distance

        return price

    def _select_fallback_entry_price(self, side: str, layer_num: int, current_price: float, avg_price: float):
        """
        最后兜底：固定百分比偏移
        """
        offset_pct = self.add_layer_base_offset_pct * layer_num
        if side == 'long':
            return avg_price * (1 - offset_pct)
        else:
            return avg_price * (1 + offset_pct)

    # =========================================================
    # 止盈 / 止损
    # =========================================================
    def calculate_dynamic_tp(self) -> Tuple[float, float]:
        context = self._build_risk_context()
        if context is None:
            return self._fallback_trailing_values_for_layer(self.state.layer)
        print(
            f"📊 动态移动止盈: 第{context['layer']}层 ADX={context['adx']:.1f} "
            f"波动率={context['volatility_pct']*100:.2f}% "
            f"| 激活阈值={context['activate_pct']*100:.2f}% 回撤比例={context['trail_ratio']*100:.0f}%"
        )
        return context['activate_pct'], context['trail_ratio']

    def _start_ws_risk_monitor(self):
        ws = getattr(self.exchange, 'ws', None)
        if not self.ws_risk_monitor_enabled or ws is None or not getattr(ws, 'enabled', False):
            return
        if self._risk_thread and self._risk_thread.is_alive():
            return
        self._risk_stop_event.clear()
        self._risk_thread = threading.Thread(
            target=self._ws_risk_loop,
            name="martin-ws-risk",
            daemon=True,
        )
        self._risk_thread.start()
        print(f"⚡ WS 实时风控已启动: {self.ws_risk_check_interval:.2f}s")

    def _stop_ws_risk_monitor(self):
        self._risk_stop_event.set()
        if self._risk_thread and self._risk_thread.is_alive():
            self._risk_thread.join(timeout=3)
        self._risk_thread = None

    def _ws_risk_loop(self):
        while not self._risk_stop_event.is_set():
            try:
                self._ws_risk_step()
            except Exception as e:
                print(f"⚠️ WS 实时风控错误: {e}")
            self._risk_stop_event.wait(self.ws_risk_check_interval)

    def _ws_risk_step(self):
        sampled = time.monotonic()
        if self._exit_in_progress.is_set():
            return
        if self.state.bot_state != "IN_STRATEGY" or not self.state.position_side:
            return

        live_price = self._live_price_from_ws(None, allow_rest=False)
        position = self._realtime_position_snapshot()
        if position is self._POSITION_API_ERROR:
            return
        if not position:
            if live_price <= 0:
                return
            position = self._synthetic_runtime_position(live_price)
            if not position:
                return

        if live_price <= 0:
            live_price = self._live_price_from_ws(position, allow_rest=False)
        current_profit_pct = self._position_profit_pct(position, live_price if live_price > 0 else None)
        if not math.isfinite(current_profit_pct):
            print("⚠️ WS收益率无效，跳过本次判断，不修改止盈状态")
            return
        self._update_best_profit(
            current_profit_pct,
            source="WS",
            log_step_pct=self.ws_risk_log_step_pct,
        )
        self._write_live_snapshot(force=False, include_market=False)

        if current_profit_pct < -self.max_loss_pct:
            print(
                f"🔴 WS止损触发: 亏损 {current_profit_pct*100:.2f}% "
                f"< -{self.max_loss_pct*100:.2f}%"
            )
            self._execute_exit_pipeline("WS 止损触发，执行总平仓", position)
            return

        context = self._refresh_realtime_risk_context(position)
        fallback_activate_pct, fallback_trail_ratio = self._fallback_trailing_values_for_layer(self.state.layer)
        activate_pct = context['activate_pct'] if context else fallback_activate_pct
        trail_ratio = context['trail_ratio'] if context else fallback_trail_ratio
        best_profit_pct = self._advance_trailing_peak(
            current_profit_pct, activate_pct, source="WS"
        )
        if best_profit_pct is None:
            self._maybe_arm_pre_tp_breakeven(position, current_profit_pct, source="WS")
            if self._check_layer1_stale_escape(position, current_profit_pct, context):
                self._execute_exit_pipeline("WS 首仓超时保本撤退，执行总平仓", position)
            return

        # activated 是当前持仓周期内的粘性状态。即使后续指标上下文缺失、
        # 配置阈值变化或利润回落，也必须继续执行回撤保护。
        trail_ratio = self._resolve_active_trail_ratio(context, trail_ratio)
        atr_dd = self._trend_layer1_atr_drawdown_pct(context, live_price)
        server_trail_ratio = self._server_protective_trail_ratio(context, trail_ratio)
        server_atr_dd = self._trend_layer1_atr_drawdown_pct(context, live_price, ignore_wall=True)
        self._arm_protective_stop(
            position,
            current_profit_pct=current_profit_pct,
            best_profit_pct=best_profit_pct,
            trail_ratio=server_trail_ratio,
            reason="WS移动止盈激活",
            **({'atr_buffer_pct': server_atr_dd} if server_atr_dd > 0 else {}),
        )

        current_price = live_price or self._safe_float(
            position.get('markPrice', 0),
            self._safe_float((context or {}).get('current_price', 0), 0.0),
        )
        drawdown = best_profit_pct - current_profit_pct
        max_drawdown = trail_ratio * best_profit_pct
        min_abs_dd = self._safe_float(
            getattr(self, 'trailing_min_abs_drawdown_pct', 0.0), 0.0
        )
        fee_lock_floor = max(
            2.0
            * max(self._safe_float(getattr(self, 'fee_rate', 0.0005), 0.0005), 0.0)
            * max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0)
            + 0.0002,
            0.0032,
        )
        cfg_lock_floor = (
            self._safe_float(getattr(self, 'trailing_profit_lock_floor_pct', 0.0), 0.0)
            if int(getattr(self.state, 'layer', 1) or 1) == 1
            else 0.0
        )
        # 若为贴近支撑/阻力墙提前激活（峰值尚低于常规激活下限），避免硬保底锁把允许回撤掐死到 0.03% 导致秒洗
        min_early_buffer = max(min_abs_dd, 0.0015)
        reg_act_min = self._safe_float(getattr(self, 'trailing_activation_min_pct', 0.0), 0.0)
        if cfg_lock_floor > 0 and reg_act_min > 0 and best_profit_pct < reg_act_min:
            cfg_lock_floor = min(cfg_lock_floor, max(fee_lock_floor, best_profit_pct - min_early_buffer))
        if (
            bool(getattr(self, 'multi_layer_trailing_stop_enabled', False))
            and int(getattr(self.state, 'layer', 1) or 1) >= 2
        ):
            ml_lock = self._safe_float(getattr(self, 'multi_layer_breakeven_lock_pct', 0.0026), 0.0026)
            ml_buf = self._safe_float(getattr(self, 'multi_layer_trailing_min_buffer_pct', 0.0024), 0.0024)
            ml_floor = max(ml_lock, self._round_trip_fee_rate() * max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0) + 0.0002)
            if best_profit_pct > ml_floor:
                max_drawdown = max(max_drawdown, min(ml_buf, best_profit_pct - ml_floor))
                max_drawdown = min(max_drawdown, best_profit_pct - ml_floor)
        else:
            lock_floor = max(fee_lock_floor, cfg_lock_floor)
            if min_abs_dd > 0 and best_profit_pct > lock_floor:
                max_drawdown = max(max_drawdown, min(min_abs_dd, best_profit_pct - lock_floor))
            if cfg_lock_floor > 0 and best_profit_pct > cfg_lock_floor:
                max_drawdown = min(max_drawdown, best_profit_pct - cfg_lock_floor)
        if atr_dd > 0:
            atr_floor = self._trend_layer1_atr_profit_floor()
            if best_profit_pct > atr_floor:
                max_drawdown = max(max_drawdown, min(atr_dd, best_profit_pct - atr_floor))

        if trend_take_profit.should_exit(
            self, position, context, best_profit_pct, current_profit_pct, max_drawdown, sampled
        ):
            print(
                f"🔴 WS回撤保护触发: 回撤 {drawdown*100:.2f}% "
                f">= {max_drawdown*100:.2f}%（当前收益 {current_profit_pct*100:.2f}%）"
            )
            self._execute_exit_pipeline("WS 回撤保护触发，执行总平仓", position)
            return

        if context is None:
            return
        if self.state.bot_state != 'IN_STRATEGY':
            return
        pos_side = str(position.get('side') or self.state.position_side or '').lower()
        if pos_side not in ('long', 'short'):
            return
        if pos_side == 'short':
            should_close = current_price > context['trail_price']
        else:
            should_close = current_price < context['trail_price']

        if should_close:
            print(f"🎯 WS ATR止盈触发: {context['trail_desc']}, 当前价={current_price:.2f}")
            self._execute_exit_pipeline("WS ATR止盈触发，执行总平仓", position)

    def check_trailing_tp(self, position):
        sampled = time.monotonic()
        self._poll_exit_reason = None
        try:
            contracts = self._safe_float(position.get('contracts', 0))
            if contracts <= 0:
                return False

            current_price = self._live_price_from_ws(position, allow_rest=False)
            if current_price <= 0:
                current_price = self._safe_float(position.get('markPrice', 0))

            current_profit_pct = self._position_profit_pct(position, current_price if current_price > 0 else None)
            if not math.isfinite(current_profit_pct):
                print("⚠️ 收益率无效，跳过本次判断，不修改止盈状态")
                return False

            # 硬止损
            if current_profit_pct < -self.max_loss_pct:
                print(
                    f"🔴 止损触发: 亏损 {current_profit_pct*100:.2f}% "
                    f"< -{self.max_loss_pct*100:.2f}%"
                )
                self._poll_exit_reason = "轮询硬止损"
                return True

            # 更新最高浮盈
            self._update_best_profit(current_profit_pct, source="轮询")

            context = self._refresh_realtime_risk_context(position, force=True)
            fallback_activate_pct, fallback_trail_ratio = self._fallback_trailing_values_for_layer(self.state.layer)
            activate_pct = context['activate_pct'] if context else fallback_activate_pct
            trail_ratio = context['trail_ratio'] if context else fallback_trail_ratio
            if self.state.activated:
                trail_ratio = self._resolve_active_trail_ratio(context, trail_ratio)
            context_text = (
                f"ADX={context['adx']:.1f} 波动率={context['volatility_pct']*100:.2f}%"
                if context
                else "K线指标暂不可用"
            )
            print(
                f"📊 移动止盈: 第{max(self.state.layer, 1)}层 {context_text} "
                f"| 激活阈值={activate_pct*100:.2f}% 允许回撤={trail_ratio*100:.0f}%"
            )

            # 插针预挂：未激活时维持交易所侧止盈条件单，激活后交给移动止盈+保护单
            if self.state.activated:
                self._clear_wick_prearm(remote=True, quiet=True)
            else:
                self._ensure_wick_prearm(position, activate_pct)

            best_profit_pct = self._advance_trailing_peak(
                current_profit_pct, activate_pct, source="轮询"
            )
            if best_profit_pct is None:
                self._maybe_arm_pre_tp_breakeven(position, current_profit_pct, source="轮询")
                if self._check_layer1_stale_escape(position, current_profit_pct, context):
                    self._poll_exit_reason = "轮询首仓超时退出"
                    return True
                print(
                    f"⏳ 等待激活: 当前收益 {current_profit_pct*100:.2f}% "
                    f"/ 阈值 {activate_pct*100:.2f}% "
                    f"（历史峰值 {self.state.best_profit_pct*100:.2f}% 仅供展示）"
                )
                return False
            trail_ratio = self._resolve_active_trail_ratio(context, trail_ratio)
            atr_dd = self._trend_layer1_atr_drawdown_pct(context, current_price)
            server_trail_ratio = self._server_protective_trail_ratio(context, trail_ratio)
            server_atr_dd = self._trend_layer1_atr_drawdown_pct(context, current_price, ignore_wall=True)

            self._clear_wick_prearm(remote=True, quiet=True)
            self._arm_protective_stop(
                position,
                current_profit_pct=current_profit_pct,
                best_profit_pct=best_profit_pct,
                trail_ratio=server_trail_ratio,
                reason="轮询移动止盈激活",
                **({'atr_buffer_pct': server_atr_dd} if server_atr_dd > 0 else {}),
            )

            # 回撤保护
            if best_profit_pct > 0:
                drawdown = best_profit_pct - current_profit_pct
                max_drawdown = trail_ratio * best_profit_pct
                min_abs_dd = self._safe_float(
                    getattr(self, 'trailing_min_abs_drawdown_pct', 0.0), 0.0
                )
                fee_lock_floor = max(
                    2.0
                    * max(self._safe_float(getattr(self, 'fee_rate', 0.0005), 0.0005), 0.0)
                    * max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0)
                    + 0.0002,
                    0.0032,
                )
                cfg_lock_floor = (
                    self._safe_float(getattr(self, 'trailing_profit_lock_floor_pct', 0.0), 0.0)
                    if int(getattr(self.state, 'layer', 1) or 1) == 1
                    else 0.0
                )
                min_early_buffer = max(min_abs_dd, 0.0015)
                reg_act_min = self._safe_float(getattr(self, 'trailing_activation_min_pct', 0.0), 0.0)
                if cfg_lock_floor > 0 and reg_act_min > 0 and best_profit_pct < reg_act_min:
                    cfg_lock_floor = min(cfg_lock_floor, max(fee_lock_floor, best_profit_pct - min_early_buffer))
                if (
                    bool(getattr(self, 'multi_layer_trailing_stop_enabled', False))
                    and int(getattr(self.state, 'layer', 1) or 1) >= 2
                ):
                    ml_lock = self._safe_float(getattr(self, 'multi_layer_breakeven_lock_pct', 0.0026), 0.0026)
                    ml_buf = self._safe_float(getattr(self, 'multi_layer_trailing_min_buffer_pct', 0.0024), 0.0024)
                    ml_floor = max(ml_lock, self._round_trip_fee_rate() * max(self._safe_float(getattr(self, 'leverage', 1.0), 1.0), 1.0) + 0.0002)
                    if best_profit_pct > ml_floor:
                        max_drawdown = max(max_drawdown, min(ml_buf, best_profit_pct - ml_floor))
                        max_drawdown = min(max_drawdown, best_profit_pct - ml_floor)
                else:
                    lock_floor = max(fee_lock_floor, cfg_lock_floor)
                    if min_abs_dd > 0 and best_profit_pct > lock_floor:
                        max_drawdown = max(max_drawdown, min(min_abs_dd, best_profit_pct - lock_floor))
                    if cfg_lock_floor > 0 and best_profit_pct > cfg_lock_floor:
                        max_drawdown = min(max_drawdown, best_profit_pct - cfg_lock_floor)
                if atr_dd > 0:
                    atr_floor = self._trend_layer1_atr_profit_floor()
                    if best_profit_pct > atr_floor:
                        max_drawdown = max(max_drawdown, min(atr_dd, best_profit_pct - atr_floor))
                if trend_take_profit.should_exit(
                    self, position, context, best_profit_pct, current_profit_pct, max_drawdown, sampled
                ):
                    print(
                        f"🔴 回撤保护触发: 回撤 {drawdown*100:.2f}% "
                        f">= {max_drawdown*100:.2f}%（当前收益 {current_profit_pct*100:.2f}%）"
                    )
                    self._poll_exit_reason = "轮询回撤保护"
                    return True

            if context is None:
                return False

            should_close = (
                current_price > context['trail_price']
                if self.state.position_side == 'short'
                else current_price < context['trail_price']
            )
            print(f"📊 {context['trail_desc']}, 当前价={current_price:.2f}")
            if should_close:
                print(f"🎯 ATR止盈触发: {context['trail_desc']}")
                self._poll_exit_reason = "轮询 ATR 止盈"
                return True

            return False

        except Exception as e:
            print(f"❌ 检查止盈止损失败: {e}")
            return False

    # =========================================================
    # 下单
    # =========================================================
    def place_first_order(self, trade_side, current_price, trend_context: Optional[Dict[str, Any]] = None):
        """
        首仓：
        long -> 最近支撑位
        short -> 最近阻力位
        """
        print(f"\n--- 部署 [{trade_side}] 首仓 ---")

        if pending_maker.reentry_blocked(self, trade_side):
            return False
        if self._exit_in_progress.is_set():
            print("⚠️ 当前正在执行平仓流程，跳过首仓挂单")
            return False

        balance_snapshot = self.get_balance_snapshot()
        if balance_snapshot is None:
            print("❌ 余额不足")
            return False
        equity = self._safe_float(balance_snapshot.get('equity', 0))
        if equity < self.min_balance:
            print("❌ 余额不足")
            return False

        order_side = 'sell' if trade_side.lower() == 'short' else 'buy'

        open_orders = self.fetch_open_orders()
        if open_orders is None:
            print("⚠️ 当前无法确认挂单状态，跳过首仓，避免重复下单")
            return False
        if open_orders:
            print(f"⚠️ 已有 {len(open_orders)} 个挂单，不重复挂首仓")
            return False

        try:
            has_pending = self._has_pending_entry_order(order_side, open_orders=open_orders)
        except TypeError:
            has_pending = self._has_pending_entry_order(order_side)
        if has_pending:
            print(f"⚠️ 已存在同方向未成交挂单 [{order_side.upper()}]，跳过重复首仓")
            return False

        desired_margin = equity * self.first_order_ratio
        base_margin = self._calculate_order_margin(desired_margin, balance_snapshot, "首仓")
        if base_margin < self.min_balance:
            print("❌ 当前可新增保证金不足，跳过首仓")
            return False

        trend_context = trend_context if trend_context is not None else self.get_trend_context()
        sr = self.find_support_resistance()
        cooldown_result = self._reentry_cooldown_check(trade_side)
        if cooldown_result.get('blocked'):
            print(f"⏸ 冷却期拦截首仓: {cooldown_result.get('reason')}")
            return False
        wave_reset_result = self._wave_reset_gate_check(trade_side, trend_context)
        if wave_reset_result.get('blocked'):
            print(f"⏸ 波段重置拦截首仓: {wave_reset_result.get('reason')}")
            return False
        htf_result = self._htf_trend_gate_check(trade_side, trend_context)
        if htf_result.get('blocked'):
            print(f"⏸ 大周期趋势拦截首仓: {htf_result.get('reason')}")
            return False
        vol_result = self._volume_flow_gate_check(trade_side, trend_context)
        if vol_result.get('blocked'):
            print(f"⏸ 量能确认拦截首仓: {vol_result.get('reason')}")
            return False
        deriv_result = self._derivatives_flow_gate_check(trade_side, trend_context)
        if deriv_result.get('blocked'):
            print(f"⏸ 衍生品流向拦截首仓: {deriv_result.get('reason')}")
            return False
        rsi_result = self._rsi_extreme_gate_check(trade_side, trend_context)
        if rsi_result.get('blocked'):
            print(f"⏸ RSI极端拦截首仓: {rsi_result.get('reason')}")
            return False
        v_reversal_result = self._v_reversal_gate_check(trade_side, trend_context)
        if v_reversal_result.get('blocked'):
            print(f"⏸ V反转拦截首仓: {v_reversal_result.get('reason')}")
            return False
        stretch_result = self._ema_stretch_gate_check(trade_side, trend_context)
        if stretch_result.get('blocked'):
            print(f"⏸ EMA拉伸闸拦截首仓: {stretch_result.get('reason')}")
            return False
        gate_result = self._sr_entry_gate_check(trade_side, trend_context, sr)
        if gate_result.get('blocked'):
            print(f"⏸ SR闸门拦截首仓: {gate_result.get('reason')}")
            return False
        break_memory_result = self._break_memory_gate_check(trade_side, trend_context, sr)
        if break_memory_result.get('blocked'):
            print(f"⏸ 破位记忆拦截首仓: {break_memory_result.get('reason')}")
            return False
        mr_gate_result = self._mr_breakout_gate_check(trade_side, trend_context, sr)
        if mr_gate_result.get('blocked'):
            print(f"⏸ 均值回归突破闸拦截首仓: {mr_gate_result.get('reason')}")
            return False
        adx_shift_result = self._adx_regime_shift_check(trade_side, trend_context)
        if adx_shift_result.get('blocked'):
            print(f"⏸ 变盘熔断拦截首仓: {adx_shift_result.get('reason')}")
            return False
        entry_plan = self._build_first_entry_plan(
            trade_side,
            current_price,
            sr,
            trend_context=trend_context,
        )
        if entry_plan.get('blocked'):
            print(f"⏸ 首仓等待结构回踩: {entry_plan['reason']}")
            return False
        entry_type = str(entry_plan.get('entry_type', 'limit')).lower()
        entry_price = self._safe_float(entry_plan.get('entry_price', current_price), current_price)
        if entry_type == 'limit':
            entry_price = self._price_to_precision(entry_price)
        else:
            entry_price = current_price
        amount = (base_margin * self.leverage) / entry_price
        amount = self._normalize_amount(amount)

        if amount <= 0:
            print("❌ 首仓数量低于交易所最小下单量")
            return False

        if entry_type == 'market':
            print(
                f"📋 首仓: {order_side.upper()} {amount} @ 市价参考 {entry_price:.2f} "
                f"(保证金 {base_margin:.2f} USDT, 来源 {entry_plan['source']})"
            )
        else:
            print(
                f"📋 首仓: {order_side.upper()} {amount} @ {entry_price} "
                f"(保证金 {base_margin:.2f} USDT, 来源 {entry_plan['source']})"
            )

        try:
            with self.action_lock:
                if self._exit_in_progress.is_set():
                    print("⚠️ 首仓最终提交前检测到平仓流程，跳过下单")
                    return False
                active_position = self.get_active_position()
                if active_position is self._POSITION_API_ERROR:
                    print("⚠️ 首仓最终提交前无法确认仓位，跳过下单")
                    return False
                if active_position:
                    print("⚠️ 首仓最终提交前已检测到持仓，拒绝重复开仓")
                    return False
                latest_open_orders = self.fetch_open_orders()
                if latest_open_orders is None or latest_open_orders:
                    print("⚠️ 首仓最终提交前无法确认空挂单状态，拒绝重复开仓")
                    return False

                if getattr(self.state, 'server_stop_intents', None):
                    self._finalize_full_exit(reason="首仓前核对上轮止损委托")
                    return False

                if pending_maker.reentry_blocked(self, trade_side):
                    return False
                maker_guard = None
                if entry_type == 'limit':
                    signal_tf = getattr(self, 'timeframe', '5m')
                    strong_entry = entry_plan.get('source') in {
                        'strong_trend_passive_maker', 'strong_trend_structure_pullback',
                    }
                    lifetime = (2 * self._timeframe_seconds(signal_tf) if strong_entry
                                else self._timeframe_seconds(getattr(self, 'sr_timeframe', '1h')))
                    maker_guard = dict(side=trade_side, price=entry_price,
                                       atr=self._safe_float((trend_context or {}).get('atr')),
                                       reference_price=current_price, lifetime_ms=int(1000 * lifetime),
                                       timeframe=signal_tf)
                order_response = self._submit_entry_order(
                    order_side,
                    amount,
                    entry_price,
                    "首仓",
                    order_type=entry_type, intent_layer=1, intent_equity=equity,
                    breakout_anchor=gate_result.get('breakout_anchor') or break_memory_result.get('breakout_anchor'),
                    maker_guard=maker_guard,
                )
                if order_response is None:
                    return False
                print("✅ 首仓挂单已挂出")
                order_id, client_oid = self._entry_order_identity(order_response)
                submitted_amount = self._safe_float(order_response.get('amount'), amount)
                if submitted_amount <= 0:
                    submitted_amount = amount

                with self.state_lock:
                    self.state.bot_state = "IN_STRATEGY"
                    self.state.position_side = trade_side.lower()
                    self.state.layer = 1
                    self.state.pending_layer = 1
                    self.state.initial_balance = equity
                    self.state.drawdown = None
                    self.state.best_profit_pct = 0.0
                    self.state.trailing_peak_profit_pct = None
                    self.state.active_trailing_drawdown_ratio = 0.0
                    self.state.activated = False
                    self.state.entry_price = entry_price
                    self.state.pending_entry_price = 0.0 if entry_type == 'market' else entry_price
                    self.state.pending_entry_amount = submitted_amount
                    self.state.pending_entry_order_id = order_id
                    self.state.pending_entry_client_oid = client_oid
                    self.state.last_fill_price = 0.0
                    self.state.last_fill_time = ""
                    self.state.last_fill_order_id = ""
                    self.state.last_fill_amount = 0.0
                    self.state.last_fill_price_source = ""
                    self.state.unresolved_fill_order_id = ""
                    self.state.unresolved_fill_accounted_amount = 0.0
                    self.state.zero_fill_canceled_entry_order_id = ""
                    self.state.protective_stop_active = False
                    self.state.protective_stop_order_id = ""
                    self.state.protective_stop_client_oid = ""
                    self.state.protective_stop_price = 0.0
                    self.state.last_known_contracts = 0.0
                self._save_runtime_state()
            self._write_live_snapshot(force=True, include_market=True)
            return True
        except Exception as e:
            print(f"❌ 首仓下单失败: {e}")
            return False

    def place_add_order(self, layer_num, current_price):
        """
        每次补下一层时：
        1. 重新计算最新支撑/阻力
        2. 优先用结构位
        3. 没有合适结构位 -> ATR 距离
        4. 再不行 -> 固定偏移兜底
        """
        if layer_num > self.max_layers:
            print(f"已达最大层数 {self.max_layers}")
            return False
        if self.state.bot_state != "IN_STRATEGY" or self.state.layer <= 0:
            print(
                f"⚠️ 当前运行态不允许补挂第{layer_num}层: "
                f"bot_state={self.state.bot_state}, layer={self.state.layer}"
            )
            return False

        print(f"\n--- 第 {layer_num} 层加仓 ---")

        open_orders = self.fetch_open_orders()
        if open_orders is None:
            print("⚠️ 当前无法确认挂单状态，跳过本层加仓，避免重复挂单")
            return False
        non_reduce_orders = [o for o in open_orders if not o.get('reduceOnly', False)]
        if non_reduce_orders:
            print(f"⚠️ 已存在 {len(non_reduce_orders)} 个非减仓挂单，跳过补挂")
            return False

        position = self.get_active_position()
        if position is self._POSITION_API_ERROR:
            print(f"⚠️ 获取持仓API失败，无法补挂第{layer_num}层，下一轮再试")
            return False
        if not position:
            print(f"⚠️ 当前无持仓，跳过补挂第{layer_num}层")
            return False
        if self._breakout_add_blocked(position):
            return False
        plan = self._build_add_order_plan(layer_num, current_price, position=position)
        if plan is None:
            return False
        self._log_add_order_plan(plan)
        return self._submit_add_order_plan(plan)

    # =========================================================
    # 状态同步
    # =========================================================
    def estimate_current_layer(self, contracts: float, price: float, balance: float) -> int:
        if balance <= 0 or price <= 0 or contracts <= 0:
            return 1

        base_margin = balance * self.first_order_ratio
        total_contracts = 0.0

        for layer in range(1, self.max_layers + 1):
            layer_margin = base_margin * self.layer_multipliers[layer - 1]
            layer_contracts = (layer_margin * self.leverage) / price
            total_contracts += layer_contracts
            if contracts <= total_contracts * 1.15:
                return layer

        return self.max_layers

    def _max_expected_contracts_for_layer(
        self,
        layer_count: int,
        price: float,
        balance: float,
    ) -> float:
        first_order_ratio = self._safe_float(getattr(self, 'first_order_ratio', 0.0), 0.0)
        leverage = self._safe_float(getattr(self, 'leverage', 0.0), 0.0)
        layer_multipliers = getattr(self, 'layer_multipliers', None) or []
        if (
            balance <= 0
            or price <= 0
            or layer_count <= 0
            or first_order_ratio <= 0
            or leverage <= 0
            or not layer_multipliers
        ):
            return 0.0
        base_margin = balance * first_order_ratio
        dyn_scale = (
            max(self._safe_float(getattr(self, 'dynamic_sizing_max_scale', 1.50), 1.50), 1.0)
            if bool(getattr(self, 'dynamic_target_avg_sizing_enabled', False))
            else 1.0
        )
        total_contracts = 0.0
        capped_layers = min(int(layer_count), len(layer_multipliers))
        for idx in range(capped_layers):
            scale = dyn_scale if idx >= 1 else 1.0
            layer_margin = base_margin * self._safe_float(layer_multipliers[idx], 0.0) * scale
            total_contracts += (layer_margin * leverage) / price
        return total_contracts * 1.15

    def _clear_pending_entry_tracking(
        self,
        reset_pending_layer: bool = True,
        clear_unresolved_order_id: Optional[str] = None,
    ) -> None:
        changed = False
        resolved_order_id = str(clear_unresolved_order_id or '').strip()
        with self.state_lock:
            if reset_pending_layer and self.state.pending_layer != self.state.layer:
                self.state.pending_layer = self.state.layer
                changed = True
            for field_name, empty_value in (
                ('pending_entry_price', 0.0),
                ('pending_entry_amount', 0.0),
                ('pending_entry_order_id', ''),
                ('pending_entry_client_oid', ''),
            ):
                if getattr(self.state, field_name) != empty_value:
                    setattr(self.state, field_name, empty_value)
                    changed = True
            if (
                resolved_order_id
                and str(self.state.unresolved_fill_order_id or '').strip() == resolved_order_id
            ):
                self.state.unresolved_fill_order_id = ''
                self.state.unresolved_fill_accounted_amount = 0.0
                changed = True
            if (
                resolved_order_id
                and str(self.state.zero_fill_canceled_entry_order_id or '').strip()
                == resolved_order_id
            ):
                self.state.zero_fill_canceled_entry_order_id = ''
                changed = True
        if changed:
            self._save_runtime_state()

    def _record_unresolved_entry_fill(
        self,
        order_id: str,
        recovered: Optional[Dict[str, Any]] = None,
    ) -> None:
        resolved_order_id = str(
            (recovered or {}).get('order_id') or order_id or ''
        ).strip()
        with self.state_lock:
            if (
                resolved_order_id
                and str(self.state.unresolved_fill_order_id or '').strip()
                == resolved_order_id
            ):
                accounted_amount = self._safe_float(
                    self.state.unresolved_fill_accounted_amount,
                    0.0,
                )
            elif (
                str(self.state.last_fill_order_id or '').strip() == resolved_order_id
                and str(self.state.last_fill_price_source or '').strip().lower()
                == 'trade_history'
            ):
                accounted_amount = self._safe_float(
                    self.state.last_fill_amount,
                    0.0,
                )
            else:
                accounted_amount = 0.0
            if recovered is not None:
                self.state.last_fill_price = self._safe_float(recovered.get('price'), 0.0)
                self.state.last_fill_time = (
                    self._format_timestamp_ms(recovered.get('timestamp_ms')) or self._now_str()
                )
                self.state.last_fill_order_id = resolved_order_id
                self.state.last_fill_amount = self._safe_float(recovered.get('amount'), 0.0)
                self.state.last_fill_price_source = 'trade_history'
            else:
                self.state.last_fill_price = 0.0
                self.state.last_fill_time = ''
                self.state.last_fill_order_id = ''
                self.state.last_fill_amount = 0.0
                self.state.last_fill_price_source = ''
            if resolved_order_id and not self.state.pending_entry_order_id:
                self.state.pending_entry_order_id = resolved_order_id
            self.state.unresolved_fill_order_id = resolved_order_id
            self.state.unresolved_fill_accounted_amount = max(accounted_amount, 0.0)
            if self.state.zero_fill_canceled_entry_order_id == resolved_order_id:
                self.state.zero_fill_canceled_entry_order_id = ''
        self._save_runtime_state()

    def _resolve_missing_pending_entry_order(
        self,
        position: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Classify a pending entry that vanished from the open-order view.

        Only a terminal cancellation plus an authoritative zero-fill query may release
        the identity for replacement. Every uncertain or newly filled state is sticky.
        """
        pending_order_id = str(self.state.pending_entry_order_id or '').strip()
        unresolved_order_id = str(self.state.unresolved_fill_order_id or '').strip()
        # pending 是“下一层订单”，unresolved 是“可能已成交但尚未完成同步的订单”。
        # 正常情况下二者相同；损坏 runtime 可能只剩 unresolved，因此也必须能
        # 对它完成零成交终态核对，避免永久阻断。
        order_id = pending_order_id or unresolved_order_id
        pending_client_oid = str(self.state.pending_entry_client_oid or '').strip()
        client_oid = (
            pending_client_oid
            if pending_order_id or not unresolved_order_id
            else ''
        )
        if not order_id and not client_oid:
            return 'none'
        if not order_id and client_oid:
            try:
                resolved_order_id = self._resolve_order_id_from_client_oid(client_oid)
            except Exception as exc:
                print(f"⚠️ 无法用 clientOid 反查待成交订单 ID: {exc}")
                resolved_order_id = None
            if resolved_order_id:
                order_id = resolved_order_id
                pending_order_id = resolved_order_id
                with self.state_lock:
                    self.state.pending_entry_order_id = resolved_order_id
                self._save_runtime_state()

        position_info = (position or {}).get('info') or {}
        side = str(
            (position or {}).get('side')
            or position_info.get('holdSide')
            or self.state.position_side
            or ''
        ).lower()
        query_complete = False
        recovered: Optional[Dict[str, Any]] = None
        if side in {'long', 'short'}:
            query_complete, recovered = self._query_latest_entry_fill(
                {'side': side},
                preferred_order_id=order_id or None,
                preferred_client_oid=client_oid if not order_id else None,
            )
        if not order_id and recovered is not None:
            order_id = str(recovered.get('order_id') or '').strip()

        if not order_id:
            print("⚠️ 待成交订单只有 clientOid，无法证明其已零成交取消，保留身份等待同步")
            return 'unknown'

        previous_verified_amount = (
            self._safe_float(self.state.last_fill_amount, 0.0)
            if str(self.state.last_fill_order_id or '') == order_id
            else 0.0
        )
        previous_accounted_amount = (
            self._safe_float(self.state.unresolved_fill_accounted_amount, 0.0)
            if str(self.state.unresolved_fill_order_id or '') == order_id
            else 0.0
        )
        previous_known_amount = max(
            previous_verified_amount,
            previous_accounted_amount,
            0.0,
        )
        recovered_amount = self._safe_float((recovered or {}).get('amount'), 0.0)
        amount_tolerance = max(abs(previous_known_amount) * 1e-8, 1e-12)
        pending_layer_unconfirmed = bool(
            pending_order_id
            and order_id == pending_order_id
            and self.state.pending_layer > self.state.layer
        )
        has_new_trade_fill = bool(
            recovered is not None
            and recovered_amount > previous_known_amount + amount_tolerance
        )
        if has_new_trade_fill:
            self._record_unresolved_entry_fill(order_id, recovered)
            return 'filled_wait_position'

        if not callable(
            getattr(self.exchange, 'fetch_order_authoritative', None)
            or getattr(self.exchange, 'fetch_order', None)
        ):
            print("⚠️ 交易所不支持按订单查询终态，保留待成交订单身份等待同步")
            return 'unknown'
        try:
            order = self._fetch_authoritative_order(order_id)
        except Exception as exc:
            if (
                query_complete
                and recovered is None
                and str(self.state.zero_fill_canceled_entry_order_id or '').strip()
                == order_id
            ):
                return 'canceled_zero_fill'
            print(f"⚠️ 无法确认待成交订单 {order_id} 的终态: {exc}")
            return 'unknown'

        if str(order.get('type') or '').strip().lower() == 'trigger':
            execution_order_id = self._entry_execution_order_id(order)
            if not execution_order_id:
                info = order.get('info') or {}
                raw_outcome = str(
                    info.get('finish_as')
                    or info.get('reason')
                    or info.get('status')
                    or ''
                ).strip().lower()
                status = str(order.get('status') or '').strip().lower()
                if status in {'open', 'new', 'live', 'partially_filled'}:
                    return 'open'
                canceled_outcomes = {
                    'canceled', 'cancelled', 'expired', 'failed', 'rejected'
                }
                if (
                    query_complete
                    and recovered is None
                    and raw_outcome in canceled_outcomes
                ):
                    return 'canceled_zero_fill'
                print(
                    f"⚠️ Gate 条件单 {order_id} 已结束但缺少触发子订单 ID，"
                    "无法判定为成交或零成交取消"
                )
                return 'unknown'

            parent_order_id = order_id
            self._promote_trigger_execution_order_id(
                parent_order_id,
                execution_order_id,
            )
            order_id = execution_order_id
            if pending_order_id == parent_order_id:
                pending_order_id = execution_order_id
            if side in {'long', 'short'}:
                query_complete, recovered = self._query_latest_entry_fill(
                    {'side': side},
                    preferred_order_id=execution_order_id,
                )
            previous_verified_amount = (
                self._safe_float(self.state.last_fill_amount, 0.0)
                if str(self.state.last_fill_order_id or '') == order_id
                else 0.0
            )
            previous_accounted_amount = (
                self._safe_float(
                    self.state.unresolved_fill_accounted_amount,
                    0.0,
                )
                if str(self.state.unresolved_fill_order_id or '') == order_id
                else 0.0
            )
            previous_known_amount = max(
                previous_verified_amount,
                previous_accounted_amount,
                0.0,
            )
            recovered_amount = self._safe_float(
                (recovered or {}).get('amount'),
                0.0,
            )
            amount_tolerance = max(
                abs(previous_known_amount) * 1e-8,
                1e-12,
            )
            pending_layer_unconfirmed = bool(
                pending_order_id
                and order_id == pending_order_id
                and self.state.pending_layer > self.state.layer
            )
            if (
                recovered is not None
                and recovered_amount > previous_known_amount + amount_tolerance
            ):
                self._record_unresolved_entry_fill(order_id, recovered)
                return 'filled_wait_position'
            try:
                order = self._fetch_authoritative_order(execution_order_id)
            except Exception as exc:
                print(
                    f"⚠️ Gate 条件单 {parent_order_id} 已生成子订单 "
                    f"{execution_order_id}，但无法确认子订单终态: {exc}"
                )
                return 'unknown'

        status = str(order.get('status') or '').lower()
        filled = self._safe_float(order.get('filled', 0.0), 0.0)
        if filled > previous_known_amount + amount_tolerance:
            self._record_unresolved_entry_fill(order_id, recovered)
            return 'filled_wait_position'
        if status in {'closed', 'filled'}:
            if (
                not pending_layer_unconfirmed
                and previous_known_amount > 0
                and (
                    str(self.state.last_fill_order_id or '') == order_id
                    or str(self.state.unresolved_fill_order_id or '') == order_id
                )
            ):
                return 'known_terminal'
            self._record_unresolved_entry_fill(order_id, recovered)
            return 'filled_wait_position'
        if status in {'canceled', 'cancelled', 'expired', 'rejected'}:
            if not query_complete:
                print(
                    f"⚠️ 订单 {order_id} 虽显示 {status}，但成交历史不完整，"
                    "禁止按零成交重挂"
                )
                return 'unknown'
            if previous_known_amount > 0:
                if (
                    not pending_layer_unconfirmed
                    and (
                        str(self.state.last_fill_order_id or '') == order_id
                        or str(self.state.unresolved_fill_order_id or '') == order_id
                    )
                ):
                    return 'known_terminal'
                self._record_unresolved_entry_fill(order_id, recovered)
                return 'filled_wait_position'
            return 'canceled_zero_fill'
        return 'open' if status in {'open', 'new', 'live', 'partially_filled'} else 'unknown'

    def _resolve_pending_entry_without_position(self) -> str:
        """Backward-compatible wrapper for first-entry eventual consistency."""
        return self._resolve_missing_pending_entry_order(position=None)

    def sync_state_with_exchange(self):
        self._recover_entry_submission()
        position_ok, position = self._fetch_active_position()
        if not position_ok:
            print("⚠️ 持仓状态获取失败，保持当前运行态，稍后重试")
            self._write_live_snapshot(force=True, include_market=False)
            return

        open_orders = self.fetch_open_orders()
        orders_available = open_orders is not None
        if open_orders is None:
            open_orders = []
        non_reduce_orders = [o for o in open_orders if not o.get('reduceOnly', False)]

        if position:
            contracts = self._safe_float(position.get('contracts', 0))
            side = str(position.get('side', '')).lower()
            entry_price = self._safe_float(position.get('entryPrice', 0))
            previous_side = str(self.state.position_side or '').lower()
            side_changed = previous_side in {'long', 'short'} and previous_side != side
            previous_contracts = self._safe_float(self.state.last_known_contracts, 0.0)
            contracts_increased = side_changed or contracts > previous_contracts + 1e-9
            unresolved_fill_order_id = str(self.state.unresolved_fill_order_id or '').strip()
            pending_order_id = str(self.state.pending_entry_order_id or '').strip()
            recovery_order_id = str(
                # 仓位增加时，下一层 pending 身份比旧锚点的 unresolved 身份更具体。
                pending_order_id or unresolved_fill_order_id
            )
            recovery_client_oid = str(self.state.pending_entry_client_oid or '').strip()
            has_recovery_identity = bool(recovery_order_id or recovery_client_oid)
            recovery_pending_layer = int(self.state.pending_layer or 0)
            if orders_available:
                owned_entry_orders, foreign_entry_orders = self._split_owned_entry_orders(
                    open_orders,
                    side,
                )
                if foreign_entry_orders:
                    self._mark_state_sync_required(
                        "状态同步检测到外来同向开仓单"
                    )
                    print(
                        "🛑 检测到外来同向开仓单，保留其原状并暂停策略部署: "
                        f"{[self._entry_order_identity(order)[0] or self._entry_order_identity(order)[1] for order in foreign_entry_orders]}"
                    )
                    self._write_live_snapshot(force=True, include_market=True)
                    return
                non_reduce_orders = owned_entry_orders
            if side_changed:
                if not orders_available:
                    self._mark_state_sync_required(
                        "状态同步检测到方向变化，但无法确认旧加仓挂单"
                    )
                    print(
                        "🛑 持仓方向已变化，但挂单查询失败；"
                        "保留旧订单身份并暂停状态同步"
                    )
                    self._write_live_snapshot(force=True, include_market=True)
                    return
                if not self._prepare_position_side_change(
                    previous_side,
                    side,
                    open_orders,
                    reason="状态同步",
                ):
                    self._write_live_snapshot(force=True, include_market=True)
                    return
            elif orders_available and not self._cancel_wrong_direction_entry_orders(
                side,
                open_orders=open_orders,
                reason="状态同步",
            ):
                self._mark_state_sync_required("状态同步时错误方向挂单未确认撤销")
                self._write_live_snapshot(force=True, include_market=True)
                return
            # 成交价恢复成功前不能提前吞掉 contracts 增量，否则下一轮无法再推进 pending_layer。
            self._force_sync_position_side(
                position,
                reason="sync_state_with_exchange",
                sync_contracts=False,
            )
            if side_changed:
                unresolved_fill_order_id = ''
                pending_order_id = ''
                recovery_order_id = ''
                recovery_client_oid = ''
                has_recovery_identity = False
                recovery_pending_layer = 0
            if orders_available:
                expected_order_side = 'buy' if side == 'long' else 'sell'
                non_reduce_orders = [
                    o for o in open_orders
                    if not o.get('reduceOnly', False)
                    and str(o.get('side', '')).lower() == expected_order_side
                ]

            # 兼容旧版 BUG 已造成的损坏态：只剩一个零成交下一层的 unresolved ID，
            # 而正确的第1层锚点已被清空。Gate 对已取消普通单可能直接返回
            # ORDER_NOT_FOUND，因此不能单靠 fetch_order 证明取消；这里要求完整成交
            # 窗口中最新机器人首仓的成交量、方向、价格和当前第1层仓位全部吻合。
            # 若 unresolved 订单有任何成交，它会成为最新同向成交并无法通过该校验。
            if (
                orders_available
                and not non_reduce_orders
                and unresolved_fill_order_id
                and not pending_order_id
                and not contracts_increased
                and int(self.state.layer or 0) == 1
            ):
                if self._recover_single_layer_position_fill(position):
                    unresolved_fill_order_id = ''
                    recovery_order_id = ''
                    has_recovery_identity = False

            if (
                orders_available
                and not non_reduce_orders
                and has_recovery_identity
                and not contracts_increased
            ):
                resolving_order_id = pending_order_id or unresolved_fill_order_id
                pending_resolution = self._resolve_missing_pending_entry_order(position)
                if pending_resolution not in {'canceled_zero_fill', 'known_terminal'}:
                    print(
                        f"⏳ 待成交订单 {recovery_order_id or recovery_client_oid} 已从挂单列表消失，"
                        "但尚未确认零成交取消或仓位同步；保留层级和订单身份"
                    )
                    self._write_live_snapshot(force=True, include_market=True)
                    return
                self._clear_pending_entry_tracking(
                    reset_pending_layer=True,
                    clear_unresolved_order_id=resolving_order_id,
                )
                unresolved_fill_order_id = str(
                    self.state.unresolved_fill_order_id or ''
                ).strip()
                pending_order_id = str(self.state.pending_entry_order_id or '').strip()
                recovery_order_id = pending_order_id or unresolved_fill_order_id
                recovery_client_oid = ''
                has_recovery_identity = bool(recovery_order_id)
                recovery_pending_layer = self.state.layer

            self.state.bot_state = "IN_STRATEGY"
            self.state.position_side = side
            self.state.entry_price = entry_price

            price = entry_price or self._safe_float(position.get('markPrice', 0))
            if price <= 0:
                ticker = self.exchange.fetch_ticker(self.symbol)
                price = self._safe_float(ticker.get('last', 0))
            balance = self.get_wallet_balance() or 0

            # 优先使用 state.layer（runtime 中保存的真实值），避免用 contracts 反推导致误判
            if self.state.layer is not None and self.state.layer > 0:
                print(f"📌 使用 runtime 中的 layer={self.state.layer}")
                reference_balance = self._safe_float(self.state.initial_balance, 0.0) or balance
                estimated = self.estimate_current_layer(contracts, price, reference_balance)
                max_for_runtime_layer = self._max_expected_contracts_for_layer(
                    self.state.layer,
                    price,
                    reference_balance,
                )
                exceeds_runtime_layer_envelope = (
                    max_for_runtime_layer <= 0 or contracts > max_for_runtime_layer
                )
                if (
                    estimated > self.state.layer
                    and exceeds_runtime_layer_envelope
                    and not (
                        contracts_increased
                        and recovery_order_id
                        and recovery_pending_layer > self.state.layer
                    )
                ):
                    print(
                        f"⚠️ 检测到 runtime.layer={self.state.layer} 低于仓位规模估算层级 {estimated}，"
                        "已按只增不减原则修正"
                    )
                    self.state.layer = estimated
            else:
                estimated = self.estimate_current_layer(contracts, price, balance)
                print(f"⚠️ state.layer 缺失，回退到估算: {estimated}")
                self.state.layer = estimated
            self.state.phase = self._current_phase(position, current_price=price)
            self._repair_phase2_start_layer()
            if orders_available and non_reduce_orders:
                order_id, client_oid = self._entry_order_identity(non_reduce_orders[0])
                verified_anchor_order_id = str(
                    self.state.last_fill_order_id or ''
                ).strip()
                unresolved_order_id = str(
                    self.state.unresolved_fill_order_id or ''
                ).strip()
                if order_id and order_id == unresolved_order_id:
                    # The fill is known but its position delta is not fully visible
                    # yet. Preserve the original target layer instead of inventing
                    # another next layer from the still-open residual order.
                    self.state.pending_layer = max(
                        self.state.layer,
                        recovery_pending_layer,
                        self.state.pending_layer,
                    )
                elif (
                    order_id
                    and order_id == verified_anchor_order_id
                    and self._has_verified_last_fill_price()
                ):
                    # Same order still has a residual after a partial fill. It belongs
                    # to the current layer, not layer + 1.
                    self.state.pending_layer = self.state.layer
                else:
                    self.state.pending_layer = min(
                        self.max_layers,
                        self.state.layer + 1,
                    )
                self.state.pending_entry_price = self._pending_entry_price_from_orders(non_reduce_orders)
                self.state.pending_entry_amount = self._normalize_amount(
                    self._safe_float(non_reduce_orders[0].get('amount', 0.0), 0.0)
                )
                self.state.pending_entry_order_id = order_id
                self.state.pending_entry_client_oid = client_oid
                self.state.zero_fill_canceled_entry_order_id = ''
            elif orders_available and not has_recovery_identity:
                self.state.pending_layer = self.state.layer
                self.state.pending_entry_price = 0.0
                self.state.pending_entry_amount = 0.0
                self.state.pending_entry_order_id = ''
                self.state.pending_entry_client_oid = ''
                self.state.zero_fill_canceled_entry_order_id = ''
            elif not orders_available:
                print("⚠️ 挂单状态获取失败，本次仅同步持仓，不覆盖 pending 挂单状态")
            else:
                print("⏳ 挂单已消失但待成交身份仍在，本次不覆盖 pending 状态")

            # “上一层真实成交”和“下一层待成交订单”是两个独立身份：
            # - 仓位未增加时，只能复核 last_fill_order_id；绝不能用 pending ID
            #   查询上一层，否则零成交的下一层会清空正确锚点。
            # - 仓位确认增加后，才使用 pending/unresolved ID 晋升新的成交锚点。
            current_pending_order_id = str(self.state.pending_entry_order_id or '').strip()
            current_unresolved_order_id = str(
                self.state.unresolved_fill_order_id or ''
            ).strip()
            current_pending_client_oid = str(
                self.state.pending_entry_client_oid or ''
            ).strip()
            confirmed_anchor_order_id = str(self.state.last_fill_order_id or '').strip()
            preferred_fill_order_id = ''
            preferred_fill_client_oid = ''
            if contracts_increased and not side_changed:
                preferred_fill_order_id = current_pending_order_id or current_unresolved_order_id
                if not preferred_fill_order_id:
                    preferred_fill_client_oid = current_pending_client_oid
            elif not side_changed:
                preferred_fill_order_id = confirmed_anchor_order_id or current_unresolved_order_id

            if preferred_fill_order_id or preferred_fill_client_oid:
                previously_accounted_fill_amount = 0.0
                if (
                    preferred_fill_order_id
                    and current_unresolved_order_id == preferred_fill_order_id
                ):
                    previously_accounted_fill_amount = self._safe_float(
                        self.state.unresolved_fill_accounted_amount,
                        0.0,
                    )
                elif (
                    preferred_fill_order_id
                    and str(self.state.last_fill_order_id or '').strip()
                    == preferred_fill_order_id
                ):
                    previously_accounted_fill_amount = self._safe_float(
                        self.state.last_fill_amount,
                        0.0,
                    )
                fill_ready = self._ensure_verified_last_fill_price(
                    position,
                    force_refresh=True,
                    preferred_order_id=preferred_fill_order_id or None,
                    preferred_client_oid=preferred_fill_client_oid or None,
                    expected_contract_delta=(
                        contracts - previous_contracts
                        if contracts_increased and not side_changed
                        else 0.0
                        if (
                            preferred_fill_order_id
                            and (
                                preferred_fill_order_id == current_unresolved_order_id
                                or previously_accounted_fill_amount > 0
                            )
                        )
                        else None
                    ),
                    previously_accounted_fill_amount=previously_accounted_fill_amount,
                )
            elif int(self.state.layer or 0) == 1:
                # 仅用于修复已因旧版启动 BUG 丢失锚点的第1层状态。成交记录是
                # 价格来源；仓位均价只做一致性核验，绝不作为加仓价格兜底。
                fill_ready = self._recover_single_layer_position_fill(position)
            else:
                # 深层仓位没有精确订单身份时，最近同向成交可能来自手工交易或
                # 其他策略，不能自动成为末层锚点。
                with self.state_lock:
                    self.state.last_fill_price = 0.0
                    self.state.last_fill_time = ''
                    self.state.last_fill_order_id = ''
                    self.state.last_fill_amount = 0.0
                    self.state.last_fill_price_source = ''
                    self.state.unresolved_fill_accounted_amount = 0.0
                fill_ready = False
            if contracts_increased and fill_ready and recovery_pending_layer > self.state.layer:
                self.state.layer = recovery_pending_layer
                self.state.pending_layer = max(self.state.pending_layer, self.state.layer)
            if not contracts_increased or fill_ready:
                self.state.last_known_contracts = contracts
            if fill_ready and non_reduce_orders and self.state.last_fill_order_id:
                residual_order_ids = {
                    self._entry_order_identity(order)[0] for order in non_reduce_orders
                }
                if self.state.last_fill_order_id in residual_order_ids:
                    self.state.pending_layer = max(self.state.layer, recovery_pending_layer)
            if not fill_ready:
                print("🛑 无法从成交记录确认末次加仓价，暂停后续加仓")
                if orders_available and non_reduce_orders:
                    if self._cancel_entry_orders(non_reduce_orders):
                        print(
                            "✅ 已请求撤销缺少可靠间距锚点的加仓挂单；"
                            "保留订单身份，待确认零成交终态后再允许重建"
                        )
                    else:
                        print("⚠️ 无法撤销缺少可靠间距锚点的加仓挂单，请人工检查")
            self._save_runtime_state()
            self._write_live_snapshot(force=True, include_market=True)

            print(f"✅ 同步持仓成功: side={side}, contracts={contracts}, layer={self.state.layer}")
        else:
            if not orders_available:
                print("⚠️ 挂单状态获取失败，保持当前状态，稍后重试")
                self._write_live_snapshot(force=True, include_market=False)
                return
            owned_entry_orders, foreign_entry_orders = self._split_owned_entry_orders(
                open_orders,
                self.state.position_side,
            )
            if foreign_entry_orders:
                self._mark_state_sync_required(
                    "无仓状态检测到外来同向开仓单"
                )
                print(
                    "🛑 无仓状态检测到外来开仓单，保留其原状并暂停首仓部署: "
                    f"{[self._entry_order_identity(order)[0] or self._entry_order_identity(order)[1] for order in foreign_entry_orders]}"
                )
                self._write_live_snapshot(force=True, include_market=True)
                return
            non_reduce_orders = owned_entry_orders
            if not open_orders and (
                self.state.pending_entry_order_id or self.state.pending_entry_client_oid
            ):
                resolving_order_id = str(
                    self.state.pending_entry_order_id
                    or self.state.unresolved_fill_order_id
                    or ''
                ).strip()
                pending_resolution = self._resolve_pending_entry_without_position()
                if pending_resolution not in {'canceled_zero_fill', 'known_terminal'}:
                    print(
                        "⏳ 首仓挂单已从挂单列表消失，但尚未同时确认订单取消与空仓；"
                        "保留订单身份等待交易所最终一致"
                    )
                    self._write_live_snapshot(force=True, include_market=True)
                    return
                self._clear_pending_entry_tracking(
                    reset_pending_layer=True,
                    clear_unresolved_order_id=resolving_order_id,
                )
            if self._has_orphan_entry_orders(open_orders):
                print("⚠️ 检测到无持仓孤儿挂单，执行撤单并重置运行态")
                self._finalize_full_exit(reason="孤儿挂单清理")
                return
            if non_reduce_orders:
                entry_sides = [str(order.get('side') or '').lower() for order in non_reduce_orders]
                if (
                    len(non_reduce_orders) != 1
                    or any(side not in {'buy', 'sell'} for side in entry_sides)
                    or len(set(entry_sides)) != 1
                ):
                    print("🛑 无持仓时检测到多个或方向异常的开仓挂单，执行全撤并拒绝任选其一")
                    self._finalize_full_exit(reason="无仓异常开仓单清理")
                    return
                first_order = non_reduce_orders[0]
                self.state.bot_state = "IN_STRATEGY"
                self.state.position_side = 'long' if first_order['side'] == 'buy' else 'short'
                if self.state.layer == 0:
                    self.state.layer = 1
                self.state.pending_layer = max(self.state.pending_layer, self.state.layer)
                self.state.pending_entry_price = self._pending_entry_price_from_orders(non_reduce_orders)
                self.state.pending_entry_amount = self._normalize_amount(
                    self._safe_float(first_order.get('amount', 0.0), 0.0)
                )
                order_id, client_oid = self._entry_order_identity(first_order)
                if getattr(self.state, 'cycle_first_order_id', '') != order_id:
                    self.state.cycle_first_order_id = ''
                    self.state.cycle_first_client_oid = ''
                    self.state.cycle_breakout_anchor = None
                    self.state.cycle_maker_guard = None
                self.state.pending_entry_order_id = order_id
                self.state.pending_entry_client_oid = client_oid
                self.state.zero_fill_canceled_entry_order_id = ''
                # 无持仓时这只能是新首仓周期；不得让旧周期的成交来源或 unresolved ID
                # 覆盖当前首仓订单身份。
                self.state.last_fill_price = 0.0
                self.state.last_fill_time = ''
                self.state.last_fill_order_id = ''
                self.state.last_fill_amount = 0.0
                self.state.last_fill_price_source = ''
                self.state.unresolved_fill_order_id = ''
                self.state.unresolved_fill_accounted_amount = 0.0
                self._save_runtime_state()
                self._write_live_snapshot(force=True, include_market=True)
                print(
                    f"✅ 同步挂单状态: {len(non_reduce_orders)} 个开仓挂单, "
                    f"side={self.state.position_side}"
                )
            else:
                has_strategy_cycle = bool(
                    self.state.bot_state == 'IN_STRATEGY'
                    or getattr(self.state, 'server_stop_intents', None)
                    or self.state.last_known_contracts > 0
                    or self.state.layer > 0
                    or self.state.initial_balance > 0
                    or self.state.last_fill_order_id
                )
                if has_strategy_cycle:
                    print("⏳ 检测到策略周期的一次空仓空单快照，连续复核后再重置")
                    self._finalize_full_exit(reason="状态同步确认周期结束")
                else:
                    self._reset_state()
                    self._write_live_snapshot(force=True, include_market=True)
                    print("✅ 同步为空仓空单状态")

    # =========================================================
    # 主循环
    # =========================================================
    def run(self):
        print("\n" + "=" * 60)
        print("🤖 BITGET 马丁策略机器人（最终版）")
        print(f"  交易所: {getattr(self.exchange, 'name', 'Bitget')}")
        if getattr(self, "active_profile", ""):
            print(f"  策略档位: {self.active_profile}")
        print(f"  交易对: {self.symbol}")
        print(f"  杠杆: {self.leverage}X")
        print(
            f"  硬止损: 收益率 < -{self.max_loss_pct*100:.2f}% "
            f"(max_loss_pct={self.max_loss_pct}; 0.5=50%, 0.005=0.5%)"
        )
        print(f"  Phase1 首仓: {self.phase1_first_order_ratio*100:.2f}%")
        print(f"  Phase1 层数/倍率: {self.phase1_max_layers} / {self.phase1_layer_multipliers}")
        print(f"  Phase2 额外层数/倍率: {self.phase2_extra_layers} / {self.phase2_layer_multipliers}")
        print(f"  总最大层数: {self.max_layers}")
        if getattr(self, 'drawdown_guard_enabled', False):
            print("  马丁三级风控已启用 | PHASE2起逆势暂停补仓(前3层不撤单) | 首仓放量破位止损 | 4层起逆势保本预挂")
        if getattr(self, 'trend_layer1_atr_trail_enabled', False):
            print(
                f"  顺势首仓ATR呼吸空间已启用 | {self.trend_layer1_atr_trail_multiplier:g}×5m ATR"
                f" | 保底锁利 {self.trend_layer1_atr_profit_floor_pct*100:.2f}% ROE | 贴墙临时收紧破位即释放"
            )
        if getattr(self, 'trend_tp_enabled', False):
            print(f"  顺势首仓回撤确认已启用 | {trend_take_profit.WINDOW:g} 秒 | 峰值最大回吐 {trend_take_profit.MAX_GIVEBACK:.0%}")
        print(
            f"  动态移动止盈范围: {self.trailing_activation_min_pct*100:.2f}%"
            f" ~ {self.trailing_activation_max_pct*100:.2f}%"
        )
        print(
            "  激活层数系数: "
            + " / ".join(f"{value:.2f}" for value in self.trailing_activation_layer_multipliers)
        )
        print(
            "  回撤层数系数: "
            + " / ".join(f"{value:.2f}" for value in self.trailing_drawdown_layer_multipliers)
        )
        print(
            f"  阶段切换: 亏损达到 {self.phase_switch_loss_pct*100:.2f}% "
            f"或层数达到 {self.phase_switch_layer}"
        )
        print("=" * 60)

        self._bootstrap_exchange()
        _, startup_position = self.enforce_exchange_position_sync(reason="启动阶段")
        print(f"🧭 启动阶段: {self._current_phase(startup_position)}")
        startup_cover = disaster_stop.reconcile_hard(self, startup_position) if startup_position else 'covered'
        if startup_cover == 'breached':
            self._execute_exit_pipeline("启动时已越过硬止损", startup_position)
        elif startup_cover == 'covered':
            self._reconcile_startup_entry_orders()
        self._set_runtime_flag('last_phase', self.state.phase)
        self._start_ws_risk_monitor()
        self._write_live_snapshot(force=True, include_market=True)

        try:
            while True:
                try:
                    sync_ok, position = self.enforce_exchange_position_sync(
                        reason="主循环开始",
                        sync_contracts=False,
                    )
                    if not sync_ok:
                        time.sleep(min(self.error_sleep, max(self.loop_interval, 5)))
                        continue

                    if self._exit_in_progress.is_set():
                        print("⏳ 平仓流程执行中，等待交易所状态同步")
                        time.sleep(min(self.loop_interval, 2))
                        continue

                    hard_cover = disaster_stop.reconcile_hard(self, position) if position else 'covered'
                    if hard_cover == 'breached':
                        self._execute_exit_pipeline("Gate 标记价格已越过硬止损线", position)
                        time.sleep(self.loop_interval)
                        continue

                    if getattr(self.state, 'entry_submission', None):
                        self._recover_entry_submission(periodic=True)
                        if not self.state.entry_submission:
                            self.sync_state_with_exchange()
                            continue

                    # ====================================
                    # IDLE
                    # ====================================
                    if self.state.bot_state == "IDLE":
                        print(f"\n--- [状态: IDLE] ---")

                        if position:
                            print("检测到持仓，切换为策略模式")
                            self.sync_state_with_exchange()
                            time.sleep(self.loop_interval)
                            continue

                        trend_context = self.get_trend_context()
                        signal = trend_context['signal'] if trend_context else None
                        price = trend_context['price'] if trend_context else None
                        if signal == "SHORT":
                            try:
                                self.place_first_order('short', price, trend_context=trend_context)
                            except TypeError:
                                self.place_first_order('short', price)
                        elif signal == "LONG":
                            try:
                                self.place_first_order('long', price, trend_context=trend_context)
                            except TypeError:
                                self.place_first_order('long', price)
                        else:
                            print("等待信号...")

                    # ====================================
                    # IN_STRATEGY
                    # ====================================
                    elif self.state.bot_state == "IN_STRATEGY":
                        side_text = (self.state.position_side or "UNKNOWN").upper()
                        current_phase = self._current_phase(position)
                        print(f"\n--- [状态: IN_STRATEGY] ({side_text}, {current_phase}) ---")

                        # 1) 有持仓
                        if position:
                            current_contracts = self._safe_float(position.get('contracts', 0))

                            # 止盈止损
                            if self.check_trailing_tp(position):
                                reason = getattr(self, "_poll_exit_reason", None) or "轮询止盈/止损触发"
                                self._execute_exit_pipeline(f"{reason}，执行总平仓", position)
                                time.sleep(self.loop_interval)
                                continue

                            # 检测加/减仓成交并同步已确认层级
                            previous_contracts = self.state.last_known_contracts
                            if abs(current_contracts - previous_contracts) > 1e-9:
                                reference_price = self._safe_float(
                                    position.get('entryPrice', 0),
                                    self._safe_float(position.get('markPrice', 0), 0.0),
                                )
                                reference_balance = self._safe_float(self.state.initial_balance, 0.0)
                                if reference_balance <= 0:
                                    reference_balance = self.get_wallet_balance() or 0.0
                                if current_contracts > previous_contracts:
                                    added = current_contracts - previous_contracts
                                    if previous_contracts > 0:
                                        print(f"🎉 检测到加仓成交: +{added:.6f}")
                                    else:
                                        print(f"🎉 检测到新开仓: {current_contracts:.6f}")
                                else:
                                    reduced = previous_contracts - current_contracts
                                    print(f"🎉 检测到减仓成交: -{reduced:.6f}")

                                fill_ready = True
                                if current_contracts > previous_contracts:
                                    fill_order_id = str(
                                        self.state.pending_entry_order_id
                                        or self.state.unresolved_fill_order_id
                                        or ''
                                    ).strip()
                                    fill_client_oid = (
                                        str(self.state.pending_entry_client_oid or '').strip()
                                        if not fill_order_id
                                        else ''
                                    )
                                    accounted_fill_amount = 0.0
                                    if (
                                        fill_order_id
                                        and str(self.state.unresolved_fill_order_id or '').strip()
                                        == fill_order_id
                                    ):
                                        accounted_fill_amount = self._safe_float(
                                            self.state.unresolved_fill_accounted_amount,
                                            0.0,
                                        )
                                    elif (
                                        fill_order_id
                                        and str(self.state.last_fill_order_id or '').strip()
                                        == fill_order_id
                                    ):
                                        accounted_fill_amount = self._safe_float(
                                            self.state.last_fill_amount,
                                            0.0,
                                        )
                                    if fill_order_id or fill_client_oid:
                                        fill_ready = self._ensure_verified_last_fill_price(
                                            position,
                                            force_refresh=True,
                                            preferred_order_id=fill_order_id or None,
                                            preferred_client_oid=fill_client_oid or None,
                                            expected_contract_delta=(
                                                current_contracts - previous_contracts
                                            ),
                                            previously_accounted_fill_amount=(
                                                accounted_fill_amount
                                            ),
                                        )
                                    elif previous_contracts <= 0 and self.state.layer == 1:
                                        fill_ready = self._recover_single_layer_position_fill(position)
                                    else:
                                        fill_ready = False
                                    if not fill_ready:
                                        print(
                                            "🛑 仓位已增加，但无法确认对应的真实成交价；"
                                            "已失效旧锚点并暂停后续加仓"
                                        )

                                with self.state_lock:
                                    if current_contracts <= previous_contracts or fill_ready:
                                        self.state.last_known_contracts = current_contracts
                                    if (
                                        current_contracts > previous_contracts
                                        and fill_ready
                                        and self.state.pending_layer > self.state.layer
                                    ):
                                        self.state.layer = self.state.pending_layer
                                    elif (
                                        current_contracts > previous_contracts
                                        and fill_ready
                                        and reference_price > 0
                                        and reference_balance > 0
                                    ):
                                        estimated_layer = self.estimate_current_layer(
                                            current_contracts,
                                            reference_price,
                                            reference_balance,
                                        )
                                        if estimated_layer > self.state.layer:
                                            print(
                                                f"⚠️ pending_layer 未领先，按仓位规模兜底修正 layer: "
                                                f"{self.state.layer} -> {estimated_layer}"
                                            )
                                            self.state.layer = estimated_layer
                                            self.state.pending_layer = max(self.state.pending_layer, estimated_layer)
                                    if self.state.pending_layer < self.state.layer:
                                        self.state.pending_layer = self.state.layer
                                self._save_runtime_state()
                                if current_contracts > previous_contracts and not fill_ready:
                                    self._hold_breakout_adds(position)
                                    self._write_live_snapshot(force=True, include_market=True)
                                    time.sleep(self.loop_interval)
                                    continue

                            if self._exit_in_progress.is_set():
                                time.sleep(min(self.loop_interval, 2))
                                continue

                            if hard_cover != 'covered':
                                # Keep the software exit checks above active while remote cover is unknown.
                                self._suspend_unprotected_adds()
                                time.sleep(self.loop_interval)
                                continue
                            adds_held = self._hold_breakout_adds(position)
                            if drawdown_guard.manage(self, position) or adds_held:
                                self._write_live_snapshot(force=False, include_market=True)
                                time.sleep(self.loop_interval)
                                continue

                            # 只补下一层，不一次性全挂
                            next_layer = self.state.layer + 1
                            phase_cfg = self._phase_config(current_phase)
                            if next_layer <= phase_cfg['max_layers']:
                                open_orders = self.fetch_open_orders()
                                if open_orders is None:
                                    print("⚠️ 当前无法确认挂单状态，先不补挂，下一轮再试")
                                    time.sleep(self.loop_interval)
                                    continue
                                foreign_orders = [
                                    order for order in open_orders
                                    if not order.get('reduceOnly', False)
                                    and not self._is_owned_entry_order(order)
                                ]
                                if foreign_orders:
                                    self._mark_state_sync_required(
                                        "主循环检测到外来开仓单"
                                    )
                                    print(
                                        "🛑 主循环检测到外来开仓单，保留其原状并暂停部署: "
                                        f"{[self._entry_order_identity(order)[0] or self._entry_order_identity(order)[1] for order in foreign_orders]}"
                                    )
                                    self._write_live_snapshot(force=True, include_market=True)
                                    time.sleep(self.loop_interval)
                                    continue
                                add_orders = [o for o in open_orders if not o.get('reduceOnly', False)]
                                phase_changed = current_phase != str(self.state.last_phase or current_phase).upper()
                                if phase_changed:
                                    print(
                                        f"🧭 运行中阶段切换: {self.state.last_phase or 'UNKNOWN'} -> {current_phase}，"
                                        "检查并按新阶段参数重建加仓挂单"
                                    )
                                if self._retain_residual_fill_order(
                                    add_orders,
                                    current_phase,
                                    position,
                                ):
                                    self._write_live_snapshot(force=False, include_market=True)
                                    time.sleep(self.loop_interval)
                                    continue
                                if not add_orders and (
                                    self.state.pending_entry_order_id
                                    or self.state.pending_entry_client_oid
                                ):
                                    resolving_order_id = str(
                                        self.state.pending_entry_order_id
                                        or self.state.unresolved_fill_order_id
                                        or ''
                                    ).strip()
                                    pending_resolution = self._resolve_missing_pending_entry_order(position)
                                    if pending_resolution not in {
                                        'canceled_zero_fill',
                                        'known_terminal',
                                    }:
                                        print(
                                            "⏳ 待成交加仓单已从挂单列表消失，"
                                            "保留订单身份并等待成交/仓位最终一致"
                                        )
                                        self._write_live_snapshot(force=True, include_market=True)
                                        time.sleep(self.loop_interval)
                                        continue
                                    self._clear_pending_entry_tracking(
                                        reset_pending_layer=True,
                                        clear_unresolved_order_id=resolving_order_id,
                                    )
                                target_pending_layer = (
                                    min(self.max_layers, self.state.layer + 1)
                                    if add_orders else self.state.layer
                                )
                                if target_pending_layer != self.state.pending_layer:
                                    self._set_runtime_flag('pending_layer', target_pending_layer)
                                if len(add_orders) == 0:
                                    if phase_changed:
                                        self._set_runtime_flag('last_phase', current_phase)
                                    ticker = self.exchange.fetch_ticker(self.symbol)
                                    price = self._safe_float(ticker.get('last', 0))
                                    self.place_add_order(next_layer, price)
                                else:
                                    reconcile_price = self._safe_float(
                                        position.get('markPrice', 0),
                                        self._safe_float(position.get('entryPrice', 0), 0.0),
                                    )
                                    if reconcile_price <= 0:
                                        ticker = self.exchange.fetch_ticker(self.symbol)
                                        reconcile_price = self._safe_float(ticker.get('last', 0))
                                    if reconcile_price > 0:
                                        reason_prefix = ""
                                        if phase_changed:
                                            reason_prefix = f"阶段切换[{current_phase}] "
                                        self._reconcile_active_entry_orders(
                                            add_orders,
                                            next_layer,
                                            reconcile_price,
                                            position,
                                            reason_prefix=reason_prefix,
                                        )
                                        open_orders = self.fetch_open_orders() or []
                                        add_orders = [
                                            o for o in open_orders
                                            if not o.get('reduceOnly', False)
                                            and self._is_owned_entry_order(o)
                                        ]
                                    if phase_changed:
                                        self._set_runtime_flag('last_phase', current_phase)
                                    pending_price = self._pending_entry_price_from_orders(add_orders)
                                    if pending_price > 0 and abs(pending_price - self.state.pending_entry_price) > 1e-9:
                                        self._set_runtime_flag('pending_entry_price', pending_price)
                                    if add_orders:
                                        pending_amount = self._normalize_amount(self._safe_float(add_orders[0].get('amount', 0.0), 0.0))
                                        if abs(pending_amount - self.state.pending_entry_amount) > 1e-9:
                                            self._set_runtime_flag('pending_entry_amount', pending_amount)
                                        pending_order_id, pending_client_oid = self._entry_order_identity(add_orders[0])
                                        if pending_order_id != self.state.pending_entry_order_id:
                                            self._set_runtime_flag('pending_entry_order_id', pending_order_id)
                                        if pending_client_oid != self.state.pending_entry_client_oid:
                                            self._set_runtime_flag('pending_entry_client_oid', pending_client_oid)
                                    trigger_orders = [o for o in add_orders if o.get('type') == 'trigger']
                                    if trigger_orders:
                                        print(
                                            f"📋 当前已有 {len(add_orders)} 个加仓挂单: "
                                            f"委托价 {pending_price:.2f}"
                                        )
                                    else:
                                        print(
                                            f"📋 当前已有 {len(add_orders)} 个加仓挂单: "
                                            f"委托价 {pending_price:.2f}"
                                        )
                            else:
                                open_orders = self.fetch_open_orders()
                                if open_orders is None:
                                    print("⚠️ 已达阶段上限，但无法确认残余挂单状态，保持订单身份等待重试")
                                    time.sleep(self.loop_interval)
                                    continue
                                foreign_orders = [
                                    order for order in open_orders
                                    if not order.get('reduceOnly', False)
                                    and not self._is_owned_entry_order(order)
                                ]
                                if foreign_orders:
                                    self._mark_state_sync_required(
                                        "主循环检测到外来开仓单"
                                    )
                                    print(
                                        "🛑 主循环检测到外来开仓单，保留其原状并暂停部署: "
                                        f"{[self._entry_order_identity(order)[0] or self._entry_order_identity(order)[1] for order in foreign_orders]}"
                                    )
                                    self._write_live_snapshot(force=True, include_market=True)
                                    time.sleep(self.loop_interval)
                                    continue
                                add_orders = [
                                    order for order in open_orders
                                    if not order.get('reduceOnly', False)
                                ]
                                if self._retain_residual_fill_order(
                                    add_orders,
                                    current_phase,
                                    position,
                                ):
                                    self._write_live_snapshot(force=False, include_market=True)
                                    time.sleep(self.loop_interval)
                                    continue

                                orders_cleared = not add_orders
                                if add_orders:
                                    print("⚠️ 已达阶段上限，撤销不属于当前部分成交层的额外加仓挂单")
                                    orders_cleared = self._cancel_entry_orders(add_orders)
                                    if orders_cleared:
                                        print(
                                            "⏳ 阶段上限挂单已请求撤销，保留订单身份，"
                                            "待确认零成交终态后再清理"
                                        )
                                elif self.state.pending_entry_order_id or self.state.pending_entry_client_oid:
                                    resolving_order_id = str(
                                        self.state.pending_entry_order_id
                                        or self.state.unresolved_fill_order_id
                                        or ''
                                    ).strip()
                                    pending_resolution = self._resolve_missing_pending_entry_order(position)
                                    if pending_resolution in {'canceled_zero_fill', 'known_terminal'}:
                                        self._clear_pending_entry_tracking(
                                            reset_pending_layer=True,
                                            clear_unresolved_order_id=resolving_order_id,
                                        )
                                    else:
                                        print("⏳ 阶段上限的末次订单终态尚不明确，继续保留身份")
                                if current_phase == 'PHASE1':
                                    print(
                                        f"⚠️ 已达 PHASE1 阶段上限 {phase_cfg['max_layers']}，"
                                        f"等待亏损达到 {self.phase_switch_loss_pct*100:.2f}% 或更深层级后再切到 PHASE2"
                                    )
                                else:
                                    print(f"⚠️ 已达最后一层 {phase_cfg['max_layers']}，不再补挂，只做风控和止盈")

                        # 2) 无持仓，但可能有挂单
                        else:
                            if self.state.last_known_contracts > 0:
                                # 二次确认：API可能短暂返回无持仓，再查一次避免误判
                                recheck = self.get_active_position()
                                if recheck:
                                    print(f"⚠️ API短暂返回无持仓，二次确认仍有仓位 {self._safe_float(recheck.get('contracts', 0)):.6f}，跳过重置")
                                    self._write_live_snapshot(force=True, include_market=True)
                                    time.sleep(self.loop_interval)
                                    continue
                                if (
                                    self.state.pending_entry_order_id
                                    or self.state.pending_entry_client_oid
                                ):
                                    self.sync_state_with_exchange()
                                    time.sleep(self.loop_interval)
                                    continue
                                print("✅ 检测到持仓已关闭，本轮结束")
                                self._finalize_full_exit(reason="主循环确认持仓关闭")
                                time.sleep(self.loop_interval)
                                continue

                            open_orders = self.fetch_open_orders()
                            if open_orders is None:
                                print("⚠️ 当前无法确认挂单状态，保持原状态，下一轮再试")
                                time.sleep(self.loop_interval)
                                continue
                            if not open_orders:
                                if (
                                    self.state.pending_entry_order_id
                                    or self.state.pending_entry_client_oid
                                ):
                                    self.sync_state_with_exchange()
                                    time.sleep(self.loop_interval)
                                    continue
                                if (
                                    self.state.bot_state == 'IN_STRATEGY'
                                    or getattr(self.state, 'server_stop_intents', None)
                                    or self.state.layer > 0
                                    or self.state.initial_balance > 0
                                ):
                                    print("⏳ 无仓无单但仍有策略周期状态，连续确认后再回到 IDLE")
                                    self._finalize_full_exit(reason="主循环确认空仓空单")
                                else:
                                    print("📭 无持仓无挂单，回到 IDLE")
                                    self._reset_state()
                                time.sleep(self.loop_interval)
                                continue

                            # 无持仓但有挂单 -> 检查趋势
                            trend_context = self.get_trend_context()
                            signal = trend_context['signal'] if trend_context else None
                            price = trend_context['price'] if trend_context else None
                            if pending_maker.check_open(self, open_orders, price):
                                self._write_live_snapshot(force=False, include_market=True)
                                time.sleep(self.loop_interval)
                                continue

                            if self.state.position_side == 'long' and signal == 'SHORT':
                                print("⚠️ 原计划做多，但当前更适合反向做空，撤单重挂")
                                if self._finalize_full_exit(reason="首仓反向前清理"):
                                    self.place_first_order('short', price)

                            elif self.state.position_side == 'short' and signal == 'LONG':
                                print("⚠️ 原计划做空，但当前更适合反向做多，撤单重挂")
                                if self._finalize_full_exit(reason="首仓反向前清理"):
                                    self.place_first_order('long', price)

                            elif signal == "WAIT":
                                if self._is_pending_entry_signal_compatible(
                                    str(self.state.position_side or ''),
                                    trend_context,
                                ):
                                    print("📊 信号转为 stretched，但趋势方向仍兼容，保留首仓挂单继续等待")
                                else:
                                    print("📊 横盘/方向失效，取消挂单，等待更清晰信号")
                                    self._finalize_full_exit(reason="首仓信号失效清理")

                            else:
                                print("📊 趋势与挂单方向兼容，继续等待成交")

                    self._write_live_snapshot(force=False, include_market=True)
                    time.sleep(self.loop_interval)

                except KeyboardInterrupt:
                    print("\n用户中断，退出...")
                    break
                except Exception as e:
                    print(f"❌ 主循环错误: {e}")
                    traceback.print_exc()
                    time.sleep(self.error_sleep)
        finally:
            self._write_live_snapshot(force=True, include_market=True)
            self._stop_ws_risk_monitor()

    # =========================================================
    # CLI
    # =========================================================
    def switch_profile(self, target_profile: str) -> str:
        alias_map = {
            '9layer': 'conservative_3x_9layer',
            '3x': 'conservative_3x_9layer',
            'conservative': 'conservative_3x_9layer',
            'conservative_3x_9layer': 'conservative_3x_9layer',
            'plan_a': 'plan_a_5x_5layer',
            '5layer': 'plan_a_5x_5layer',
            '5x': 'plan_a_5x_5layer',
            'plan_a_5x_5layer': 'plan_a_5x_5layer',
            '3x7': 'plan_a_3x_7layer',
            '7layer': 'plan_a_3x_7layer',
            'plan_a_3x': 'plan_a_3x_7layer',
            'plan_a_3x_7layer': 'plan_a_3x_7layer',
            'plan_b': 'plan_b_5x_4layer',
            '4layer': 'plan_b_5x_4layer',
            'plan_b_5x_4layer': 'plan_b_5x_4layer',
        }
        key = alias_map.get(str(target_profile or '').strip().lower(), str(target_profile or '').strip())
        cfg_file = getattr(self, 'config_path', ROOT / 'config' / 'config.json')
        with open(cfg_file, 'r', encoding='utf-8') as f:
            raw_cfg = json.load(f)
        profiles = raw_cfg.get('profiles') or {}
        if key not in profiles:
            raise ValueError(f"未知策略档位: {target_profile}，可选: {list(profiles.keys())}")
        prof = profiles[key]
        raw_cfg['active_profile'] = key
        for k, v in prof.items():
            if k != 'description':
                raw_cfg[k] = v
        with open(cfg_file, 'w', encoding='utf-8') as f:
            json.dump(raw_cfg, f, indent=2, ensure_ascii=False)
            f.write('\n')
        print(f"🎛️ 已切换策略档位至 [{key}]: {prof.get('description', '')}")
        print(f"   杠杆={raw_cfg['leverage']}X | 首仓比例={raw_cfg['first_order_ratio']*100:.2f}% | 最大层数={raw_cfg['max_layers']} | 硬止损=-{raw_cfg['max_loss_pct']*100:.1f}% ROE")
        return key

    def main(self):
        parser = argparse.ArgumentParser(description='BITGET 马丁策略机器人（最终版）')
        parser.add_argument('--run', action='store_true', help='运行机器人')
        parser.add_argument('--balance', action='store_true', help='查询余额')
        parser.add_argument('--position', action='store_true', help='查询持仓')
        parser.add_argument('--trend', action='store_true', help='趋势分析')
        parser.add_argument('--sync', action='store_true', help='同步交易所状态到本地状态')
        parser.add_argument(
            '--switch-profile',
            type=str,
            default='',
            help='一键切换策略档位 (conservative_3x_9layer / plan_a_5x_5layer / plan_b_5x_4layer 或简写 9layer / plan_a / plan_b)',
        )
        args = parser.parse_args()

        if args.switch_profile:
            self.switch_profile(args.switch_profile)
        elif args.run:
            self.run()
        elif args.balance:
            self.setup_account()
            balance = self.get_wallet_balance()
            print(f"\n💰 账户余额: {balance} USDT")
        elif args.position:
            self.setup_account()
            pos = self.get_active_position()
            if pos:
                print(f"\n📊 当前持仓:")
                print(f"  方向: {pos.get('side')}")
                print(f"  数量: {pos.get('contracts')}")
                print(f"  均价: {pos.get('entryPrice')}")
                print(f"  盈亏: {pos.get('unrealizedPnl')}")
                print(f"  收益率: {pos.get('percentage')}")
            else:
                print("\n无持仓")
        elif args.trend:
            self.setup_account()
            self.get_trend()
        elif args.sync:
            self.setup_account()
            self.sync_state_with_exchange()
        else:
            parser.print_help()


if __name__ == '__main__':
    configure_runtime_logging()
    bot = MartinBot()
    bot.main()
