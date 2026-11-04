"""EMA拉伸闸 + 破位记忆 干跑验证（只读，不下单）。

用真实行情评估：
1. 当前市场两个方向的拉伸闸结论（真实 EMA/ATR）
2. 模拟 2026-10-25 场景：EMA 头顶 700 点、ATR 250 时的追空是否被拦
3. 破位记忆：贴支撑离场 -> 记忆 -> 未破位前再空被拦 -> 收盘破位后放行
"""
import importlib.util
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

spec = importlib.util.spec_from_file_location("martin_bot_dryrun_stbm", ROOT / "scripts" / "martin-bot.py")
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)

bot = martin.MartinBot()

ctx = bot.get_trend_context()
assert ctx, "趋势上下文不可用"
print(f"\n=== 真实行情: {ctx['market_state']} / {ctx['signal']} ===")

for side in ('short', 'long'):
    r = bot._ema_stretch_gate_check(side, ctx)
    print(f"\n[拉伸闸 {side.upper()}] blocked={r['blocked']}")
    print(f"  deviation={r['deviation']:.2f} threshold={r['threshold']:.2f} ({r['multiplier']}xATR)")
    print(f"  reason: {r['reason']}")

# 模拟 10-25 场景：暴跌后 RSI 修复，EMA 头顶 700 点，5m ATR 250，追空
fake = {'market_state': 'TREND_DOWN', 'signal': 'SHORT', 'price': 79400.0,
        'ema_fast': 80100.0, 'atr': 250.0, 'rsi': 26.9, 'adx': 67.0}
r = bot._ema_stretch_gate_check('short', fake)
print(f"\n[复盘 10-25 追空@79400 拉伸闸] blocked={r['blocked']} reason: {r['reason']}")

# RSI 闸新阈值（35/65）
print(f"\n[RSI闸配置] oversold_block={bot.rsi_extreme_oversold_block} overbought_block={bot.rsi_extreme_overbought_block}")
fake_rsi = dict(fake, rsi=30.0)
rr = bot._rsi_extreme_gate_check('short', fake_rsi)
print(f"[复盘 10-25 RSI=30 再空] blocked={rr['blocked']} reason: {rr['reason']}")

# 破位记忆链路（in-memory，不动真实 state 文件）
bot._break_memory = None
bot.state.position_side = 'short'
bot._structure_tp_sr_cache = {'at': 0.0, 'sr': None}
real_save = bot._persist_entry_gate_state
bot._persist_entry_gate_state = lambda: None  # 干跑不落盘

sr = bot._structure_tp_sr()
price = float(sr.get('current_price', 0))
sup = float((sr.get('support') or [0])[0])
print(f"\n=== SR(1h): price={price:.2f} 最近支撑={sup:.2f} ATR={float(sr.get('atr',0)):.2f} ===")

# 场景1: 正好贴支撑平仓 -> 记忆应记录
bot._structure_tp_sr_cache = {'at': time.time(), 'sr': dict(sr, current_price=sup + 0.2 * float(sr.get('atr', 1)))}
bot._maybe_record_break_memory()
mem = bot._break_memory
print(f"[贴支撑离场] 记忆={'已记录' if mem else '未记录'} {mem or ''}")
if mem:
    ctx2 = {'market_state': 'TREND_DOWN', 'signal': 'SHORT'}
    r = bot._break_memory_gate_check('short', ctx2, bot._structure_tp_sr_cache['sr'])
    print(f"[未破位再空] blocked={r['blocked']} reason: {r['reason']}")
    bot._sr_gate_closed_break_confirmed = lambda p, s: True
    r = bot._break_memory_gate_check('short', ctx2, bot._structure_tp_sr_cache['sr'])
    print(f"[收盘破位后] blocked={r['blocked']} reason: {r['reason']} 记忆={'已清' if bot._break_memory is None else '残留'}")

bot._persist_entry_gate_state = real_save
print("\n干跑完成")
