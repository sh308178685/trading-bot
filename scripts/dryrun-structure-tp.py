"""结构收紧止盈 干跑验证（只读，不下单）。

用真实 1h SR 数据 + 现价评估空头/多头两种方向，
另外模拟"贴位"场景（价格假挪到支撑/阻力附近）验证收紧路径。
"""
import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

spec = importlib.util.spec_from_file_location("martin_bot_dryrun_stp", ROOT / "scripts" / "martin-bot.py")
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)

bot = martin.MartinBot()

sr = bot.find_support_resistance()
assert sr, "SR 数据不可用"
price = float(sr.get('current_price', 0))
atr = float(sr.get('atr', 0))
print(f"\n=== 真实行情: 价格={price:.2f} ATR(1h)={atr:.2f} ===")
print(f"支撑: {[round(float(x), 2) for x in (sr.get('support') or [])][:3]}")
print(f"阻力: {[round(float(x), 2) for x in (sr.get('resistance') or [])][:3]}")

for side in ('short', 'long'):
    _, _, info = bot._structure_tp_adjust_values(side, price, 0.009, 0.31)
    print(f"\n[{side.upper()} @ 现价 {price:.2f}] active={info['active']} level={info['level']:.2f} "
          f"distance={info['distance']:.2f} zone={info['zone']:.2f}")
    print(f"  reason: {info['reason']}")

# 模拟贴位：价格挪到最近支撑/阻力 0.3*ATR 处
sup = float((sr.get('support') or [0])[0])
res = float((sr.get('resistance') or [0])[0])
for side, level in (('short', sup), ('long', res)):
    if level <= 0:
        continue
    fake_price = level + 0.3 * atr if side == 'short' else level - 0.3 * atr
    act, trail, info = bot._structure_tp_adjust_values(side, fake_price, 0.009, 0.31)
    print(f"\n[模拟贴位 {side.upper()} @ {fake_price:.2f}] active={info['active']}")
    print(f"  激活阈值: 0.90% -> {act*100:.2f}% | 回撤容忍: 31% -> {trail*100:.0f}%")
    print(f"  reason: {info['reason']}")
    assert info['active'], "贴位场景必须收紧"
    assert act <= 0.009 and trail <= 0.155

# 验证真实风险上下文链路
bot.state.position_side = None
ctx = bot._build_risk_context()
print(f"\n=== _build_risk_context 链路 ===")
print(f"structure_tp 字段存在: {'structure_tp' in (ctx or {})}")
if ctx:
    print(f"激活阈值={ctx['activate_pct']*100:.2f}% 回撤比例={ctx['trail_ratio']*100:.0f}% "
          f"structure_active={ctx['structure_tp']['active']}")
print("\n✅ 干跑完成")
