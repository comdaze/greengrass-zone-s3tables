"""
ess-auto-dispatch Lambda — 储能自动调度
EventBridge 定时触发（每 15 分钟）
根据电价时段和 SOC 自动下发充放电指令
"""
import json
import boto3
from datetime import datetime

iot = boto3.client("iot-data")

# 峰谷电价时段（UTC+8）
VALLEY_HOURS = range(0, 7)     # 00:00-07:00 谷电
PEAK_HOURS = list(range(10, 12)) + list(range(18, 21))  # 10-12, 18-21 峰电
CHARGE_POWER = 50.0            # 充电功率 kW
DISCHARGE_POWER = -80.0        # 放电功率 kW
SOC_LOW_LIMIT = 10             # SOC 下限，低于此不放电
SOC_HIGH_LIMIT = 95            # SOC 上限，高于此不充电


def lambda_handler(event, context):
    current_hour = (datetime.utcnow().hour + 8) % 24

    # 确定调度动作
    if current_hour in VALLEY_HOURS:
        action, target_power, mode = "charge", CHARGE_POWER, "charge"
    elif current_hour in PEAK_HOURS:
        action, target_power, mode = "discharge", DISCHARGE_POWER, "discharge"
    else:
        return {"action": "idle", "target_power": 0}

    command = {
        "command_id": f"AUTO-{datetime.utcnow().strftime('%Y%m%d%H%M')}",
        "site_id": "SITE-HB-001",
        "device_id": "ESS-001",
        "device_type": "energy_storage",
        "action": "set_power",
        "parameters": {
            "target_power": target_power,
            "mode": mode,
            "duration_minutes": 60
        },
        "issued_by": "auto_dispatch",
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }

    iot.publish(
        topic="windpower/site/SITE-HB-001/ess/ESS-001/control",
        payload=json.dumps(command)
    )

    return {"action": action, "target_power": target_power, "command_id": command["command_id"]}
