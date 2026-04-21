#!/usr/bin/env python3
"""
WindpowerSimulator v1.0.0 — 一区风电场站数据模拟器（Greengrass 组件）
替代 SensorCollector，在没有真实 Modbus/IEC104 设备时生成模拟数据
输出 JSONL 到 /tmp/data-outbox/，由三区 DataCollectorAgent SSH 读取上传
"""
import json
import os
import random
import time
from datetime import datetime, timezone

# ─── 配置 ───
SITE_ID = os.environ.get("SITE_ID", "SITE-HB-001")
OUTBOX_DIR = os.environ.get("OUTBOX_DIR", "/tmp/data-outbox")
FLUSH_INTERVAL = int(os.environ.get("FLUSH_INTERVAL", "30"))
COLLECT_INTERVAL = int(os.environ.get("COLLECT_INTERVAL", "5"))
MAX_BATCH_SIZE = int(os.environ.get("MAX_BATCH_SIZE", "100"))

LOG = "[WindpowerSimulator v1.0.0]"

# ─── 风机配置 ───
TURBINES = [
    {"device_id": "WT-001", "lat": 41.8057, "lon": 123.4315},
    {"device_id": "WT-002", "lat": 41.8062, "lon": 123.4320},
    {"device_id": "WT-003", "lat": 41.8070, "lon": 123.4310},
]

# ─── 储能配置 ───
ESS_UNITS = [
    {"device_id": "ESS-001", "lat": 41.8060, "lon": 123.4320},
]


def gen_turbine_data(device):
    wind_speed = round(random.uniform(3, 15), 1)
    if wind_speed < 3:
        power = 0.0
    elif wind_speed < 12:
        power = round(2000 * ((wind_speed - 3) / 9) ** 3, 1)
    else:
        power = 2000.0
    return {
        "site_id": SITE_ID,
        "device_id": device["device_id"],
        "device_type": "wind_turbine",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": json.dumps({
            "latitude": device["lat"] + random.uniform(-0.005, 0.005),
            "longitude": device["lon"] + random.uniform(-0.005, 0.005),
        }),
        "measurements": json.dumps({
            "wind_speed": wind_speed,
            "wind_direction": random.randint(0, 360),
            "rotor_speed": round(wind_speed * 1.5, 1),
            "active_power": power,
            "nacelle_temperature": round(random.uniform(30, 55), 1),
            "bearing_temperature": round(random.uniform(40, 70), 1),
            "gearbox_oil_temperature": round(random.uniform(35, 60), 1),
            "blade_pitch_angle": round(random.uniform(0, 15), 1),
            "yaw_angle": random.randint(0, 360),
        }),
        "status": "running" if power > 0 else "standby",
        "alarm_code": None,
    }


def gen_ess_data(device):
    soc = round(random.uniform(20, 90), 1)
    power = round(random.uniform(-100, 100), 1)
    status = "charging" if power > 0 else "discharging" if power < 0 else "idle"
    return {
        "site_id": SITE_ID,
        "device_id": device["device_id"],
        "device_type": "energy_storage",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": json.dumps({
            "latitude": device["lat"],
            "longitude": device["lon"],
        }),
        "measurements": json.dumps({
            "soc": soc,
            "soh": round(random.uniform(95, 100), 1),
            "voltage": round(random.uniform(700, 800), 1),
            "current": round(power / 0.75, 1),
            "active_power": power,
            "cell_max_temperature": round(random.uniform(25, 40), 1),
            "cell_min_temperature": round(random.uniform(20, 35), 1),
            "cell_max_voltage": round(random.uniform(3.35, 3.45), 3),
            "cell_min_voltage": round(random.uniform(3.30, 3.40), 3),
            "charge_cycles": random.randint(500, 2000),
        }),
        "status": status,
        "alarm_code": None,
    }


def gen_grid_data():
    return {
        "site_id": SITE_ID,
        "device_id": "GRID-001",
        "device_type": "grid_meter",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "measurements": json.dumps({
            "grid_frequency": round(50 + random.uniform(-0.05, 0.05), 3),
            "grid_voltage_a": round(10350 + random.uniform(-50, 50), 1),
            "grid_voltage_b": round(10380 + random.uniform(-50, 50), 1),
            "grid_voltage_c": round(10360 + random.uniform(-50, 50), 1),
            "active_power_export": round(random.uniform(5000, 20000), 1),
            "reactive_power": round(random.uniform(-500, 500), 1),
            "power_factor": round(random.uniform(0.95, 1.0), 3),
            "daily_energy_export": round(random.uniform(50000, 200000), 1),
        }),
        "status": "connected",
    }


def flush_records(records):
    """将缓存记录写入 /tmp/data-outbox/ JSONL 文件"""
    os.makedirs(OUTBOX_DIR, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    filename = f"{OUTBOX_DIR}/batch-{ts}.jsonl"
    with open(filename, "w") as f:
        for record in records:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    os.chmod(filename, 0o666)
    print(f"{LOG} Flushed {len(records)} records to {filename}", flush=True)


def main():
    print(f"{LOG} Started - site={SITE_ID}, flush_interval={FLUSH_INTERVAL}s, "
          f"collect_interval={COLLECT_INTERVAL}s", flush=True)
    print(f"{LOG} Turbines: {[t['device_id'] for t in TURBINES]}", flush=True)
    print(f"{LOG} ESS: {[e['device_id'] for e in ESS_UNITS]}", flush=True)
    print(f"{LOG} Outbox: {OUTBOX_DIR}", flush=True)

    buffer = []
    last_flush = time.time()

    while True:
        try:
            for turbine in TURBINES:
                buffer.append(gen_turbine_data(turbine))
            for ess in ESS_UNITS:
                buffer.append(gen_ess_data(ess))
            buffer.append(gen_grid_data())

            now = time.time()
            if now - last_flush >= FLUSH_INTERVAL or len(buffer) >= MAX_BATCH_SIZE:
                flush_records(buffer)
                buffer = []
                last_flush = now

            time.sleep(COLLECT_INTERVAL)
        except Exception as e:
            print(f"{LOG} Error: {e}", flush=True)
            time.sleep(COLLECT_INTERVAL)


if __name__ == "__main__":
    main()
