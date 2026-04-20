#!/usr/bin/env python3
"""
windpower-simulator.py — 场站数据模拟器
生成风机/储能/并网模拟数据，用于 IoT Core MQTT Test Client 测试
或通过 boto3 直接发布到 IoT Core
"""
import json
import random
import time
import sys
from datetime import datetime, timezone

SITE_ID = "SITE-HB-001"


def gen_turbine_data(device_id, lat=41.8057, lon=123.4315):
    wind_speed = round(random.uniform(3, 15), 1)
    if wind_speed < 3:
        power = 0
    elif wind_speed < 12:
        power = round(2000 * ((wind_speed - 3) / 9) ** 3, 1)
    else:
        power = 2000.0
    return {
        "site_id": SITE_ID,
        "device_id": device_id,
        "device_type": "wind_turbine",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": json.dumps({
            "latitude": lat + random.uniform(-0.005, 0.005),
            "longitude": lon + random.uniform(-0.005, 0.005)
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
        "alarm_code": None
    }


def gen_ess_data(device_id, lat=41.8060, lon=123.4320):
    soc = round(random.uniform(20, 90), 1)
    power = round(random.uniform(-100, 100), 1)
    status = "charging" if power > 0 else "discharging" if power < 0 else "idle"
    return {
        "site_id": SITE_ID,
        "device_id": device_id,
        "device_type": "energy_storage",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": json.dumps({"latitude": lat, "longitude": lon}),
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
        "alarm_code": None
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
        "status": "connected"
    }


def print_sample():
    """打印样例数据，用于 MQTT Test Client 手动发布"""
    print("=" * 60)
    print("风机数据")
    print(f"Topic: windpower/site/{SITE_ID}/turbine/WT-001/telemetry")
    print(json.dumps(gen_turbine_data("WT-001"), indent=2, ensure_ascii=False))
    print()
    print("=" * 60)
    print("储能数据")
    print(f"Topic: windpower/site/{SITE_ID}/ess/ESS-001/telemetry")
    print(json.dumps(gen_ess_data("ESS-001"), indent=2, ensure_ascii=False))
    print()
    print("=" * 60)
    print("并网数据")
    print(f"Topic: windpower/site/{SITE_ID}/grid/telemetry")
    print(json.dumps(gen_grid_data(), indent=2, ensure_ascii=False))


def publish_loop(region="cn-north-1", interval=5):
    """持续发布模拟数据到 IoT Core（需要 boto3 + AWS 凭证）"""
    import boto3
    client = boto3.client("iot-data", region_name=region)
    print(f"Publishing to IoT Core ({region}) every {interval}s ...")

    turbines = ["WT-001", "WT-002", "WT-003"]
    ess_units = ["ESS-001"]

    while True:
        for tid in turbines:
            data = gen_turbine_data(tid)
            topic = f"windpower/site/{SITE_ID}/turbine/{tid}/telemetry"
            client.publish(topic=topic, payload=json.dumps(data))
            print(f"  → {topic}", flush=True)

        for eid in ess_units:
            data = gen_ess_data(eid)
            topic = f"windpower/site/{SITE_ID}/ess/{eid}/telemetry"
            client.publish(topic=topic, payload=json.dumps(data))
            print(f"  → {topic}", flush=True)

        grid = gen_grid_data()
        topic = f"windpower/site/{SITE_ID}/grid/telemetry"
        client.publish(topic=topic, payload=json.dumps(grid))
        print(f"  → {topic}", flush=True)

        print(f"  [{datetime.now().strftime('%H:%M:%S')}] batch sent", flush=True)
        time.sleep(interval)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--publish":
        region = sys.argv[2] if len(sys.argv) > 2 else "cn-north-1"
        publish_loop(region=region)
    else:
        print_sample()
