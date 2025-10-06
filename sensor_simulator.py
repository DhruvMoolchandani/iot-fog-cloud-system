# sensor_simulator.py
# Simulates multiple sensors that post vehicle counts (and occasional accident events) to the fog server.

import time
import requests
import random
import threading

FOG_SENSOR_URL = "http://localhost:5000/fog/sensor"


def run_sensor(sensor_id, base_rate=5, variability=3):
    """
    Sensor posts vehicle_count frequently.
    Occasionally generates an 'accident' event.
    """
    print(f"Starting sensor {sensor_id}...")
    while True:
        # simulate vehicle count
        vc = max(0, int(random.gauss(base_rate, variability)))

        # small probability of accident
        is_accident = random.random() < 0.015  # 1.5% chance

        payload = {"vehicle_count": vc, "accident": is_accident}

        # Priority: if accident -> EMERGENCY, otherwise -> LOW to allow offloading
        priority = "EMERGENCY" if is_accident else "LOW"
        task_type = "accident_check" if is_accident else "vehicle_count"
        deadline = 1.0 if is_accident else 4.0  # Tighter deadline for accidents

        data = {
            "origin": sensor_id,
            "task_type": task_type,
            "priority": priority,
            "deadline_secs": deadline,
            "payload": payload
        }

        try:
            resp = requests.post(FOG_SENSOR_URL, json=data, timeout=1.0)
            if resp.status_code != 200:
                print(f"[{sensor_id}] Error posting data: {resp.status_code}")
        except requests.exceptions.RequestException as e:
            print(f"[{sensor_id}] Sensor post error: {e}")

        # Sleep less time to increase load on fog server
        time.sleep(0.8 + random.random() * 0.4)


if __name__ == "__main__":
    # Spawn more sensors to increase the load
    num_sensors = 5
    sensors = []
    for i in range(num_sensors):
        sid = f"sensor-{i + 1}"
        # Start each sensor thread
        t = threading.Thread(target=run_sensor, args=(sid, 8 + i * 2, 3), daemon=True)
        t.start()
        sensors.append(t)

    print(f"✅ {num_sensors} sensors are running. Press Ctrl+C to exit.")
    try:
        # Keep the main thread alive
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping sensors.")