# fog_server.py
# Fog node HTTP server + Dashboard (Flask + SocketIO).
# Receives sensor data at /fog/sensor, schedules tasks, processes locally or forwards to cloud,
# and emits real-time metrics to connected dashboards.

from flask import Flask, request, render_template_string, jsonify
from flask_socketio import SocketIO, emit
import threading
import time
import uuid
import requests
from collections import deque
import traceback

# === CONFIG (ADJUSTED) ===
FOG_PORT = 5000
CLOUD_URL = "http://127.0.0.1:7000/cloud/receive"  # Cloud endpoint (cloud_server.py)
MAX_FOG_QUEUE = 2  # Reduced capacity threshold to trigger forwarding sooner
LOCAL_PROCESSING_TIME = 0.35  # Increased time to make fog busier
LATENCY_THRESHOLD = 2.0  # example deadline threshold (seconds)

app = Flask("fog_server")
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")

# Local queue for incoming tasks
task_queue = deque()
queue_lock = threading.Lock()

# For metrics
metrics = {
    "tasks_processed_locally": 0,
    "tasks_forwarded_to_cloud": 0,
    "tasks_failed": 0,
    "avg_local_processing_time": 0.0,
    "avg_total_latency": 0.0,
    "recent_alerts": []  # list of strings
}

# small store of processed records for dashboard
history = []


def log_metric_update():
    # emit metrics to connected dashboard clients
    socketio.emit("metrics_update", {"metrics": metrics, "history": history[-200:]})


def simulate_local_processing(task):
    """Simulate processing at fog and return processing_time"""
    start = time.time()
    time.sleep(LOCAL_PROCESSING_TIME)
    end = time.time()
    return end - start


def forward_to_cloud(task, max_retries=3, backoff=0.2):
    """Forward task to cloud with retries, return time spent or None on total failure"""
    attempt = 0
    start_total = time.time()
    while attempt < max_retries:
        attempt += 1
        try:
            resp = requests.post(CLOUD_URL, json=task, timeout=3.0)
            resp.raise_for_status()  # Raise an exception for bad status codes
            print(
                f"[FOG] Forward attempt {attempt} for task {task.get('task_id')} -> {CLOUD_URL} status={resp.status_code}")
            return time.time() - start_total
        except requests.exceptions.RequestException as e:
            print(f"[FOG] Error forwarding task {task.get('task_id')} attempt {attempt}: {e}")
            time.sleep(backoff * (2 ** attempt))  # Exponential backoff

    total_elapsed = time.time() - start_total
    print(
        f"[FOG] All {max_retries} forward attempts failed for task {task.get('task_id')} (total elapsed {total_elapsed:.3f}s)")
    return None


def decision_engine(task):
    """
    Simple rule-based decision:
    - If EMERGENCY or deadline is very tight: process locally
    - Else if current_queue < MAX_FOG_QUEUE: process locally
    - Else forward to cloud
    """
    now = time.time()
    arrival = task.get("arrival_time", now)
    deadline = task.get("deadline_secs", LATENCY_THRESHOLD)
    priority = task.get("priority", "LOW")

    elapsed = now - arrival
    remaining_budget = deadline - elapsed

    if priority == "EMERGENCY" or remaining_budget < 0.5:
        return "FOG"

    with queue_lock:
        qlen = len(task_queue)

    if qlen < MAX_FOG_QUEUE:
        return "FOG"

    return "CLOUD"


def worker_thread():
    """Continuously process tasks from queue"""
    while True:
        task = None
        with queue_lock:
            if task_queue:
                task = task_queue.popleft()
        if not task:
            time.sleep(0.05)
            continue

        where = decision_engine(task)
        task_id = task.get("task_id")

        total_latency = 0
        processed_at_location = "N/A"

        if where == "FOG":
            proc_time = simulate_local_processing(task)
            total_latency = time.time() - task["arrival_time"]
            processed_at_location = "FOG"
            metrics["tasks_processed_locally"] += 1
            metrics["avg_local_processing_time"] = (
                    (metrics["avg_local_processing_time"] * (metrics["tasks_processed_locally"] - 1) + proc_time)
                    / metrics["tasks_processed_locally"]
            )
        else:  # CLOUD
            forwarding_duration = forward_to_cloud(task)
            if forwarding_duration is not None:
                total_latency = time.time() - task["arrival_time"]
                processed_at_location = "CLOUD"
                metrics["tasks_forwarded_to_cloud"] += 1
            else:
                total_latency = time.time() - task["arrival_time"]
                processed_at_location = "FAILED"
                metrics["tasks_failed"] += 1

        # Update average total latency for completed tasks
        if processed_at_location != "FAILED":
            prev_count = metrics["tasks_processed_locally"] + metrics["tasks_forwarded_to_cloud"]
            if prev_count > 0:
                metrics["avg_total_latency"] = (
                        (metrics["avg_total_latency"] * (prev_count - 1) + total_latency) / prev_count
                )

        # Record history for dashboard
        rec = {
            "task_id": task_id,
            "origin": task.get("origin"),
            "type": task.get("task_type"),
            "priority": task.get("priority"),
            "processed_at": processed_at_location,
            "arrival_time": task["arrival_time"],
            "completion_time": time.time(),
            "latency": total_latency
        }
        history.append(rec)

        if task.get("payload", {}).get("accident", False):
            alert_msg = f"Accident detected by {task.get('origin')} at {time.strftime('%H:%M:%S')}"
            metrics["recent_alerts"].append(alert_msg)
            metrics["recent_alerts"] = metrics["recent_alerts"][-10:]
            socketio.emit("alert", {"msg": alert_msg})

        log_metric_update()


@app.route("/")
def index():
    return render_template_string(DASHBOARD_HTML)


@app.route("/fog/sensor", methods=["POST"])
def sensor_receive():
    """Sensors (or simulator) POST here."""
    data = request.get_json(force=True)
    now = time.time()
    task = {
        "task_id": str(uuid.uuid4()),
        "origin": data.get("origin"),
        "task_type": data.get("task_type", "vehicle_count"),
        "priority": data.get("priority", "LOW"),
        "deadline_secs": float(data.get("deadline_secs", LATENCY_THRESHOLD)),
        "arrival_time": now,
        "payload": data.get("payload", {})
    }
    with queue_lock:
        task_queue.append(task)

    socketio.emit("sensor_reading", {"origin": task["origin"], "payload": task["payload"], "ts": now})
    log_metric_update()
    return jsonify({"status": "queued", "task_id": task["task_id"]}), 200


@app.route("/fog/metrics", methods=["GET"])
def get_metrics():
    return jsonify(metrics)


# (DASHBOARD_HTML remains the same as your original file)
DASHBOARD_HTML = """
<!doctype html>
<html>
<head>
  <title>Fog Dashboard — Smart Traffic Prototype</title>
  <script src="https://cdn.socket.io/4.7.2/socket.io.min.js"></script>
  <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
  <style>
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; margin: 20px; background-color: #f4f7f6; color: #333;}
    .row { display:flex; gap: 20px; flex-wrap: wrap; }
    .card { padding: 16px; border-radius:8px; box-shadow:0 4px 8px rgba(0,0,0,0.05); background:white; }
    h2, h3, h4 { color: #1a252f; }
    #metrics-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
    #metrics-grid > div > span { font-weight: bold; color: #0056b3; font-size: 1.2em; }
    table { width: 100%; border-collapse: collapse; }
    th, td { text-align: left; padding: 8px; border-bottom: 1px solid #ddd; }
    th { background-color: #e9ecef; }
    tr:hover { background-color: #f5f5f5; }
    #alerts li { color: #c82333; font-weight: bold; }
  </style>
</head>
<body>
  <h2>Fog Dashboard — Smart Traffic Prototype</h2>
  <div class="row">
    <div class="card" style="width:450px;">
      <h3>Live Metrics</h3>
      <div id="metrics-grid">
        <div>Tasks (Local): <span id="localCount">0</span></div>
        <div>Tasks (Cloud): <span id="cloudCount">0</span></div>
        <div>Avg Proc (Local): <span id="avgProc">0</span> s</div>
        <div>Avg Latency (Total): <span id="avgLat">0</span> s</div>
        <div>Failed Tasks: <span id="failedCount">0</span></div>
      </div>
      <h4 style="margin-top: 20px;">Recent Alerts</h4>
      <ul id="alerts"></ul>
    </div>

    <div class="card" style="flex:1; min-width: 400px;">
      <h3>Vehicle Count (Real-Time)</h3>
      <canvas id="vehChart"></canvas>
    </div>
  </div>

  <div style="margin-top:20px;" class="card">
    <h3>Recent Task History (last 20)</h3>
    <table border="0" cellpadding="6">
      <thead><tr><th>Task ID</th><th>Origin</th><th>Type</th><th>Priority</th><th>Processed At</th><th>Latency(s)</th></tr></thead>
      <tbody id="history"></tbody>
    </table>
  </div>

<script>
  const socket = io();

  const vehCtx = document.getElementById('vehChart').getContext('2d');
  const vehChart = new Chart(vehCtx, {
    type: 'line',
    data: { labels: [], datasets: [{ label: 'vehicle_count', data: [], fill: false, borderColor: 'rgb(75, 192, 192)', tension: 0.1 }] },
    options: { animation:false, scales:{ x:{ display:true }, y:{ beginAtZero:true } } }
  });

  socket.on('connect', () => { console.log('Connected to fog server'); });

  socket.on('sensor_reading', (data) => {
    const vc = data.payload.vehicle_count;
    const ts = new Date(data.ts * 1000).toLocaleTimeString();
    if (typeof vc === 'number') {
      vehChart.data.labels.push(ts);
      vehChart.data.datasets[0].data.push(vc);
      if (vehChart.data.labels.length > 30) {
        vehChart.data.labels.shift();
        vehChart.data.datasets[0].data.shift();
      }
      vehChart.update();
    }
  });

  socket.on('metrics_update', (data) => {
    const m = data.metrics;
    document.getElementById('localCount').innerText = m.tasks_processed_locally;
    document.getElementById('cloudCount').innerText = m.tasks_forwarded_to_cloud;
    document.getElementById('failedCount').innerText = m.tasks_failed || 0;
    document.getElementById('avgProc').innerText = m.avg_local_processing_time.toFixed(3);
    document.getElementById('avgLat').innerText = m.avg_total_latency.toFixed(3);

    const hist = data && data.history ? data.history.slice(-20).reverse() : [];
    const tbody = document.getElementById('history');
    tbody.innerHTML = '';
    for (const r of hist) {
      const tr = document.createElement('tr');
      tr.innerHTML = `<td>${r.task_id.slice(0,6)}...</td><td>${r.origin}</td><td>${r.type}</td><td>${r.priority}</td><td>${r.processed_at}</td><td>${r.latency.toFixed(3)}</td>`;
      const processedAtCell = tr.cells[4];
      if (r.processed_at === 'CLOUD') processedAtCell.style.color = 'blue';
      if (r.processed_at === 'FAILED') processedAtCell.style.color = 'red';
      tbody.appendChild(tr);
    }

    const alerts = m.recent_alerts || [];
    const ul = document.getElementById('alerts');
    ul.innerHTML = '';
    for (const a of alerts.slice().reverse()) {
      const li = document.createElement('li'); li.innerText = a; ul.appendChild(li);
    }
  });

  socket.on('alert', (data) => {
    // We already show alerts in the list, a browser alert can be annoying
    console.log("ALERT RECEIVED: ", data.msg);
  });
</script>
</body>
</html>
"""

if __name__ == "__main__":
    t = threading.Thread(target=worker_thread, daemon=True)
    t.start()
    print(f"✅ Fog server running. Dashboard at http://127.0.0.1:{FOG_PORT}")
    socketio.run(app, host="0.0.0.0", port=FOG_PORT)