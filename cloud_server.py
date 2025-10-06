# cloud_server.py
# Simple cloud receiver: accepts forwarded tasks and stores logs in memory (and returns ack).

from flask import Flask, request, jsonify
import time
from threading import Lock

app = Flask("cloud_server")
logs = []
lock = Lock()

@app.route("/cloud/receive", methods=["POST"])
def receive():
    data = request.get_json(force=True)
    received_time = time.time()
    # store record with timestamp
    record = {
        "task_id": data.get("task_id"),
        "origin": data.get("origin"),
        "type": data.get("task_type"),
        "priority": data.get("priority"),
        "arrived_at_cloud": received_time,
        "payload": data.get("payload")
    }
    with lock:
        logs.append(record)
    # simulate some heavy processing (short sleep)
    time.sleep(0.2)
    return jsonify({"status": "ok", "received_at": received_time}), 200

@app.route("/cloud/logs", methods=["GET"])
def get_logs():
    with lock:
        return jsonify(logs)

@app.route("/")
def index():
    return """
    <h2>☁️ Cloud Server Running</h2>
    <p>This is the cloud layer receiving tasks from the Fog Node.</p>
    <p>👉 <a href="/cloud/logs" target="_blank">Click here to view received task logs</a></p>
    """

if __name__ == "__main__":
    # Run on port 7000
    app.run(host="0.0.0.0", port=7000)

