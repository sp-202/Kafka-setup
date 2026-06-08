import json
import time
import uuid
import random
from datetime import datetime, timezone
from confluent_kafka import Producer

# ── Delivery report ───────────────────────────────────────────────────────────
def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR] Delivery failed: {err}")
    else:
        print(f"[OK] → {msg.topic()} partition={msg.partition()} offset={msg.offset()}")

# ── Fake K8s cluster metadata ─────────────────────────────────────────────────
NAMESPACES     = ["default", "kube-system", "monitoring", "production", "staging"]
DEPLOYMENTS    = ["api-gateway", "auth-service", "payment-service",
                  "user-service", "notification-service", "redis-cache",
                  "postgres-db", "nginx-ingress", "prometheus", "grafana"]
CONTAINERS     = ["app", "sidecar", "init-container", "envoy-proxy"]
NODES          = ["node-01", "node-02", "node-03", "node-04"]
LOG_LEVELS     = ["INFO", "INFO", "INFO", "WARN", "ERROR", "DEBUG"]  # weighted
REASONS        = {
    "INFO":  [
        "Pod started successfully",
        "Readiness probe passed",
        "Liveness probe passed",
        "Successfully pulled image",
        "Container started",
        "Endpoints updated",
        "ConfigMap reloaded",
        "HPA scaled deployment",
        "Rolling update completed",
        "Service account token mounted",
    ],
    "WARN":  [
        "High memory usage detected: 82%",
        "Slow response time: 1200ms",
        "Retrying failed request (attempt 2/3)",
        "Pod pending due to insufficient CPU",
        "PVC near capacity: 87% used",
        "Certificate expiring in 7 days",
        "Rate limit threshold approaching",
    ],
    "ERROR": [
        "CrashLoopBackOff: container exited with code 1",
        "OOMKilled: container exceeded memory limit",
        "ImagePullBackOff: failed to pull image",
        "Readiness probe failed: connection refused",
        "Liveness probe failed: timeout after 30s",
        "Failed to mount volume: PVC not found",
        "Evicted: node memory pressure",
        "Pod failed to schedule: insufficient resources",
    ],
    "DEBUG": [
        "Reconciliation loop triggered",
        "Cache miss for key: user-session-token",
        "gRPC connection established",
        "etcd lease renewed",
        "Syncing informer cache",
    ],
}

# ── Build one log entry ───────────────────────────────────────────────────────
def generate_log():
    deployment = random.choice(DEPLOYMENTS)
    namespace  = random.choice(NAMESPACES)
    level      = random.choice(LOG_LEVELS)
    pod_suffix = uuid.uuid4().hex[:8]

    return {
        "log_id":       str(uuid.uuid4()),
        "timestamp":    datetime.now(timezone.utc).isoformat(),
        "level":        level,
        "namespace":    namespace,
        "node":         random.choice(NODES),
        "deployment":   deployment,
        "pod":          f"{deployment}-{pod_suffix}",
        "container":    random.choice(CONTAINERS),
        "message":      random.choice(REASONS[level]),
        "duration_ms":  round(random.uniform(1, 2000), 2) if level != "ERROR" else None,
        "exit_code":    random.choice([0, 0, 0, 1, 137]) if level == "ERROR" else 0,
    }

# ── Producer ──────────────────────────────────────────────────────────────────
def produce_logs():
    producer = Producer({
        "bootstrap.servers": "localhost:9092",
        "client.id":         "k8s-log-producer",
    })

    topic = "logs"
    print(f"Producing K8s-style logs to '{topic}' ... Ctrl+C to stop\n")

    try:
        while True:
            # burst: send 3-8 logs per cycle to simulate real cluster noise
            for _ in range(random.randint(50, 100)):
                log   = generate_log()
                value = json.dumps(log).encode("utf-8")
                key   = log["namespace"].encode("utf-8")  # partition by namespace

                producer.poll(0)
                producer.produce(
                    topic,
                    key=key,
                    value=value,
                    callback=delivery_report
                )

            print(f"[{datetime.now().strftime('%H:%M:%S')}] Batch sent")
            time.sleep(1)

    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        producer.flush()
        print("Done.")

if __name__ == "__main__":
    produce_logs()