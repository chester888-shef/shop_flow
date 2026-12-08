import time

import httpx

with httpx.Client(timeout=4, trust_env=False) as client:
    for service in ("gateway", "orders", "catalog", "payments", "notifications", "identity"):
        for probe in ("live", "ready"):
            client.get(f"http://{service}:8000/health/{probe}").raise_for_status()

    queries = (
        'count(up{job="shopflow"} == 1) == 4',
        'count(shopflow_outbox_backlog) == 4',
        'count(shopflow_dlq_unresolved) == 4',
        'shopflow_sagas_completed_total{result="CONFIRMED"} >= 1',
        'shopflow_sagas_completed_total{result="CANCELLED"} >= 1',
        'shopflow_saga_step_duration_seconds_sum{step="AWAITING_RESERVATION"} > 0',
    )
    for query in queries:
        for _ in range(45):
            response = client.get("http://prometheus:9090/api/v1/query", params={"query": query})
            response.raise_for_status()
            if response.json()["data"]["result"]:
                break
            time.sleep(1)
        else:
            raise AssertionError(query)
print("PASS: six service probes and Prometheus metrics from four services")
