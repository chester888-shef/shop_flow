import sys
import time

import httpx


def main(trace_id: str, scenario: str) -> None:
    expected = {
        ("shopflow-gateway", "POST /orders"),
        ("shopflow-orders", "POST /orders"),
        ("shopflow-orders", "rabbitmq.publish catalog.reserve_stock.v1"),
        ("shopflow-catalog", "inbox.process catalog.reserve_stock.v1"),
        ("shopflow-payments", "inbox.process payments.authorize.v1"),
    }
    if scenario == "confirmed":
        expected.update({
            ("shopflow-payments", "inbox.process payments.capture.v1"),
            ("shopflow-notifications", "inbox.process order.confirmed.v1"),
        })
    elif scenario == "cancelled":
        expected.update({
            ("shopflow-payments", "rabbitmq.publish payment.authorization_rejected.v1"),
            ("shopflow-catalog", "inbox.process catalog.release_reservation.v1"),
            ("shopflow-orders", "inbox.process stock.released.v1"),
        })
    else:
        raise ValueError(f"Unsupported trace scenario: {scenario}")

    deadline = time.monotonic() + 35
    remaining = expected
    disconnected = False
    with httpx.Client(timeout=3, trust_env=False) as client:
        while time.monotonic() < deadline:
            response = client.get(f"http://jaeger:16686/api/traces/{trace_id}")
            if response.status_code == 200 and (traces := response.json()["data"]):
                assert len(traces) == 1
                trace = traces[0]
                assert trace["traceID"] == trace_id
                assert all(span["traceID"] == trace_id for span in trace["spans"])
                spans = {span["spanID"]: span for span in trace["spans"]}
                observed = {
                    (trace["processes"][span["processID"]]["serviceName"], span["operationName"]): span["spanID"]
                    for span in spans.values()
                }
                remaining = expected - observed.keys()
                if not remaining:
                    root = observed["shopflow-gateway", "POST /orders"]
                    disconnected = any(
                        not linked_to_root(observed[operation], root, spans) for operation in expected
                    )
                    if not disconnected:
                        print(f"PASS: one Jaeger trace for {scenario}: {trace_id}")
                        return
            time.sleep(1)
    raise AssertionError(f"Trace {trace_id} missing spans: {sorted(remaining)}, disconnected: {disconnected}")


def linked_to_root(span_id: str, root: str, spans: dict) -> bool:
    visited = set()
    while span_id in spans and span_id not in visited:
        if span_id == root:
            return True
        visited.add(span_id)
        parents = [ref["spanID"] for ref in spans[span_id]["references"] if ref["refType"] == "CHILD_OF"]
        if not parents:
            return False
        span_id = parents[0]
    return False


if __name__ == "__main__":
    main(*sys.argv[1:])
