from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

MANUAL_REVIEW_STEPS = ("STOCK_RELEASE_REJECTED", "STOCK_RESTORE_REJECTED", "CAPTURE_REFUND_REJECTED")


async def saga_metrics(session: AsyncSession) -> list[str]:
    counts = dict((await session.execute(text("""
        SELECT step, count(*) FROM order_sagas
        WHERE step IN ('CONFIRMED', 'CANCELLED') GROUP BY step
    """))).all())
    lines = ["# TYPE shopflow_sagas_completed_total counter"]
    for step in ("CONFIRMED", "CANCELLED"):
        lines.append(f'shopflow_sagas_completed_total{{result="{step}"}} {counts.get(step, 0)}')

    # Sagas that a compensation could not finish; each one needs an operator (see the runbook).
    review = dict((await session.execute(text("""
        SELECT step, count(*) FROM order_sagas WHERE step = ANY(:steps) GROUP BY step
    """), {"steps": list(MANUAL_REVIEW_STEPS)})).all())
    lines.append("# TYPE shopflow_sagas_manual_review gauge")
    for step in MANUAL_REVIEW_STEPS:
        lines.append(f'shopflow_sagas_manual_review{{step="{step}"}} {review.get(step, 0)}')

    # History starts with the initial step. Several events can occur within one step.
    durations = await session.execute(text("""
        WITH events AS (
            SELECT s.order_id, h.pos, h.entry->>'step' AS step,
                   coalesce((h.entry->>'at')::timestamptz, o.created_at) AS started,
                   lag(h.entry->>'step') OVER (PARTITION BY s.order_id ORDER BY h.pos) AS previous
            FROM order_sagas s JOIN orders o ON o.id = s.order_id
            CROSS JOIN LATERAL jsonb_array_elements(s.history) WITH ORDINALITY h(entry, pos)
        ), transitions AS (
            SELECT step, started,
                   lead(started) OVER (PARTITION BY order_id ORDER BY pos) AS finished
            FROM events WHERE step IS DISTINCT FROM previous
        )
        SELECT step, count(*), sum(greatest(0, extract(epoch FROM finished - started)))
        FROM transitions WHERE finished IS NOT NULL GROUP BY step
    """))
    lines.append("# TYPE shopflow_saga_step_duration_seconds summary")
    for step, count, seconds in durations:
        lines.append(f'shopflow_saga_step_duration_seconds_count{{step="{step}"}} {count}')
        lines.append(f'shopflow_saga_step_duration_seconds_sum{{step="{step}"}} {seconds}')
    return lines
