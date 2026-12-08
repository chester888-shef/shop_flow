from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Path
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from shopflow_common.auth import Principal, require_scope
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.enums import PaymentOperationKind, PaymentOperationStatus
from app.models import PaymentOperation
from app.schemas import PaymentAccepted, PaymentServerError, PaymentSubmission
from app.services import PaymentRequestConflict, submit_payment

router = APIRouter(prefix="/payments", tags=["payments"])


class PaymentStatus(BaseModel):
    kind: PaymentOperationKind
    status: PaymentOperationStatus
    amount_minor: int


@router.get("/{order_id}", dependencies=[Depends(require_scope("payments:read", token_use="service"))])
async def payment_status(
    order_id: Annotated[int, Path(gt=0, le=2**31 - 1)],
    session: Annotated[AsyncSession, Depends(get_session)],
) -> list[PaymentStatus]:
    statement = (
        select(PaymentOperation)
        .where(PaymentOperation.order_id == order_id)
        .order_by(PaymentOperation.kind, PaymentOperation.operation_id)
    )
    operations = (await session.scalars(statement)).all()
    return [PaymentStatus(kind=row.kind, status=row.status, amount_minor=row.amount_minor) for row in operations]


@router.post("/{action}", status_code=202, response_model=PaymentAccepted, responses={500: {"model": PaymentServerError}})
async def accept_payment(
    action: Literal["authorize", "capture", "void", "refund"],
    body: PaymentSubmission,
    key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)],
    principal: Annotated[Principal, Depends(require_scope("payments:write", token_use="service"))],
    session: Annotated[AsyncSession, Depends(get_session)],
) -> PaymentAccepted | JSONResponse:
    try:
        result = await submit_payment(session, principal.subject, key, action, body)
    except PaymentRequestConflict as exc:
        raise HTTPException(422, str(exc)) from exc
    if isinstance(result, PaymentServerError):
        return JSONResponse(result.model_dump(mode="json"), status_code=500)
    return result
