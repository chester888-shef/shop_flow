from typing import Literal
from pydantic import BaseModel, Field
from shopflow_common.commands import AuthorizePaymentPayload
from uuid import UUID




class PaymentSubmission(BaseModel):
    model_config = {"extra": "forbid"}

    order_id: int = Field(gt=0, le=2**31 - 1, strict=True)
    operation_id: UUID
    amount_minor: int = Field(gt=0, le=2**63 - 1, strict=True)
    sequence: int | None = Field(default=None, gt=0, le=2**31 - 1, strict=True)


class PaymentAccepted(BaseModel):
    order_id: int
    operation_id: UUID


class PaymentServerError(PaymentAccepted):
    reason: Literal["authorization_provider_error"] = "authorization_provider_error"
