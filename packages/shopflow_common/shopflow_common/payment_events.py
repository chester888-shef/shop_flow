from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

PAYMENT_AUTHORIZE = "payments.authorize.v1"
PAYMENT_AUTHORIZED = "payment.authorized.v1"
PAYMENT_AUTHORIZATION_FAILED = "payment.authorization_failed.v1"
PAYMENT_AUTHORIZATION_REJECTED = "payment.authorization_rejected.v1"
PAYMENT_CAPTURE = "payments.capture.v1"
PAYMENT_CAPTURED = "payment.captured.v1"
PAYMENT_CAPTURE_REJECTED = "payment.capture_rejected.v1"
PAYMENT_COMPENSATE_CAPTURE = "payments.compensate_capture.v1"
PAYMENT_VOID = "payments.void.v1"
PAYMENT_VOIDED = "payment.voided.v1"
PAYMENT_REFUND = "payments.refund.v1"
PAYMENT_REFUNDED = "payment.refunded.v1"
PAYMENT_REFUND_REJECTED = "payment.refund_rejected.v1"


class CapturePaymentPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)


class PaymentAuthorizedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)


class PaymentAuthorizationRejectedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)
    reason: Literal["authorization_declined"]


class PaymentAuthorizationFailedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)
    reason: Literal["authorization_provider_error"] = "authorization_provider_error"


class PaymentCapturedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)


class PaymentCaptureRejectedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)
    reason: Literal["capture_declined", "capture_cancelled"]


class CompensateCapturePayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    capture_operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)


class VoidPaymentPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)


class PaymentVoidedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)


class RefundPaymentPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)


class PaymentRefundedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)


class PaymentRefundRejectedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0, strict=True)
    reason: Literal["amount_exceeds_captured_balance"]
