from pydantic import BaseModel, Field

ORDER_CONFIRMED = "order.confirmed.v1"
ORDER_CANCELLED = "order.cancelled.v1"


class OrderConfirmedPayload(BaseModel):
    order_id: int = Field(gt=0)
    user_id: int = Field(gt=0)
    total_minor: int = Field(gt=0, strict=True)


class OrderCancelledPayload(BaseModel):
    order_id: int = Field(gt=0)
    user_id: int = Field(gt=0)
    reason: str = Field(min_length=1, max_length=64)
