from datetime import datetime
from typing import Self

from pydantic import BaseModel, Field, model_validator
from shopflow_common.commands import MAX_INT32
from shopflow_common.messaging import MessageEnvelope


class OrderItemCreate(BaseModel):
    product_id: int = Field(gt=0, le=MAX_INT32)
    quantity: int = Field(gt=0, le=MAX_INT32)


class OrderCreate(BaseModel):
    items: list[OrderItemCreate] = Field(min_length=1, max_length=100)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)


class OrderAccepted(BaseModel):
    order_id: int


class OrderDetails(BaseModel):
    order_id: int
    status: str
    total_minor: int | None
    cancellation_reason: str | None = None
    created_at: datetime
    history: list[dict]


class OrderResultEnvelope(MessageEnvelope):
    @model_validator(mode="after")
    def validate_payload_order_id(self) -> Self:
        if self.payload.get("order_id") != self.order_id:
            raise ValueError("Payload order_id must match the envelope")
        return self
