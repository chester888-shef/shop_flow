from typing import Self

from pydantic import BaseModel, Field, model_validator
from shopflow_common.messaging import MessageEnvelope


class OrderItemCreate(BaseModel):
    product_id: int = Field(gt=0)
    quantity: int = Field(gt=0)


class OrderCreate(BaseModel):
    items: list[OrderItemCreate] = Field(min_length=1)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)


class OrderAccepted(BaseModel):
    order_id: int


class OrderResultEnvelope(MessageEnvelope):
    @model_validator(mode="after")
    def validate_payload_order_id(self) -> Self:
        if self.payload.get("order_id") != self.order_id:
            raise ValueError("Payload order_id must match the envelope")
        return self
