"""Commands that Orders sends at the start of the saga."""

from typing import Annotated, TypedDict
from uuid import UUID

from pydantic import BaseModel, Field

RESERVE_STOCK = "catalog.reserve_stock.v1"
MAX_INT32 = 2**31 - 1


class RequestedItem(TypedDict):
    product_id: Annotated[int, Field(gt=0, le=MAX_INT32)]
    quantity: Annotated[int, Field(gt=0, le=MAX_INT32)]


class ReserveStockPayload(BaseModel):
    order_id: int = Field(gt=0)
    items: list[RequestedItem] = Field(min_length=1)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)


class AuthorizePaymentPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0)
