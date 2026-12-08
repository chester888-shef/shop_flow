from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

STOCK_RESERVED = "stock.reserved.v2"
STOCK_REJECTED = "stock.rejected.v1"


class StockAllocation(BaseModel):
    product_id: int = Field(gt=0)
    warehouse_id: int = Field(gt=0)
    quantity: int = Field(gt=0, strict=True)
    unit_price_minor: int = Field(gt=0, strict=True)


class StockReservedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    allocations: list[StockAllocation] = Field(min_length=1)


class StockRejectedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    reason: Literal["insufficient_stock", "invalid_request"]
