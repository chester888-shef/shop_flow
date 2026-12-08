"""Pydantic schemas for Catalog."""

from typing import Annotated, TypedDict

from pydantic import BaseModel, Field


class RequestedItem(TypedDict):
    product_id: Annotated[int, Field(gt=0)]
    quantity: Annotated[int, Field(gt=0)]


class ReserveStockPayload(BaseModel):
    order_id: int = Field(gt=0)
    items: list[RequestedItem] = Field(min_length=1)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)


