from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

STOCK_RESERVED = "stock.reserved.v2"
STOCK_REJECTED = "stock.rejected.v1"
CONFIRM_RESERVATION = "catalog.confirm_reservation.v1"
STOCK_CONFIRMED = "stock.confirmed.v1"
STOCK_CONFIRMATION_REJECTED = "stock.confirmation_rejected.v1"
RELEASE_RESERVATION = "catalog.release_reservation.v1"
STOCK_RELEASED = "stock.released.v1"
STOCK_RELEASE_REJECTED = "stock.release_rejected.v1"
RESTORE_RESERVATION = "catalog.restore_reservation.v1"
STOCK_RESTORED = "stock.restored.v1"
STOCK_RESTORE_REJECTED = "stock.restore_rejected.v1"


class ConfirmReservationPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID


class StockConfirmedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID


class StockConfirmationRejectedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    reason: Literal["reservation_unavailable"]


class ReleaseReservationPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID


class StockReleasedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID


class StockReleaseRejectedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    reason: Literal["reservation_unavailable"]


class RestoreReservationPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID


class StockRestoredPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID


class StockRestoreRejectedPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    reason: Literal["reservation_unavailable"]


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
