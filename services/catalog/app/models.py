from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base


class InboxMessage(Base):
    __tablename__ = "inbox"

    message_id: Mapped[UUID] = mapped_column(primary_key=True)
    order_id: Mapped[int] 
    message_type: Mapped[str]
    sequence: Mapped[int]
    payload: Mapped[dict] = mapped_column(JSONB)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class OutboxMessage(Base):
    __tablename__ = "outbox"
    __table_args__ = (
        UniqueConstraint(
            "destination", "order_id", "sequence", name="outbox_stream_sequence"
        ),
    )

    message_id: Mapped[UUID] = mapped_column(primary_key=True)
    order_id: Mapped[int]
    destination: Mapped[str]
    message_type: Mapped[str]
    sequence: Mapped[int]
    payload: Mapped[dict] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Product(Base):
    __tablename__ = "products"
    __table_args__ = (
        CheckConstraint("price_minor > 0", name="products_price_positive"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str]
    price_minor: Mapped[int] = mapped_column(BigInteger)


class Warehouse(Base):
    __tablename__ = "warehouses"
    __table_args__ = (
        CheckConstraint("latitude BETWEEN -90 AND 90", name="warehouses_valid_latitude"),
        CheckConstraint(
            "longitude BETWEEN -180 AND 180", name="warehouses_valid_longitude"
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    latitude: Mapped[float]
    longitude: Mapped[float]


class Stock(Base):
    __tablename__ = "stock"
    __table_args__ = (
        CheckConstraint("reserved >= 0", name="stock_reserved_nonnegative"),
        CheckConstraint("on_hand >= reserved", name="stock_on_hand_covers_reserved"),
    )

    product_id: Mapped[int] = mapped_column(ForeignKey("products.id"), primary_key=True)
    warehouse_id: Mapped[int] = mapped_column(
        ForeignKey("warehouses.id"), primary_key=True
    )
    on_hand: Mapped[int]
    reserved: Mapped[int] = mapped_column(server_default="0")


class Reservation(Base):
    __tablename__ = "reservation"

    order_id: Mapped[int] = mapped_column(primary_key=True)
    status: Mapped[str]
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ReservationItem(Base):
    __tablename__ = "reservation_items"
    __table_args__ = (
        CheckConstraint("quantity > 0", name="reservation_items_quantity_positive"),
        ForeignKeyConstraint(
            ["product_id", "warehouse_id"],
            ["stock.product_id", "stock.warehouse_id"],
            name="reservation_items_stock_fk",
        ),
    )

    order_id: Mapped[int] = mapped_column(
        ForeignKey("reservation.order_id"), primary_key=True
    )
    product_id: Mapped[int] = mapped_column(primary_key=True)
    warehouse_id: Mapped[int] = mapped_column(primary_key=True)
    quantity: Mapped[int]
