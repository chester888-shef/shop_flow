from datetime import datetime

from shopflow_common.inbox import InboxFields, OutboxFields
from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base


class InboxMessage(InboxFields, Base):
    __tablename__ = "inbox"


class OutboxMessage(OutboxFields, Base):
    __tablename__ = "outbox"
    __table_args__ = (
        Index(
            "outbox_stream_sequence", "destination", "order_id", "sequence", unique=True,
            postgresql_where=text("destination = 'orders'"),
        ),
    )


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
    __table_args__ = (
        Index("ix_reservation_active_expiry", "expires_at", "order_id",
              postgresql_where=text("status = 'ACTIVE'")),
    )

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
