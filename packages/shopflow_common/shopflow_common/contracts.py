"""Every versioned message that crosses a service boundary, by message type."""

from pydantic import BaseModel

from shopflow_common import commands, order_events, payment_events as pay, stock_events as stock

CONTRACTS: dict[str, type[BaseModel]] = {
    commands.RESERVE_STOCK: commands.ReserveStockPayload,
    stock.STOCK_RESERVED: stock.StockReservedPayload,
    stock.STOCK_REJECTED: stock.StockRejectedPayload,
    stock.CONFIRM_RESERVATION: stock.ConfirmReservationPayload,
    stock.STOCK_CONFIRMED: stock.StockConfirmedPayload,
    stock.STOCK_CONFIRMATION_REJECTED: stock.StockConfirmationRejectedPayload,
    stock.RELEASE_RESERVATION: stock.ReleaseReservationPayload,
    stock.STOCK_RELEASED: stock.StockReleasedPayload,
    stock.STOCK_RELEASE_REJECTED: stock.StockReleaseRejectedPayload,
    stock.RESTORE_RESERVATION: stock.RestoreReservationPayload,
    stock.STOCK_RESTORED: stock.StockRestoredPayload,
    stock.STOCK_RESTORE_REJECTED: stock.StockRestoreRejectedPayload,
    pay.PAYMENT_AUTHORIZE: commands.AuthorizePaymentPayload,
    pay.PAYMENT_AUTHORIZED: pay.PaymentAuthorizedPayload,
    pay.PAYMENT_AUTHORIZATION_FAILED: pay.PaymentAuthorizationFailedPayload,
    pay.PAYMENT_AUTHORIZATION_REJECTED: pay.PaymentAuthorizationRejectedPayload,
    pay.PAYMENT_CAPTURE: pay.CapturePaymentPayload,
    pay.PAYMENT_CAPTURED: pay.PaymentCapturedPayload,
    pay.PAYMENT_CAPTURE_REJECTED: pay.PaymentCaptureRejectedPayload,
    pay.PAYMENT_COMPENSATE_CAPTURE: pay.CompensateCapturePayload,
    pay.PAYMENT_VOID: pay.VoidPaymentPayload,
    pay.PAYMENT_VOIDED: pay.PaymentVoidedPayload,
    pay.PAYMENT_REFUND: pay.RefundPaymentPayload,
    pay.PAYMENT_REFUNDED: pay.PaymentRefundedPayload,
    pay.PAYMENT_REFUND_REJECTED: pay.PaymentRefundRejectedPayload,
    order_events.ORDER_CONFIRMED: order_events.OrderConfirmedPayload,
    order_events.ORDER_CANCELLED: order_events.OrderCancelledPayload,
}
