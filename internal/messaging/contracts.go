package messaging

import "github.com/google/uuid"

// Subjects. Every message type is published on the subject of the same name,
// so the subject is the type. Commands live under cmd.>, events under evt.>.
const (
	CmdReserveInventory = "cmd.inventory.reserve"
	CmdReleaseInventory = "cmd.inventory.release"
	CmdChargePayment    = "cmd.payment.charge"
	CmdRefundPayment    = "cmd.payment.refund"
	CmdScheduleShipment = "cmd.shipping.schedule"
	CmdCancelShipment   = "cmd.shipping.cancel"

	EvtOrderCreated      = "evt.order.created"
	EvtOrderCompleted    = "evt.order.completed"
	EvtOrderCancelled    = "evt.order.cancelled"
	EvtInventoryReserved = "evt.inventory.reserved"
	EvtInventoryRejected = "evt.inventory.rejected"
	EvtInventoryReleased = "evt.inventory.released"
	EvtPaymentSucceeded  = "evt.payment.succeeded"
	EvtPaymentFailed     = "evt.payment.failed"
	EvtPaymentRefunded   = "evt.payment.refunded"
	EvtShipmentScheduled = "evt.shipping.scheduled"
	EvtShipmentFailed    = "evt.shipping.failed"
	EvtShipmentCancelled = "evt.shipping.cancelled"
)

// OrderItem is one line of an order.
type OrderItem struct {
	SKU            string `json:"sku"`
	Quantity       int    `json:"quantity"`
	UnitPriceCents int64  `json:"unit_price_cents"`
}

// OrderCreated is published when an order is accepted.
type OrderCreated struct {
	CustomerID  string      `json:"customer_id"`
	TotalCents  int64       `json:"total_cents"`
	Currency    string      `json:"currency"`
	Items       []OrderItem `json:"items"`
	ShipCountry string      `json:"ship_country"`
}

// OrderFinished is the payload of order.completed and order.cancelled.
type OrderFinished struct {
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

// ReserveInventory asks inventory to hold stock for the order.
type ReserveInventory struct {
	Items []OrderItem `json:"items"`
}

// InventoryReserved confirms the reservation.
type InventoryReserved struct {
	Items []OrderItem `json:"items"`
}

// InventoryRejected means the stock could not be reserved.
type InventoryRejected struct {
	Reason string `json:"reason"`
	SKU    string `json:"sku,omitempty"`
}

// ReleaseInventory is the compensation for ReserveInventory.
type ReleaseInventory struct {
	Reason string `json:"reason"`
}

// InventoryReleased confirms the compensation. Released is false when there
// was nothing to release (the reservation never existed or was released).
type InventoryReleased struct {
	Released bool `json:"released"`
}

// ChargePayment asks payment to capture the order total.
type ChargePayment struct {
	CustomerID   string `json:"customer_id"`
	AmountCents  int64  `json:"amount_cents"`
	Currency     string `json:"currency"`
	PaymentToken string `json:"payment_token"`
}

// PaymentSucceeded confirms the capture.
type PaymentSucceeded struct {
	PaymentID   uuid.UUID `json:"payment_id"`
	GatewayRef  string    `json:"gateway_ref"`
	AmountCents int64     `json:"amount_cents"`
}

// PaymentFailed means the charge was declined (a business outcome, not an
// infrastructure error; those are retried).
type PaymentFailed struct {
	Reason string `json:"reason"`
}

// RefundPayment is the compensation for ChargePayment.
type RefundPayment struct {
	Reason string `json:"reason"`
}

// PaymentRefunded confirms the compensation. Refunded is false when there was
// no captured payment to refund.
type PaymentRefunded struct {
	Refunded    bool  `json:"refunded"`
	AmountCents int64 `json:"amount_cents"`
}

// ScheduleShipment asks shipping to book a carrier.
type ScheduleShipment struct {
	Country string      `json:"country"`
	Items   []OrderItem `json:"items"`
}

// ShipmentScheduled confirms the booking.
type ShipmentScheduled struct {
	ShipmentID     uuid.UUID `json:"shipment_id"`
	Carrier        string    `json:"carrier"`
	TrackingNumber string    `json:"tracking_number"`
}

// ShipmentFailed means no carrier could take the order.
type ShipmentFailed struct {
	Reason string `json:"reason"`
}

// CancelShipment is the compensation for ScheduleShipment, sent when the saga
// gives up on an order after asking shipping to book it.
type CancelShipment struct {
	Reason string `json:"reason"`
}

// ShipmentCancelled confirms the compensation. Cancelled is false when no
// booking existed; shipping then refuses any later booking for the order.
type ShipmentCancelled struct {
	Cancelled bool `json:"cancelled"`
}
