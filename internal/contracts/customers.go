package contracts

import "github.com/google/uuid"

const (
	TopicCustomersEvents = "customers.events"

	TypeCustomerErased         = "customer.erased"
	TypeCustomerErasureApplied = "customer.erasure_applied"
)

// CustomerErased asks every service holding customer data of these payments to delete it. It
// names payments, not the customer: the event itself carries nothing personal.
type CustomerErased struct {
	ErasureID  uuid.UUID   `json:"erasure_id"`
	MerchantID string      `json:"merchant_id"`
	PaymentIDs []uuid.UUID `json:"payment_ids"`
}

// CustomerErasureApplied: Service deleted what it held of the erasure's payments.
type CustomerErasureApplied struct {
	ErasureID  uuid.UUID `json:"erasure_id"`
	MerchantID string    `json:"merchant_id"`
	Service    string    `json:"service"`
	Decisions  int       `json:"decisions"`
}
