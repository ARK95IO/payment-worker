package payment

import (
	"fmt"

	stripe "github.com/stripe/stripe-go/v76"
	"github.com/stripe/stripe-go/v76/charge"
)

type ChargeResult struct {
	ID     string
	Status string
}

type StripeClient struct {
	secretKey string
}

func NewStripeClient(secretKey string) *StripeClient {
	stripe.Key = secretKey
	return &StripeClient{secretKey: secretKey}
}

func (s *StripeClient) CreateCharge(customerID string, amount float64, currency string) (*ChargeResult, error) {
	params := &stripe.ChargeParams{
		Amount:   stripe.Int64(int64(amount * 100)),
		Currency: stripe.String(currency),
		Description: stripe.String(fmt.Sprintf("Order payment for customer %s", customerID)),
	}
	params.SetIdempotencyKey(customerID)

	ch, err := charge.New(params)
	if err != nil {
		return nil, fmt.Errorf("stripe charge failed: %w", err)
	}

	return &ChargeResult{
		ID:     ch.ID,
		Status: string(ch.Status),
	}, nil
}
