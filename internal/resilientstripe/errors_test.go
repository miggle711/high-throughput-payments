package resilientstripe

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/sony/gobreaker/v2"
	"github.com/stripe/stripe-go/v83"
)

var (
	errDecline   = &stripe.Error{Type: stripe.ErrorTypeCard, HTTPStatusCode: 402, Code: stripe.ErrorCodeCardDeclined}
	errBelowMin  = &stripe.Error{Type: stripe.ErrorTypeInvalidRequest, HTTPStatusCode: 400, Code: stripe.ErrorCodeAmountTooSmall}
	errBadKey    = &stripe.Error{Type: stripe.ErrorTypeInvalidRequest, HTTPStatusCode: 401}
	errForbidden = &stripe.Error{Type: stripe.ErrorTypeInvalidRequest, HTTPStatusCode: 403}
	errRateLimit = &stripe.Error{Type: stripe.ErrorTypeInvalidRequest, HTTPStatusCode: 429}
	errConflict  = &stripe.Error{Type: stripe.ErrorTypeIdempotency, HTTPStatusCode: 409}
	errServer    = &stripe.Error{Type: stripe.ErrorTypeAPI, HTTPStatusCode: 500}
)

func TestIsFinal(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		final    bool
		operator bool
	}{
		{"card decline", errDecline, true, false},
		{"invalid request", errBelowMin, true, false},
		{"wrapped decline", fmt.Errorf("stripeclient: %w", errDecline), true, false},
		{"bad api key", errBadKey, false, true},
		{"missing permission", errForbidden, false, true},
		{"rate limited", errRateLimit, false, false},
		{"concurrent request", errConflict, false, false},
		{"stripe 500", errServer, false, false},
		{"network error", errors.New("connection reset by peer"), false, false},
		{"timeout", context.DeadlineExceeded, false, false},
		{"circuit open", gobreaker.ErrOpenState, false, false},
	}
	for _, c := range cases {
		if got := IsFinal(c.err); got != c.final {
			t.Errorf("%s: IsFinal = %v, want %v", c.name, got, c.final)
		}
		if got := IsOperatorError(c.err); got != c.operator {
			t.Errorf("%s: IsOperatorError = %v, want %v", c.name, got, c.operator)
		}
	}
}

func TestCharge_DeclineIsNotRetried(t *testing.T) {
	withFastRetryDelays(t)
	fake := &fakeStripeClient{failUntilCall: 999, err: errDecline}

	_, err := New(fake).CreateAndConfirmPaymentIntent(context.Background(), 1000, "order-1")
	if !IsFinal(err) {
		t.Fatalf("err = %v, want a final error", err)
	}
	if got := fake.callCount(); got != 1 {
		t.Errorf("calls = %d, want 1", got)
	}
}

func TestCharge_DeclinesDoNotOpenBreaker(t *testing.T) {
	withShortBreakerTimeout(t, time.Hour)
	withFastRetryDelays(t)
	fake := &fakeStripeClient{failUntilCall: 999, err: errDecline}
	client := New(fake)

	for i := 0; i < 10; i++ {
		_, err := client.CreateAndConfirmPaymentIntent(context.Background(), 1000, "order-1")
		if errors.Is(err, gobreaker.ErrOpenState) {
			t.Fatalf("breaker opened after %d declines", i)
		}
	}
	if got := fake.callCount(); got != 10 {
		t.Errorf("calls = %d, want 10", got)
	}
}

func TestCharge_ServerErrorIsRetried(t *testing.T) {
	withShortBreakerTimeout(t, time.Hour)
	withFastRetryDelays(t)
	fake := &fakeStripeClient{failUntilCall: 999, err: errServer}

	_, err := New(fake).CreateAndConfirmPaymentIntent(context.Background(), 1000, "order-1")
	if IsFinal(err) {
		t.Fatalf("err = %v, want a retryable error", err)
	}
	if got := fake.callCount(); got != int64(len(retryDelays)) {
		t.Errorf("calls = %d, want %d", got, len(retryDelays))
	}
}
