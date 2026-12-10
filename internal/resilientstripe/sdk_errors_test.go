package resilientstripe

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stripe/stripe-go/v83"

	"github.com/mvar0010/high-throughput-payments/internal/stripeclient"
)

// The SDK, not the test, builds these errors: a fake server returns Stripe's
// error bodies and stripeclient parses them, so the classifier sees the
// same error shape a real Stripe response produces.
func TestIsFinal_ErrorsFromTheSDK(t *testing.T) {
	cases := []struct {
		name     string
		status   int
		body     string
		final    bool
		operator bool
	}{
		{"card decline", 402, `{"error":{"type":"card_error","code":"card_declined","decline_code":"generic_decline","message":"Your card was declined."}}`, true, false},
		{"amount too small", 400, `{"error":{"type":"invalid_request_error","code":"amount_too_small","message":"Amount must be at least $0.50 usd"}}`, true, false},
		{"bad api key", 401, `{"error":{"type":"invalid_request_error","message":"Invalid API Key provided"}}`, false, true},
		{"rate limited", 429, `{"error":{"type":"invalid_request_error","code":"rate_limit","message":"Too many requests"}}`, false, false},
		{"stripe 500", 500, `{"error":{"type":"api_error","message":"Something went wrong"}}`, false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(c.status)
				w.Write([]byte(c.body))
			}))
			defer srv.Close()
			stripe.SetBackend(stripe.APIBackend, stripe.GetBackendWithConfig(stripe.APIBackend, &stripe.BackendConfig{
				URL:               stripe.String(srv.URL),
				MaxNetworkRetries: stripe.Int64(0),
				LeveledLogger:     &stripe.LeveledLogger{Level: stripe.LevelNull},
			}))
			t.Cleanup(func() { stripe.SetBackend(stripe.APIBackend, nil) })

			_, err := stripeclient.New("sk_test_fake").CreateAndConfirmPaymentIntent(context.Background(), 1000, "order-1")
			if err == nil {
				t.Fatal("want an error from the fake server")
			}
			if got := IsFinal(err); got != c.final {
				t.Errorf("IsFinal = %v, want %v (err %T: %v)", got, c.final, err, err)
			}
			if got := IsOperatorError(err); got != c.operator {
				t.Errorf("IsOperatorError = %v, want %v", got, c.operator)
			}
		})
	}
}
