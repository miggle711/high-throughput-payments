package resilientstripe

import (
	"errors"
	"net/http"

	"github.com/stripe/stripe-go/v83"
)

// IsFinal reports whether err is Stripe's definite answer for this request,
// so retrying cannot change it: a card decline, or a request Stripe rejects
// as invalid for this order. Everything else is unknown or temporary:
// network errors, timeouts, 5xx, rate limits, and 401 or 403, which mean our
// own credentials or permissions are wrong.
func IsFinal(err error) bool {
	var se *stripe.Error
	if !errors.As(err, &se) {
		return false
	}
	switch se.HTTPStatusCode {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusConflict, http.StatusTooManyRequests:
		return false
	}
	return se.Type == stripe.ErrorTypeCard || se.Type == stripe.ErrorTypeInvalidRequest
}

// IsOperatorError reports whether err needs a human to fix our Stripe
// configuration, such as a wrong or revoked API key.
func IsOperatorError(err error) bool {
	var se *stripe.Error
	return errors.As(err, &se) && (se.HTTPStatusCode == http.StatusUnauthorized || se.HTTPStatusCode == http.StatusForbidden)
}
