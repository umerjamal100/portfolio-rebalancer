package models

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// allocationSumTolerance is the floating-point slack allowed when validating
// that an allocation map sums to 100 percent.
const allocationSumTolerance = 1e-6

// Action is the type of transaction emitted by the rebalance engine.
type Action string

const (
	ActionBuy  Action = "BUY"
	ActionSell Action = "SELL"
)

// Portfolio represents a user's target and current allocation. OriginalAllocation
// is the immutable target used by the rebalance engine to compute drift.
type Portfolio struct {
	UserID             string             `json:"user_id"`
	Allocation         map[string]float64 `json:"allocation"`
	OriginalAllocation map[string]float64 `json:"original_allocation,omitempty"`
	CreatedAt          time.Time          `json:"created_at,omitempty"`
	UpdatedAt          time.Time          `json:"updated_at,omitempty"`
}

// Validate checks that a portfolio request is well-formed.
func (p *Portfolio) Validate() error {
	if p.UserID == "" {
		return errors.New("user_id is required")
	}
	return validateAllocation("allocation", p.Allocation)
}

// UpdatedPortfolio is the request body for /rebalance.
type UpdatedPortfolio struct {
	UserID        string             `json:"user_id"`
	NewAllocation map[string]float64 `json:"new_allocation"`
}

// Validate checks that an updated portfolio request is well-formed.
func (u *UpdatedPortfolio) Validate() error {
	if u.UserID == "" {
		return errors.New("user_id is required")
	}
	return validateAllocation("new_allocation", u.NewAllocation)
}

// RebalanceRequest is the Kafka wire-format for a rebalance job. The RequestID
// makes consumer-side processing idempotent across retries and redeliveries.
type RebalanceRequest struct {
	RequestID     string             `json:"request_id"`
	UserID        string             `json:"user_id"`
	NewAllocation map[string]float64 `json:"new_allocation"`
	EnqueuedAt    time.Time          `json:"enqueued_at"`
}

// RebalanceTransaction is a single BUY/SELL instruction produced when a
// drifted portfolio is rebalanced back to its target allocation.
type RebalanceTransaction struct {
	ID               string    `json:"id"`
	UserID           string    `json:"user_id"`
	RequestID        string    `json:"request_id,omitempty"`
	Action           Action    `json:"action"`
	Asset            string    `json:"asset"`
	RebalancePercent float64   `json:"rebalance_percent"`
	CreatedAt        time.Time `json:"created_at"`
}

func validateAllocation(field string, alloc map[string]float64) error {
	if len(alloc) == 0 {
		return fmt.Errorf("%s must not be empty", field)
	}
	var sum float64
	for asset, pct := range alloc {
		if asset == "" {
			return fmt.Errorf("%s contains an empty asset name", field)
		}
		if math.IsNaN(pct) || math.IsInf(pct, 0) {
			return fmt.Errorf("%s[%s] is not a finite number", field, asset)
		}
		if pct < 0 {
			return fmt.Errorf("%s[%s] must be non-negative, got %v", field, asset, pct)
		}
		sum += pct
	}
	if math.Abs(sum-100) > allocationSumTolerance {
		return fmt.Errorf("%s must sum to 100, got %v", field, sum)
	}
	return nil
}
