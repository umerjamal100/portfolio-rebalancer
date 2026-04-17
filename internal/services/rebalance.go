// Package services contains the pure business logic used by the API
// handlers and the Kafka consumer. Functions here have no I/O and are safe
// to unit-test without any infrastructure.
package services

import (
	"fmt"
	"math"
	"sort"
	"time"

	"portfolio-rebalancer/internal/models"
)

// rebalanceEpsilon is the smallest drift we bother to emit a transaction for.
// Anything smaller is treated as floating-point noise.
const rebalanceEpsilon = 1e-9

// CalculateRebalance returns the ordered list of BUY/SELL transactions needed
// to move `current` back to `original`. Both maps are expressed in percent.
//
// For each asset present in either map:
//   - delta =  current - original
//   - delta >  eps  -> over-allocated, SELL delta%
//   - delta < -eps  -> under-allocated, BUY -delta%
//   - |delta| <= eps -> no-op
//
// Assets are emitted in lexicographic order so output is deterministic and
// easy to assert on.
func CalculateRebalance(userID, requestID string, original, current map[string]float64) []models.RebalanceTransaction {
	assets := unionKeys(original, current)
	sort.Strings(assets)

	now := time.Now().UTC()
	out := make([]models.RebalanceTransaction, 0, len(assets))

	for _, asset := range assets {
		delta := current[asset] - original[asset]
		if math.Abs(delta) <= rebalanceEpsilon {
			continue
		}

		tx := models.RebalanceTransaction{
			UserID:    userID,
			RequestID: requestID,
			Asset:     asset,
			CreatedAt: now,
		}

		if delta > 0 {
			tx.Action = models.ActionSell
			tx.RebalancePercent = delta
		} else {
			tx.Action = models.ActionBuy
			tx.RebalancePercent = -delta
		}

		// Deterministic, human-readable doc ID. Combined with RequestID it
		// makes ES upserts idempotent across Kafka redeliveries.
		tx.ID = fmt.Sprintf("%s:%s:%s:%s", userID, requestID, asset, tx.Action)
		out = append(out, tx)
	}

	return out
}

func unionKeys(a, b map[string]float64) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	for k := range a {
		seen[k] = struct{}{}
	}
	for k := range b {
		seen[k] = struct{}{}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	return keys
}
