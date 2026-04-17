package services

import (
	"testing"

	"portfolio-rebalancer/internal/models"
)

type expectedTx struct {
	action  models.Action
	asset   string
	percent float64
}

func TestCalculateRebalance(t *testing.T) {
	tests := []struct {
		name     string
		original map[string]float64
		current  map[string]float64
		want     []expectedTx
	}{
		{
			name:     "README example: sell stocks, buy bonds",
			original: map[string]float64{"stocks": 60, "bonds": 30, "gold": 10},
			current:  map[string]float64{"stocks": 70, "bonds": 20, "gold": 10},
			want: []expectedTx{
				{models.ActionBuy, "bonds", 10},
				{models.ActionSell, "stocks", 10},
			},
		},
		{
			name:     "no drift produces no transactions",
			original: map[string]float64{"stocks": 60, "bonds": 40},
			current:  map[string]float64{"stocks": 60, "bonds": 40},
			want:     nil,
		},
		{
			name:     "new asset introduced by market is sold off",
			original: map[string]float64{"stocks": 100},
			current:  map[string]float64{"stocks": 80, "crypto": 20},
			want: []expectedTx{
				// crypto isn't in target (original=0), we hold 20% -> SELL 20
				{models.ActionSell, "crypto", 20},
				// stocks: current 80 - original 100 = -20 -> BUY 20
				{models.ActionBuy, "stocks", 20},
			},
		},
		{
			name:     "asset fully drifted away (zero current)",
			original: map[string]float64{"stocks": 50, "bonds": 50},
			current:  map[string]float64{"stocks": 100, "bonds": 0},
			want: []expectedTx{
				{models.ActionBuy, "bonds", 50},
				{models.ActionSell, "stocks", 50},
			},
		},
		{
			name:     "drift within epsilon is ignored",
			original: map[string]float64{"stocks": 50, "bonds": 50},
			current:  map[string]float64{"stocks": 50 + 1e-12, "bonds": 50 - 1e-12},
			want:     nil,
		},
		{
			name:     "deterministic alphabetical output",
			original: map[string]float64{"a": 25, "b": 25, "c": 25, "d": 25},
			current:  map[string]float64{"a": 40, "b": 10, "c": 30, "d": 20},
			want: []expectedTx{
				{models.ActionSell, "a", 15},
				{models.ActionBuy, "b", 15},
				{models.ActionSell, "c", 5},
				{models.ActionBuy, "d", 5},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := CalculateRebalance("u1", "req-1", tc.original, tc.current)
			if len(got) != len(tc.want) {
				t.Fatalf("len(got)=%d want %d; got=%+v", len(got), len(tc.want), got)
			}
			for i, w := range tc.want {
				if got[i].Action != w.action || got[i].Asset != w.asset {
					t.Errorf("tx[%d] = %s %s, want %s %s",
						i, got[i].Action, got[i].Asset, w.action, w.asset)
				}
				if diff := got[i].RebalancePercent - w.percent; diff > 1e-9 || diff < -1e-9 {
					t.Errorf("tx[%d] percent = %v, want %v", i, got[i].RebalancePercent, w.percent)
				}
				if got[i].UserID != "u1" || got[i].RequestID != "req-1" {
					t.Errorf("tx[%d] missing user/request id: %+v", i, got[i])
				}
				if got[i].ID == "" {
					t.Errorf("tx[%d] missing deterministic ID", i)
				}
				if got[i].CreatedAt.IsZero() {
					t.Errorf("tx[%d] missing CreatedAt", i)
				}
			}
		})
	}
}

func TestCalculateRebalance_SumsToZero(t *testing.T) {
	// For valid allocations that each sum to 100, the sum of all deltas must
	// cancel out: total BUY% == total SELL%.
	original := map[string]float64{"stocks": 60, "bonds": 30, "gold": 10}
	current := map[string]float64{"stocks": 45, "bonds": 35, "gold": 20}

	txs := CalculateRebalance("u1", "r1", original, current)

	var buys, sells float64
	for _, tx := range txs {
		switch tx.Action {
		case models.ActionBuy:
			buys += tx.RebalancePercent
		case models.ActionSell:
			sells += tx.RebalancePercent
		}
	}
	if diff := buys - sells; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("buys (%v) and sells (%v) should cancel", buys, sells)
	}
}
