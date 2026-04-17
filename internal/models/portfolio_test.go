package models

import (
	"strings"
	"testing"
)

func TestPortfolio_Validate(t *testing.T) {
	tests := []struct {
		name    string
		p       Portfolio
		wantErr string // substring match, empty = expect success
	}{
		{
			name: "happy path",
			p:    Portfolio{UserID: "1", Allocation: map[string]float64{"stocks": 60, "bonds": 40}},
		},
		{
			name:    "missing user_id",
			p:       Portfolio{Allocation: map[string]float64{"stocks": 100}},
			wantErr: "user_id",
		},
		{
			name:    "empty allocation",
			p:       Portfolio{UserID: "1", Allocation: map[string]float64{}},
			wantErr: "empty",
		},
		{
			name:    "nil allocation",
			p:       Portfolio{UserID: "1"},
			wantErr: "empty",
		},
		{
			name:    "sum under 100",
			p:       Portfolio{UserID: "1", Allocation: map[string]float64{"stocks": 50, "bonds": 30}},
			wantErr: "sum to 100",
		},
		{
			name:    "sum over 100",
			p:       Portfolio{UserID: "1", Allocation: map[string]float64{"stocks": 60, "bonds": 50}},
			wantErr: "sum to 100",
		},
		{
			name:    "negative percent",
			p:       Portfolio{UserID: "1", Allocation: map[string]float64{"stocks": 110, "bonds": -10}},
			wantErr: "non-negative",
		},
		{
			name:    "empty asset name",
			p:       Portfolio{UserID: "1", Allocation: map[string]float64{"": 100}},
			wantErr: "empty asset name",
		},
		{
			name: "sum within tolerance",
			p:    Portfolio{UserID: "1", Allocation: map[string]float64{"a": 33.333333, "b": 33.333333, "c": 33.333334}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.p.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error %q does not contain %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestUpdatedPortfolio_Validate(t *testing.T) {
	cases := []struct {
		name    string
		u       UpdatedPortfolio
		wantErr string
	}{
		{
			name: "happy",
			u:    UpdatedPortfolio{UserID: "1", NewAllocation: map[string]float64{"stocks": 70, "bonds": 30}},
		},
		{
			name:    "missing user",
			u:       UpdatedPortfolio{NewAllocation: map[string]float64{"stocks": 100}},
			wantErr: "user_id",
		},
		{
			name:    "bad sum",
			u:       UpdatedPortfolio{UserID: "1", NewAllocation: map[string]float64{"stocks": 80}},
			wantErr: "sum to 100",
		},
		{
			name:    "rejects NaN",
			u:       UpdatedPortfolio{UserID: "1", NewAllocation: map[string]float64{"stocks": nan()}},
			wantErr: "finite",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.u.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("got %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

// nan returns a NaN without importing math in the test file header.
func nan() float64 {
	var z float64
	return z / z
}
