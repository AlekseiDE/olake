package waljs

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestWALStateIsEmpty(t *testing.T) {
	testCases := []struct {
		name  string
		state *WALState
		want  bool
	}{
		{
			name:  "no state is empty",
			state: nil,
			want:  true,
		},
		{
			name:  "a state without a position is empty",
			state: &WALState{},
			want:  true,
		},
		{
			name:  "a state with a position is not empty",
			state: &WALState{LSN: "0/16B3748"},
			want:  false,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.state.IsEmpty())
		})
	}
}
