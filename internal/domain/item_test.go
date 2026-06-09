package domain

import (
	"testing"
)

func TestGeneratedItem_CanEdit(t *testing.T) {
	tests := []struct {
		name       string
		editsUsed  int
		editsLimit int
		want       bool
	}{
		{
			name:       "Can edit when used < limit",
			editsUsed:  0,
			editsLimit: 1,
			want:       true,
		},
		{
			name:       "Cannot edit when used == limit",
			editsUsed:  1,
			editsLimit: 1,
			want:       false,
		},
		{
			name:       "Cannot edit when used > limit",
			editsUsed:  2,
			editsLimit: 1,
			want:       false,
		},
		{
			name:       "Can edit with higher limit",
			editsUsed:  2,
			editsLimit: 5,
			want:       true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			i := &GeneratedItem{
				EditsUsed:  tt.editsUsed,
				EditsLimit: tt.editsLimit,
			}
			if got := i.CanEdit(); got != tt.want {
				t.Errorf("GeneratedItem.CanEdit() = %v, want %v", got, tt.want)
			}
		})
	}
}

