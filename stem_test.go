package gneiss

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStemSpanishPins(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"corriendo", "corr"},
		{"canciones", "cancion"},
		{"canci\u00f3n", "cancion"},
		{"agresividad", "agres"},
		{"CANCIONES", "cancion"},
		{"", ""},
	} {
		t.Run(tc.in, func(t *testing.T) {
			require.Equal(t, tc.want, StemSpanish(tc.in))
		})
	}
}
