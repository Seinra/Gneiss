package spanish_test

// Pines exactos del Snowball español vendoreado (S7): valores verificados
// por ejecución contra StemWord, nunca adivinados. Tokens ya en minúsculas
// (precondición de StemWord: plegar con unicode.ToLower, sin ASCII-fold).

import (
	"testing"

	spanish "github.com/Seinra/gneiss/v2/internal/stem/spanish"
)

func TestStemWordPins(t *testing.T) {
	tests := []struct {
		name string
		word string
		want string
	}{
		{"correr", "correr", "corr"},
		{"corriendo", "corriendo", "corr"},
		{"corre", "corre", "corr"},
		{"cancion-con-acento", "canción", "cancion"},
		{"canciones", "canciones", "cancion"},
		{"agresividad", "agresividad", "agres"},
		{"agresor-distinto", "agresor", "agresor"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := spanish.StemWord(tt.word); got != tt.want {
				t.Fatalf("StemWord(%q) = %q, want %q", tt.word, got, tt.want)
			}
		})
	}
	if spanish.StemWord("agresor") == spanish.StemWord("agresividad") {
		t.Fatalf("agresor (%q) must differ from agresividad stem (%q)",
			spanish.StemWord("agresor"), spanish.StemWord("agresividad"))
	}
}
