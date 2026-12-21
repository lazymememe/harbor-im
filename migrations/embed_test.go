package migrations

import (
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"testing"
)

func TestOrderedMatchesEmbeddedSQL(t *testing.T) {
	files, err := fs.Glob(Files, "*.sql")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(files, Ordered) {
		t.Fatalf("embedded SQL %v differs from ordered manifest %v", files, Ordered)
	}
	for i, file := range Ordered {
		if !strings.HasPrefix(file, fmt.Sprintf("%03d_", i+1)) {
			t.Fatalf("unexpected migration at version %d: %s", i+1, file)
		}
	}
}
