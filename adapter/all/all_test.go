package all_test

import (
	"testing"

	"github.com/abcdlsj/ryn"
	_ "github.com/abcdlsj/ryn/adapter/all"
)

func TestAllBuiltInProvidersRegistered(t *testing.T) {
	for _, p := range ryn.KnownProviders() {
		f, ok := ryn.LookupAdapter(p)
		if !ok || f == nil {
			t.Fatalf("expected provider %q to be registered by adapter/all", p)
		}
		if f.Provider() != p {
			t.Fatalf("registered factory provider mismatch: got %q, want %q", f.Provider(), p)
		}
	}
}
