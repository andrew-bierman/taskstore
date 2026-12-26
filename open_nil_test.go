package taskstore

import "testing"

// A failed Open must return a true nil TaskStore, not an interface that wraps a
// nil adapter pointer: callers that test the store for nil would otherwise
// proceed and hit a nil dereference on first use.
func TestOpenErrorReturnsNilStore(t *testing.T) {
	for _, adapter := range []AdapterKind{
		AdapterBRSQLite, AdapterBDDolt, AdapterTK, AdapterCommand,
		AdapterBoard, AdapterOmnigent, AdapterGHProjects,
	} {
		t.Run(string(adapter), func(t *testing.T) {
			// A missing binary or required config makes every constructor fail.
			store, err := Open(Config{Adapter: adapter, Binary: "definitely-not-installed-binary-xyz"})
			if err == nil {
				t.Skipf("Open(%s) unexpectedly succeeded", adapter)
			}
			if store != nil {
				t.Fatalf("Open(%s) = (%#v, %v), want nil store on error", adapter, store, err)
			}
		})
	}
}
