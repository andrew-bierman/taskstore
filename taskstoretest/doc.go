// Package taskstoretest checks that a [taskstore.TaskStore] implementation
// follows the TaskStore contract. It is meant for authors of command adapters,
// [taskstore.BoardBackend] implementations, and TaskStores written in Go.
//
// Call [Run] from an ordinary test. For a command adapter speaking protocol v1:
//
//	func TestConformance(t *testing.T) {
//		dir := t.TempDir()
//		taskstoretest.Run(t, func(t *testing.T, actor string) taskstore.TaskStore {
//			store, err := taskstore.Open(taskstore.Config{
//				Adapter: taskstore.AdapterCommand,
//				Command: []string{"/abs/path/to/my-adapter"},
//				Path:    dir,
//				Actor:   actor,
//			})
//			if err != nil {
//				t.Fatal(err)
//			}
//			return store
//		})
//	}
//
// For a store that is shared in memory, such as
// github.com/andrew-bierman/taskstore/memstore:
//
//	func TestConformance(t *testing.T) {
//		store := memstore.New()
//		taskstoretest.Run(t, func(t *testing.T, actor string) taskstore.TaskStore {
//			return store.As(actor)
//		})
//	}
//
// The suite reads Capabilities first. It checks optional behavior only when the
// adapter advertises it, and otherwise expects [taskstore.ErrUnsupported].
//
// The suite creates tasks and does not delete them, so run it against a
// throwaway workspace rather than a tracker in use.
package taskstoretest
