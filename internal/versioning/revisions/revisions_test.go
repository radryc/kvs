package revisions

import (
	"strings"
	"sync"
	"testing"
)

func TestIDConstructorsUseExpectedPrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		prefix string
		newID  func() string
	}{
		{name: "version", prefix: "ver", newID: NewVersionID},
		{name: "batch revision", prefix: "batch", newID: NewBatchRevisionID},
		{name: "correlation", prefix: "corr", newID: NewCorrelationID},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			id := tt.newID()
			if !strings.HasPrefix(id, tt.prefix+"_") {
				t.Fatalf("id %q does not start with %q", id, tt.prefix+"_")
			}
			if strings.Count(id, "_") < 1 {
				t.Fatalf("id %q is missing separator", id)
			}
		})
	}
}

func TestIDsAreUnique(t *testing.T) {
	t.Parallel()

	const n = 500
	seen := make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		id := NewVersionID()
		if _, ok := seen[id]; ok {
			t.Fatalf("duplicate id generated: %q", id)
		}
		seen[id] = struct{}{}
	}
}

func TestIDConstructorsAreSafeForConcurrentUse(t *testing.T) {
	t.Parallel()

	const goroutines = 8
	const perGoroutine = 100
	var wg sync.WaitGroup
	ids := make(chan string, goroutines*perGoroutine)
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perGoroutine; j++ {
				ids <- NewBatchRevisionID()
			}
		}()
	}
	wg.Wait()
	close(ids)

	seen := make(map[string]struct{}, goroutines*perGoroutine)
	for id := range ids {
		if !strings.HasPrefix(id, "batch_") {
			t.Fatalf("unexpected id prefix: %q", id)
		}
		if _, ok := seen[id]; ok {
			t.Fatalf("duplicate id generated: %q", id)
		}
		seen[id] = struct{}{}
	}
	if len(seen) != goroutines*perGoroutine {
		t.Fatalf("expected %d ids, got %d", goroutines*perGoroutine, len(seen))
	}
}
