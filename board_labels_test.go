package taskstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"testing"
)

// wireLabelsFor returns a copy of the board label keys stored for id, so tests
// can assert what the adapter actually wrote to the board.
func wireLabelsFor(t *testing.T, mem *memBoardBackend, id string) map[string]string {
	t.Helper()
	mem.mu.Lock()
	defer mem.mu.Unlock()
	th, ok := mem.tasks[id]
	if !ok {
		t.Fatalf("task %s missing from board backend", id)
	}
	out := make(map[string]string, len(th.root.Labels))
	for k, v := range th.root.Labels {
		out[k] = v
	}
	return out
}

// spawnProbeBoardBackend records every backend call so tests can prove an
// invalid configuration never reaches the board.
type spawnProbeBoardBackend struct {
	BoardBackend
	calls int
}

func (s *spawnProbeBoardBackend) probe() {
	s.calls++
}

func (s *spawnProbeBoardBackend) Discovery(ctx context.Context) (BoardDiscovery, error) {
	s.probe()
	return s.BoardBackend.Discovery(ctx)
}

func (s *spawnProbeBoardBackend) Me(ctx context.Context) (BoardMe, error) {
	s.probe()
	return s.BoardBackend.Me(ctx)
}

func (s *spawnProbeBoardBackend) CreateTask(ctx context.Context, req BoardCreateTaskRequest) (BoardCreateTaskResponse, error) {
	s.probe()
	return s.BoardBackend.CreateTask(ctx, req)
}

func (s *spawnProbeBoardBackend) ListTasks(ctx context.Context, query BoardTasksQuery) (BoardTasksPage, error) {
	s.probe()
	return s.BoardBackend.ListTasks(ctx, query)
}

func (s *spawnProbeBoardBackend) GetThread(ctx context.Context, id string, query BoardThreadQuery) (BoardThread, error) {
	s.probe()
	return s.BoardBackend.GetThread(ctx, id, query)
}

func (s *spawnProbeBoardBackend) UpdateLabels(ctx context.Context, id string, req BoardLabelRequest) error {
	s.probe()
	return s.BoardBackend.UpdateLabels(ctx, id, req)
}

func newBoardWithPrefixes(t *testing.T, mem *memBoardBackend, labelPrefix, metadataPrefix string) *Board {
	t.Helper()
	store, err := NewBoardWithBackend(mem.forActor("worker"), Config{
		Actor: "worker",
		Board: &BoardConfig{
			Channel:        "tasks",
			LabelPrefix:    labelPrefix,
			MetadataPrefix: metadataPrefix,
		},
	})
	if err != nil {
		t.Fatalf("NewBoardWithBackend(prefixes %q/%q): %v", labelPrefix, metadataPrefix, err)
	}
	return store
}

func TestBoardConfigurableLabelNamespacesRoundTrip(t *testing.T) {
	const (
		labelPrefix = "ts.tag."
		metaPrefix  = "ts.meta."
	)
	ctx := context.Background()
	mem := newMemBoardBackend()
	store := newBoardWithPrefixes(t, mem, labelPrefix, metaPrefix)

	priority := 2
	created, err := store.Create(ctx, CreateInput{
		Title:    "Namespaced task",
		Type:     "bug",
		Priority: &priority,
		Labels:   []string{"P0", "step=fix", "key="},
		Metadata: map[string]string{"env": "prod"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Bare tags and metadata round-trip through the configured namespaces.
	assertNamespacedTask(t, created, labelPrefix, metaPrefix)

	wire := wireLabelsFor(t, mem, created.ID)
	assertWireNamespaces(t, wire, labelPrefix, metaPrefix)

	fetched, err := store.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	assertNamespacedTask(t, fetched, labelPrefix, metaPrefix)

	listed, err := store.List(ctx, ListQuery{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(listed) != 1 {
		t.Fatalf("List returned %d tasks, want 1", len(listed))
	}
	assertNamespacedTask(t, listed[0], labelPrefix, metaPrefix)

	// AddLabel/RemoveLabel and SetMetadata/GetMetadata use the configured
	// namespaces too.
	if err := store.AddLabel(ctx, created.ID, "triage"); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	if err := store.SetMetadata(ctx, created.ID, "owner", "worker"); err != nil {
		t.Fatalf("SetMetadata: %v", err)
	}
	wire = wireLabelsFor(t, mem, created.ID)
	if !hasWireKeyWithPrefix(wire, labelPrefix, "triage") {
		t.Fatalf("AddLabel did not write under %q: %v", labelPrefix, wire)
	}
	if wire[metaPrefix+"owner"] != "worker" {
		t.Fatalf("SetMetadata did not write %q: %v", metaPrefix+"owner", wire)
	}

	afterWrites, err := store.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get after writes: %v", err)
	}
	if !slices.Contains(afterWrites.Labels, "triage") || afterWrites.Metadata["owner"] != "worker" {
		t.Fatalf("after AddLabel/SetMetadata = %+v", afterWrites)
	}
	if val, err := store.GetMetadata(ctx, created.ID, "owner"); err != nil || val != "worker" {
		t.Fatalf("GetMetadata(owner) = (%q, %v), want (\"worker\", nil)", val, err)
	}

	if err := store.RemoveLabel(ctx, created.ID, "triage"); err != nil {
		t.Fatalf("RemoveLabel: %v", err)
	}
	if wire = wireLabelsFor(t, mem, created.ID); hasWireKeyWithPrefix(wire, labelPrefix, "triage") {
		t.Fatalf("RemoveLabel left a %q key behind: %v", labelPrefix, wire)
	}
}

func assertNamespacedTask(t *testing.T, got Task, labelPrefix, metaPrefix string) {
	t.Helper()
	if !slices.Contains(got.Labels, "P0") || !slices.Contains(got.Labels, "step=fix") || !slices.Contains(got.Labels, "key=") {
		t.Fatalf("bare tags missing from Task.Labels: %v", got.Labels)
	}
	if got.Metadata["env"] != "prod" {
		t.Fatalf("Task.Metadata = %v, want env=prod", got.Metadata)
	}
	if got.Type != "bug" || got.Priority != 2 {
		t.Fatalf("reserved taskstore.* keys not decoded: type=%q priority=%d", got.Type, got.Priority)
	}
	if labelPrefix == boardLabelPrefix || metaPrefix == boardMetaPrefix {
		t.Fatalf("test must use custom prefixes, got %q/%q", labelPrefix, metaPrefix)
	}
	for _, l := range got.Labels {
		if strings.HasPrefix(l, boardLabelPrefix) || strings.HasPrefix(l, boardMetaPrefix) {
			t.Fatalf("default namespace key leaked into Task.Labels: %q", l)
		}
	}
}

func assertWireNamespaces(t *testing.T, wire map[string]string, labelPrefix, metaPrefix string) {
	t.Helper()
	if !hasWireKeyWithPrefix(wire, labelPrefix, "P0") {
		t.Fatalf("no bare-tag key under %q: %v", labelPrefix, wire)
	}
	if !hasWireKeyWithPrefix(wire, labelPrefix, "key=") {
		t.Fatalf("no empty-value tag key under %q: %v", labelPrefix, wire)
	}
	if wire[metaPrefix+"env"] != "prod" {
		t.Fatalf("no metadata key %q: %v", metaPrefix+"env", wire)
	}
	if wire[boardPriorityLabelKey] != "2" || wire[boardTypeLabelKey] != "bug" {
		t.Fatalf("reserved taskstore.* keys changed: %v", wire)
	}
	// Native key=value labels stay native.
	if wire["step"] != "fix" {
		t.Fatalf("native key=value label not stored natively: %v", wire)
	}
	for k := range wire {
		if k == boardLabelPrefix+"p0" || k == boardMetaPrefix+"env" {
			t.Fatalf("default namespace key written while custom prefixes configured: %v", wire)
		}
	}
}

// hasWireKeyWithPrefix reports whether wire holds a key under prefix whose
// value equals value.
func hasWireKeyWithPrefix(wire map[string]string, prefix, value string) bool {
	for k, v := range wire {
		if strings.HasPrefix(k, prefix) && v == value {
			return true
		}
	}
	return false
}

func TestBoardConfigurableLabelNamespacesDoNotLeak(t *testing.T) {
	const (
		labelPrefix = "ts.tag."
		metaPrefix  = "ts.meta."
	)
	ctx := context.Background()
	mem := newMemBoardBackend()
	store := newBoardWithPrefixes(t, mem, labelPrefix, metaPrefix)

	created, err := store.Create(ctx, CreateInput{Title: "Leak check"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Write wire labels directly so the adapter cannot sanitize them away.
	if err := mem.forActor("worker").UpdateLabels(ctx, created.ID, BoardLabelRequest{
		Set: map[string]string{
			metaPrefix + "from_meta":      "meta-value",
			labelPrefix + "from_label":    "label-value",
			boardPriorityLabelKey:         "3",
			boardLabelPrefix + "legacy":   "legacy-tag",
			boardMetaPrefix + "legacy_md": "legacy-meta",
		},
	}); err != nil {
		t.Fatalf("UpdateLabels: %v", err)
	}

	got, err := store.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	// A key in the metadata namespace decodes as metadata, never as a tag.
	if got.Metadata["from_meta"] != "meta-value" {
		t.Fatalf("metadata namespace key not decoded as metadata: %+v", got.Metadata)
	}
	if slices.Contains(got.Labels, "meta-value") {
		t.Fatalf("metadata namespace key leaked into Task.Labels: %v", got.Labels)
	}

	// A key in the label namespace decodes as a tag, never as metadata.
	if !slices.Contains(got.Labels, "label-value") {
		t.Fatalf("label namespace key not decoded as a tag: %v", got.Labels)
	}
	if _, ok := got.Metadata["from_label"]; ok {
		t.Fatalf("label namespace key leaked into Task.Metadata: %+v", got.Metadata)
	}

	// Reserved taskstore.* keys decode into fields, never into labels/metadata.
	if got.Priority != 3 {
		t.Fatalf("reserved priority key not decoded: %d", got.Priority)
	}
	for _, l := range got.Labels {
		if strings.HasPrefix(l, boardReservedAdapterPrefix) {
			t.Fatalf("reserved taskstore.* key leaked into Task.Labels: %q", l)
		}
	}
	for k := range got.Metadata {
		if strings.HasPrefix(k, boardReservedAdapterPrefix) {
			t.Fatalf("reserved taskstore.* key leaked into Task.Metadata: %q", k)
		}
	}

	// Unconfigured (default) namespaces are foreign: they must not decode as
	// bare tags or metadata, and surface only as plain board labels.
	if slices.Contains(got.Labels, "legacy-tag") {
		t.Fatalf("default label namespace decoded as a bare tag: %v", got.Labels)
	}
	if _, ok := got.Metadata["legacy_md"]; ok {
		t.Fatalf("default metadata namespace decoded as metadata: %+v", got.Metadata)
	}
	if !slices.Contains(got.Labels, boardLabelPrefix+"legacy=legacy-tag") ||
		!slices.Contains(got.Labels, boardMetaPrefix+"legacy_md=legacy-meta") {
		t.Fatalf("foreign namespaces did not surface as plain board labels: %v", got.Labels)
	}
}

func TestBoardConfigurableLabelNamespacesRejectCrossNamespaceKeys(t *testing.T) {
	ctx := context.Background()

	t.Run("metadata_key_colliding_with_label_namespace", func(t *testing.T) {
		mem := newMemBoardBackend()
		store := newBoardWithPrefixes(t, mem, "ts.tag.", "ts.")
		created, err := store.Create(ctx, CreateInput{Title: "Collision"})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if err := store.SetMetadata(ctx, created.ID, "tag.x", "v"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("SetMetadata colliding with label namespace = %v, want ErrInvalidConfig", err)
		}
		if _, err := store.GetMetadata(ctx, created.ID, "tag.x"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("GetMetadata colliding with label namespace = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("label_colliding_with_metadata_namespace", func(t *testing.T) {
		mem := newMemBoardBackend()
		store := newBoardWithPrefixes(t, mem, "ts.", "ts.meta.")
		created, err := store.Create(ctx, CreateInput{Title: "Collision"})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if err := store.AddLabel(ctx, created.ID, "meta.x"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("AddLabel colliding with metadata namespace = %v, want ErrInvalidConfig", err)
		}
		if _, err := store.Create(ctx, CreateInput{Title: "Collision 2", Labels: []string{"meta.y"}}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Create with colliding label = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("reserved_key_check_uses_configured_prefixes", func(t *testing.T) {
		mem := newMemBoardBackend()
		store := newBoardWithPrefixes(t, mem, "ts.tag.", "ts.meta.")
		ns := store.ns()
		for _, key := range []string{"ts.tag.foo", "ts.meta.foo", "board.x", boardPriorityLabelKey, boardTypeLabelKey, boardDeferLabelKey} {
			if !ns.isReserved(key) {
				t.Fatalf("configured namespace key %q not treated as reserved", key)
			}
		}
		for _, key := range []string{boardLabelPrefix + "foo", boardMetaPrefix + "foo", "step"} {
			if ns.isReserved(key) {
				t.Fatalf("key %q still treated as reserved while custom prefixes are configured", key)
			}
		}
		// Native key=value labels outside the configured namespaces stay native.
		k, v, err := ns.encodeLabel("ts.other=1")
		if err != nil || k != "ts.other" || v != "1" {
			t.Fatalf("native key=value label = (%q, %q, %v), want (\"ts.other\", \"1\", nil)", k, v, err)
		}
	})
}

func TestBoardConfigurableLabelNamespacesValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  BoardConfig
	}{
		{"label_prefix_whitespace_only", BoardConfig{LabelPrefix: "   "}},
		{"metadata_prefix_whitespace_only", BoardConfig{MetadataPrefix: "\t"}},
		{"label_prefix_contains_space", BoardConfig{LabelPrefix: "ts tag."}},
		{"metadata_prefix_contains_space", BoardConfig{MetadataPrefix: "ts meta."}},
		{"label_prefix_contains_control", BoardConfig{LabelPrefix: "ts\x00tag."}},
		{"metadata_prefix_contains_control", BoardConfig{MetadataPrefix: "ts\x7fmeta."}},
		{"label_prefix_contains_equals", BoardConfig{LabelPrefix: "ts=tag."}},
		{"metadata_prefix_contains_equals", BoardConfig{MetadataPrefix: "ts=meta."}},
		{"label_prefix_reserved_taskstore", BoardConfig{LabelPrefix: "taskstore.tag."}},
		{"metadata_prefix_reserved_taskstore", BoardConfig{MetadataPrefix: "taskstore.meta."}},
		{"prefixes_equal", BoardConfig{LabelPrefix: "ts.", MetadataPrefix: "ts."}},
		{"label_prefix_equals_default_metadata_prefix", BoardConfig{LabelPrefix: boardMetaPrefix}},
		{"metadata_prefix_equals_default_label_prefix", BoardConfig{MetadataPrefix: boardLabelPrefix}},
		{"label_prefix_too_long", BoardConfig{LabelPrefix: strings.Repeat("a", maxBoardLabelPrefixLen+1) + "."}},
		{"metadata_prefix_too_long", BoardConfig{MetadataPrefix: strings.Repeat("b", maxBoardLabelPrefixLen+1) + "."}},
		{"label_prefix_invalid_label_key_chars", BoardConfig{LabelPrefix: "Ts Tag"}},
		{"label_prefix_leading_dot", BoardConfig{LabelPrefix: ".ts."}},
		{"metadata_prefix_board_namespace", BoardConfig{MetadataPrefix: "board.ts."}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			probe := &spawnProbeBoardBackend{BoardBackend: newMemBoardBackend().forActor("worker")}
			cfg := tc.cfg
			cfg.Channel = "tasks"
			store, err := NewBoardWithBackend(probe, Config{Actor: "worker", Board: &cfg})
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("NewBoardWithBackend(%+v) = (%v, %v), want ErrInvalidConfig", tc.cfg, store, err)
			}
			if store != nil {
				t.Fatalf("NewBoardWithBackend returned a board for invalid config: %+v", store)
			}
			if probe.calls != 0 {
				t.Fatalf("invalid config reached the backend %d times, want 0", probe.calls)
			}

			// Open must reject it too, before any HTTP client is built.
			urlCfg := tc.cfg
			urlCfg.URL = "http://127.0.0.1:1/api/board"
			if _, err := Open(Config{Adapter: AdapterBoard, Actor: "worker", Board: &urlCfg}); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Open(%+v) = %v, want ErrInvalidConfig", tc.cfg, err)
			}
		})
	}

	t.Run("valid_boundary_prefixes_are_accepted", func(t *testing.T) {
		longPrefix := strings.Repeat("a", maxBoardLabelPrefixLen-1) + "."
		if len(longPrefix) != maxBoardLabelPrefixLen {
			t.Fatalf("boundary prefix length = %d, want %d", len(longPrefix), maxBoardLabelPrefixLen)
		}
		mem := newMemBoardBackend()
		store := newBoardWithPrefixes(t, mem, longPrefix, "ts.meta.")
		ctx := context.Background()

		// Long labels still encode inside the 64-character board label-key limit.
		longLabel := strings.Repeat("x", 100)
		created, err := store.Create(ctx, CreateInput{Title: "Boundary", Labels: []string{longLabel, "P0"}})
		if err != nil {
			t.Fatalf("Create with boundary prefix: %v", err)
		}
		wire := wireLabelsFor(t, mem, created.ID)
		for k := range wire {
			if len(k) > maxBoardLabelKeyLen {
				t.Fatalf("encoded key %q exceeds the %d-character limit", k, maxBoardLabelKeyLen)
			}
			if !isValidBoardLabelKey(k) && !strings.HasPrefix(k, "board.") {
				t.Fatalf("encoded key %q violates board label key rules", k)
			}
		}
		if !slices.Contains(created.Labels, longLabel) || !slices.Contains(created.Labels, "P0") {
			t.Fatalf("labels did not round-trip at the boundary prefix: %v", created.Labels)
		}
	})

	t.Run("defaults_resolve_when_unset", func(t *testing.T) {
		ns, err := resolveBoardNamespaces(BoardConfig{})
		if err != nil {
			t.Fatalf("resolveBoardNamespaces(zero) = %v", err)
		}
		if ns.label != boardLabelPrefix || ns.meta != boardMetaPrefix {
			t.Fatalf("default namespaces = %+v, want %q/%q", ns, boardLabelPrefix, boardMetaPrefix)
		}
		// An explicitly empty prefix means "use the default".
		ns, err = resolveBoardNamespaces(BoardConfig{LabelPrefix: "", MetadataPrefix: ""})
		if err != nil || ns.label != boardLabelPrefix || ns.meta != boardMetaPrefix {
			t.Fatalf("explicitly empty prefixes = (%+v, %v)", ns, err)
		}
	})
}

func TestBoardDefaultLabelNamespaceEncodingIsUnchanged(t *testing.T) {
	// Byte-identical expectations for the default namespaces.
	k, v, err := encodeBoardLabel("step=fix")
	if err != nil || k != "step" || v != "fix" {
		t.Fatalf("native key=value = (%q, %q, %v)", k, v, err)
	}
	k, v, err = encodeBoardLabel("p0")
	if err != nil || k != boardLabelPrefix+"p0" || v != "p0" {
		t.Fatalf("bare tag = (%q, %q, %v)", k, v, err)
	}
	sum := sha256.Sum256([]byte("key="))
	wantHashed := boardLabelPrefix + "key-" + "-" + hex.EncodeToString(sum[:4])
	k, v, err = encodeBoardLabel("key=")
	if err != nil || k != wantHashed || v != "key=" {
		t.Fatalf("empty-value tag = (%q, %q, %v), want key %q", k, v, err, wantHashed)
	}

	// Long labels keep the historical hash-suffix encoding and stay within the
	// label-key limit.
	longLabel := strings.Repeat("x", 100)
	k, v, err = encodeBoardLabel(longLabel)
	if err != nil || v != longLabel || len(k) > maxBoardLabelKeyLen || !strings.HasPrefix(k, boardLabelPrefix) {
		t.Fatalf("long default label = (%q, %q, %v)", k, v, err)
	}

	if full, err := encodeBoardMetadataKey("env"); err != nil || full != boardMetaPrefix+"env" {
		t.Fatalf("encodeBoardMetadataKey(env) = (%q, %v)", full, err)
	}
	if !isReservedBoardAdapterKey(boardLabelPrefix+"x") || !isReservedBoardAdapterKey(boardMetaPrefix+"x") ||
		!isReservedBoardAdapterKey(boardPriorityLabelKey) || isReservedBoardAdapterKey("step") {
		t.Fatal("default reserved-key set changed")
	}

	// A Board built without NewBoard still uses the documented defaults.
	var zero Board
	if ns := zero.ns(); ns.label != boardLabelPrefix || ns.meta != boardMetaPrefix {
		t.Fatalf("zero-value Board namespaces = %+v", ns)
	}

	// Decode of the default namespaces is unchanged.
	decoded := boardMessageToTask(BoardMessage{
		ID:   "1",
		Text: "Title",
		Labels: map[string]string{
			boardLabelPrefix + "p0": "P0",
			boardMetaPrefix + "env": "prod",
			boardPriorityLabelKey:   "1",
			boardTypeLabelKey:       "bug",
			"step":                  "fix",
			"board.task":            "ready",
			"plain":                 "",
			"other.key":             "v",
		},
		Task: &BoardTask{State: "ready"},
	})
	if !slices.Contains(decoded.Labels, "P0") || !slices.Contains(decoded.Labels, "step=fix") ||
		!slices.Contains(decoded.Labels, "plain") || !slices.Contains(decoded.Labels, "other.key=v") ||
		decoded.Metadata["env"] != "prod" || decoded.Priority != 1 || decoded.Type != "bug" {
		t.Fatalf("default decode changed: %+v", decoded)
	}
}
