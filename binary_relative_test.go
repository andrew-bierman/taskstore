package taskstore

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// A relative Binary is located against the process working directory, but the
// subprocess runs in Config.Path, where the same relative path names another
// file or none. The adapter must pin the executable it located.
func TestRelativeBinaryResolvesToLocatedExecutable(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a shell script as the fake tk")
	}
	binDir := t.TempDir()
	script := "#!/bin/sh\necho tk help\n"
	if err := os.WriteFile(filepath.Join(binDir, "fake-tk"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	workDir := t.TempDir() // holds no fake-tk

	prev, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(binDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(prev) })

	store, err := NewTK(Config{Binary: "./fake-tk", Path: workDir})
	if err != nil {
		t.Fatalf("NewTK: %v", err)
	}
	if !filepath.IsAbs(store.bin) {
		t.Fatalf("resolved binary %q is relative; it would be re-resolved against Config.Path", store.bin)
	}
	if _, err := store.Capabilities(context.Background()); err != nil {
		t.Fatalf("Capabilities with a binary located in the working directory: %v", err)
	}
}

func TestRelativePathEntryResolvesToAbsoluteBinary(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a shell script as the fake tool")
	}
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "fake-tool"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	prev, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(filepath.Dir(binDir)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(prev) })

	env := envPolicy{explicit: []string{"PATH=" + filepath.Base(binDir)}}
	got, err := resolveBinaryWithEnv("fake-tool", "fake-tool", env)
	if err != nil {
		t.Fatalf("resolveBinaryWithEnv: %v", err)
	}
	if !filepath.IsAbs(got) {
		t.Fatalf("resolved binary %q from a relative PATH entry is not absolute", got)
	}
}
