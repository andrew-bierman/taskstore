package taskstore

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const (
	// doltChunkJournalFile is Dolt's noms chunk journal filename. Local Dolt
	// servers append commit records here (and to journal.idx) before flushing
	// noms/manifest, so including its size alongside manifest contents catches
	// both embedded and local sql-server mutations without false positives on
	// read-only bd list calls (which touch mtime but leave size unchanged).
	doltChunkJournalFile = "vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv"

	maxBeadsRedirectBytes = 4 * 1024
	maxDoltManifestBytes  = 64 * 1024
	maxCertHeadBytes      = 4 * 1024
	maxLastTouchedBytes   = 256
	sqliteHeaderSampleLen = 100
	walHeaderSampleLen    = 32
	walTailSampleLen      = 64
	walIndexHeaderLen     = 96 // Two 48-byte SQLite WalIndexHdr copies, stopping before aReadMark locks at offset 100.
	walCertTailSampleLen  = 156
)

type beadsMetadataFile struct {
	Backend        string `json:"backend"`
	Database       string `json:"database"`
	JSONLExport    string `json:"jsonl_export"`
	DoltMode       string `json:"dolt_mode"`
	DoltDatabase   string `json:"dolt_database"`
	DoltDataDir    string `json:"dolt_data_dir"`
	DoltServerHost string `json:"dolt_server_host"`
}

func resolveWorkDir(dir string) string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		dir = "."
	}
	if abs, err := filepath.Abs(dir); err == nil {
		return abs
	}
	return dir
}

func resolveRelativePath(baseDir, p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if filepath.IsAbs(p) {
		return filepath.Clean(p)
	}
	return filepath.Clean(filepath.Join(baseDir, p))
}

// findBeadsDir locates the active .beads directory for dir without spawning a
// subprocess. It honors BEADS_DIR, searches upward from dir for .beads within
// the bounds described by maxParentWalk (see [Config.MaxParentWalk]), and
// follows a single .beads/redirect file when present.
func findBeadsDir(dir string, maxParentWalk int) (string, bool) {
	return findBeadsDirWithEnv(dir, envPolicy{}, maxParentWalk)
}

func findBeadsDirWithEnv(dir string, env envPolicy, maxParentWalk int) (string, bool) {
	baseDir := resolveWorkDir(dir)
	if envDir := strings.TrimSpace(env.getenv("BEADS_DIR")); envDir != "" {
		candidate := resolveRelativePath(baseDir, envDir)
		if info, err := os.Stat(candidate); err == nil && info.IsDir() {
			// BEADS_DIR names the store explicitly, so no walk boundary applies.
			return followBeadsRedirect(candidate, ""), true
		}
		return "", false
	}

	searchDirs := beadsSearchDirs(baseDir, maxParentWalk)
	// A bounded search may not follow a redirect out of the deepest directory
	// it was allowed to reach; an unbounded search (< 0) imposes no boundary.
	boundary := ""
	if maxParentWalk >= 0 && len(searchDirs) > 0 {
		boundary = searchDirs[len(searchDirs)-1]
	}
	for _, cur := range searchDirs {
		candidate := filepath.Join(cur, ".beads")
		if info, err := os.Stat(candidate); err == nil && info.IsDir() {
			return followBeadsRedirect(candidate, boundary), true
		}
	}
	return "", false
}

// beadsSearchDirs returns the directories searched for .beads, ordered from
// baseDir upward. Its last element is the boundary a redirect may not escape.
//
//   - maxParentWalk == 0 (the default): repository-anchored. Search every
//     directory from baseDir up to and including the nearest one holding a
//     .git entry, never above it. When no .git entry exists anywhere up to the
//     filesystem root, search baseDir alone.
//   - maxParentWalk > 0: search baseDir plus at most that many parents, still
//     stopping after a directory that holds a .git entry.
//   - maxParentWalk < 0: unbounded walk to the filesystem root.
func beadsSearchDirs(baseDir string, maxParentWalk int) []string {
	dirs := []string{baseDir}
	cur := baseDir
	if maxParentWalk < 0 {
		for {
			parent := filepath.Dir(cur)
			if parent == cur {
				return dirs
			}
			cur = parent
			dirs = append(dirs, cur)
		}
	}
	for {
		if hasGitEntry(cur) {
			return dirs
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			if maxParentWalk == 0 {
				// No repository boundary up to the filesystem root: without an
				// anchor, an ancestor .beads store is not this caller's store.
				return []string{baseDir}
			}
			return dirs
		}
		if maxParentWalk > 0 && len(dirs) > maxParentWalk {
			return dirs
		}
		cur = parent
		dirs = append(dirs, cur)
	}
}

// hasGitEntry reports whether dir holds a .git entry. Both a .git directory
// (a normal clone) and a .git file (a linked git worktree) mark a repository
// boundary. Any error other than a missing entry (for example, an unreadable
// directory) is treated as a boundary too so the walk cannot escape past a
// repository whose .git we cannot inspect.
func hasGitEntry(dir string) bool {
	_, err := os.Lstat(filepath.Join(dir, ".git"))
	if err == nil {
		return true
	}
	return !errors.Is(err, os.ErrNotExist)
}

// pathWithinDir reports whether path is boundary itself or lives below it. An
// empty boundary means unbounded and accepts every path. Symlinks are resolved
// for both paths so a redirect target inside boundary cannot alias a store
// outside it.
func pathWithinDir(boundary, path string) bool {
	if boundary == "" {
		return true
	}
	if resolved, err := filepath.EvalSymlinks(boundary); err == nil {
		boundary = resolved
	}
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		path = resolved
	}
	rel, err := filepath.Rel(boundary, path)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// followBeadsRedirect resolves a single .beads/redirect file. A target that
// resolves outside boundary is rejected and beadsDir is returned unchanged, so
// a redirect can never move the revision fingerprint out of the directories
// the bounded search covered. An empty boundary means unbounded.
func followBeadsRedirect(beadsDir, boundary string) string {
	target, err := readBeadsRedirect(beadsDir)
	if err != nil || target == "" {
		return beadsDir
	}
	// Resolve relative redirect paths against the workspace root holding .beads
	// (the Beads convention), falling back to beadsDir itself if that exists.
	resolved := resolveRelativePath(filepath.Dir(beadsDir), target)
	if info, err := os.Stat(resolved); err == nil && info.IsDir() && pathWithinDir(boundary, resolved) {
		return resolved
	}
	if !filepath.IsAbs(target) {
		alt := resolveRelativePath(beadsDir, target)
		if info, err := os.Stat(alt); err == nil && info.IsDir() && pathWithinDir(boundary, alt) {
			return alt
		}
	}
	return beadsDir
}

// readBeadsRedirect returns the trimmed target of beadsDir's redirect file. A
// missing redirect yields an empty target and nil error; an oversized or
// unreadable one is reported as an error instead of being silently truncated.
func readBeadsRedirect(beadsDir string) (string, error) {
	data, err := readFileCappedStrict(filepath.Join(beadsDir, "redirect"), maxBeadsRedirectBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

// hasForeignRedirect reports whether beadsDir still redirects to another
// directory after followBeadsRedirect, because the target is out of bounds, or
// whether the redirect exists but cannot be resolved. The CLI follows such a
// redirect, so beadsDir's own files would never change.
func hasForeignRedirect(beadsDir string) bool {
	target, err := readBeadsRedirect(beadsDir)
	if err != nil {
		return true
	}
	if target == "" {
		return false
	}
	return followBeadsRedirect(beadsDir, "") != beadsDir
}

// beadsWalkBound returns the effective .beads parent-walk bound from an
// optional argument list; callers that omit it get the repository-anchored
// default (0).
func beadsWalkBound(maxParentWalk []int) int {
	if len(maxParentWalk) == 0 {
		return 0
	}
	return maxParentWalk[0]
}

func readBeadsMetadata(beadsDir string) (beadsMetadataFile, error) {
	var meta beadsMetadataFile
	data, err := readFileCappedStrict(filepath.Join(beadsDir, "metadata.json"), maxDoltManifestBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return meta, nil
		}
		return meta, err
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return beadsMetadataFile{}, fmt.Errorf("parse metadata.json: %w", err)
	}
	return meta, nil
}

// readFileCappedStrict is like readFileCapped but rejects files larger than
// maxBytes instead of silently returning a truncated prefix.
func readFileCappedStrict(path string, maxBytes int64) ([]byte, error) {
	data, err := readFileCapped(path, maxBytes+1)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("file %s exceeds %d bytes", path, maxBytes)
	}
	return data, nil
}

func readFileCapped(path string, maxBytes int64) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("not a regular file: %s", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, maxBytes))
}

func isEnvTruthy(env envPolicy, name string) bool {
	switch strings.ToLower(strings.TrimSpace(env.getenv(name))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func isLoopbackHost(host string) bool {
	h := strings.TrimSpace(host)
	if h == "" {
		return true
	}
	if parsedHost, _, err := net.SplitHostPort(h); err == nil {
		h = parsedHost
	}
	h = strings.Trim(h, "[]")
	if strings.EqualFold(h, "localhost") {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

type brRevisionPaths struct {
	dbPath      string
	beadsDir    string
	jsonlPath   string
	lastTouched string
}

func resolveBRRevisionPaths(dir string) (brRevisionPaths, bool) {
	return resolveBRRevisionPathsWithEnv(dir, envPolicy{})
}

// resolveBRRevisionPathsWithEnv resolves the local br SQLite paths for dir.
// The optional maxParentWalk bounds the .beads lookup (see
// [Config.MaxParentWalk]); callers that omit it get the repository-anchored
// default.
func resolveBRRevisionPathsWithEnv(dir string, env envPolicy, maxParentWalk ...int) (brRevisionPaths, bool) {
	baseDir := resolveWorkDir(dir)
	if envDB := strings.TrimSpace(env.getenv("BEADS_DB")); envDB != "" {
		dbPath := resolveRelativePath(baseDir, envDB)
		if isRegularFile(dbPath) {
			beadsDir := filepath.Dir(dbPath)
			meta, err := readBeadsMetadata(beadsDir)
			if err != nil {
				return brRevisionPaths{}, false
			}
			jsonlName := strings.TrimSpace(meta.JSONLExport)
			if jsonlName == "" {
				jsonlName = "issues.jsonl"
			}
			return brRevisionPaths{
				dbPath:      dbPath,
				beadsDir:    beadsDir,
				jsonlPath:   resolveRelativePath(beadsDir, jsonlName),
				lastTouched: filepath.Join(beadsDir, "last-touched"),
			}, true
		}
		return brRevisionPaths{}, false
	}

	beadsDir, ok := findBeadsDirWithEnv(baseDir, env, beadsWalkBound(maxParentWalk))
	if !ok || hasForeignRedirect(beadsDir) {
		return brRevisionPaths{}, false
	}
	meta, err := readBeadsMetadata(beadsDir)
	if err != nil {
		return brRevisionPaths{}, false
	}
	dbName := strings.TrimSpace(meta.Database)
	if dbName == "" || strings.EqualFold(dbName, "dolt") {
		dbName = "beads.db"
	}
	dbPath := resolveRelativePath(beadsDir, dbName)
	if !isRegularFile(dbPath) {
		return brRevisionPaths{}, false
	}
	jsonlName := strings.TrimSpace(meta.JSONLExport)
	if jsonlName == "" {
		jsonlName = "issues.jsonl"
	}
	return brRevisionPaths{
		dbPath:      dbPath,
		beadsDir:    beadsDir,
		jsonlPath:   resolveRelativePath(beadsDir, jsonlName),
		lastTouched: filepath.Join(beadsDir, "last-touched"),
	}, true
}

func computeBRSQLiteRevision(paths brRevisionPaths) (string, error) {
	h := sha256.New()
	hashString(h, "br:v1")

	// Primary SQLite database file: stat + 100-byte SQLite header (includes
	// 4-byte file change counter at offset 24..27 and schema cookie at 40..43).
	if err := hashFileStatAndSamples(h, "db", paths.dbPath, sqliteHeaderSampleLen, 0, true); err != nil {
		return "", err
	}
	// SQLite / FrankenSQLite WAL sidecars.
	if err := hashFileStatAndSamples(h, "wal", paths.dbPath+"-wal", walHeaderSampleLen, walTailSampleLen, false); err != nil {
		return "", err
	}
	// Hash only the 96-byte WalIndexHdr prefix (mxFrame + checksums) of -shm
	// without mtime, so read locks (aReadMark at offset 100+) do not cause
	// false positives while mid-file WAL overwrites still advance the token.
	if err := hashFileHeadContentOnly(h, "shm-hdr", paths.dbPath+"-shm", walIndexHeaderLen); err != nil {
		return "", err
	}
	if err := hashFileStatAndSamples(h, "wal-cert", paths.dbPath+"-wal-cert", 0, walCertTailSampleLen, false); err != nil {
		return "", err
	}
	if err := hashFileStatAndFull(h, "wal-cert-head", paths.dbPath+"-wal-cert-head", maxCertHeadBytes); err != nil {
		return "", err
	}
	if err := hashFileStatAndFull(h, "last-touched", paths.lastTouched, maxLastTouchedBytes); err != nil {
		return "", err
	}
	if err := hashFileStatOnly(h, "jsonl", paths.jsonlPath); err != nil {
		return "", err
	}

	return "br:v1:" + hex.EncodeToString(h.Sum(nil)), nil
}

// resolveBDDoltManifests returns the local Dolt noms/manifest path(s) for dir.
// It returns ok=false (with a diagnostic reason) when no local manifest exists
// or when the tracker is configured to use a remote or shared Dolt server.
func resolveBDDoltManifests(dir string) ([]string, string, bool) {
	return resolveBDDoltManifestsWithEnv(dir, envPolicy{})
}

func resolveBDDoltManifestsWithEnv(dir string, env envPolicy, maxParentWalk ...int) ([]string, string, bool) {
	if isEnvTruthy(env, "BEADS_DOLT_SHARED_SERVER") {
		return nil, "bd-dolt shared server mode does not support local revision", false
	}
	if envHost := strings.TrimSpace(env.getenv("BEADS_DOLT_SERVER_HOST")); envHost != "" && !isLoopbackHost(envHost) {
		return nil, "bd-dolt remote Dolt server does not support local revision", false
	}

	beadsDir, ok := findBeadsDirWithEnv(dir, env, beadsWalkBound(maxParentWalk))
	if !ok {
		return nil, "bd-dolt local manifest not found", false
	}
	if hasForeignRedirect(beadsDir) {
		return nil, "bd-dolt .beads/redirect points outside the searched directories", false
	}
	meta, err := readBeadsMetadata(beadsDir)
	if err != nil {
		return nil, fmt.Sprintf("bd-dolt metadata.json: %v", err), false
	}
	if host := strings.TrimSpace(meta.DoltServerHost); host != "" && !isLoopbackHost(host) {
		return nil, "bd-dolt remote Dolt server does not support local revision", false
	}

	dbName := strings.TrimSpace(meta.DoltDatabase)
	if envDB := strings.TrimSpace(env.getenv("BEADS_DOLT_SERVER_DATABASE")); envDB != "" {
		dbName = envDB
	}

	var roots []string
	if envDataDir := strings.TrimSpace(env.getenv("BEADS_DOLT_DATA_DIR")); envDataDir != "" {
		roots = []string{resolveRelativePath(resolveWorkDir(dir), envDataDir)}
	} else if dataDir := strings.TrimSpace(meta.DoltDataDir); dataDir != "" {
		roots = []string{resolveRelativePath(beadsDir, dataDir)}
	} else if strings.EqualFold(strings.TrimSpace(meta.DoltMode), "server") {
		roots = []string{filepath.Join(beadsDir, "dolt")}
	} else if strings.EqualFold(strings.TrimSpace(meta.DoltMode), "embedded") {
		roots = []string{filepath.Join(beadsDir, "embeddeddolt")}
	} else {
		roots = []string{filepath.Join(beadsDir, "embeddeddolt"), filepath.Join(beadsDir, "dolt")}
	}

	for _, root := range roots {
		if manifests := findDoltManifestsInRoot(root, dbName); len(manifests) > 0 {
			return manifests, "", true
		}
	}
	return nil, "bd-dolt local manifest not found", false
}

func findDoltManifestsInRoot(root, dbName string) []string {
	if dbName != "" {
		p := filepath.Join(root, dbName, ".dolt", "noms", "manifest")
		if isRegularFile(p) {
			return []string{p}
		}
		// Legacy single-database root layout (<root>/.dolt/noms/manifest).
		direct := filepath.Join(root, ".dolt", "noms", "manifest")
		if isRegularFile(direct) {
			return []string{direct}
		}
		// Do not scan sibling databases when an explicit dolt_database is configured.
		return nil
	}
	direct := filepath.Join(root, ".dolt", "noms", "manifest")
	if isRegularFile(direct) {
		return []string{direct}
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil
	}
	var manifests []string
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		p := filepath.Join(root, e.Name(), ".dolt", "noms", "manifest")
		if isRegularFile(p) {
			manifests = append(manifests, p)
		}
	}
	slices.Sort(manifests)
	return manifests
}

func isRegularFile(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular()
}

func computeBDDoltRevision(manifests []string) (string, error) {
	h := sha256.New()
	hashString(h, "bd:v1")

	for _, manifestPath := range manifests {
		// Hash manifest contents rather than mtime because read-only bd list
		// rewrites manifest mtime while keeping its content identical.
		data, err := readFileCappedStrict(manifestPath, maxDoltManifestBytes)
		if err != nil {
			return "", err
		}
		hashString(h, manifestPath)
		hashBytes(h, data)

		// Also hash chunk-journal file sizes (not mtimes, which reads touch) so
		// local dolt sql-server commits appended to the chunk journal before a
		// manifest flush still advance the revision token.
		nomsDir := filepath.Dir(manifestPath)
		if err := hashFileSizeOnly(h, "journal.idx", filepath.Join(nomsDir, "journal.idx")); err != nil {
			return "", err
		}
		if err := hashFileSizeOnly(h, doltChunkJournalFile, filepath.Join(nomsDir, doltChunkJournalFile)); err != nil {
			return "", err
		}
	}

	return "bd:v1:" + hex.EncodeToString(h.Sum(nil)), nil
}

func resolveTKTicketsDir(dir string) string {
	return resolveTKTicketsDirWithEnv(dir, envPolicy{})
}

func resolveTKTicketsDirWithEnv(dir string, env envPolicy) string {
	baseDir := resolveWorkDir(dir)
	if envDir := strings.TrimSpace(env.getenv("TICKETS_DIR")); envDir != "" {
		return resolveRelativePath(baseDir, envDir)
	}
	cur := baseDir
	for {
		candidate := filepath.Join(cur, ".tickets")
		if info, err := os.Stat(candidate); err == nil && info.IsDir() {
			return candidate
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return filepath.Join(baseDir, ".tickets")
}

func computeTKRevision(dir string) (string, error) {
	return computeTKRevisionWithEnv(dir, envPolicy{})
}

func computeTKRevisionWithEnv(dir string, env envPolicy) (string, error) {
	ticketsDir := resolveTKTicketsDirWithEnv(dir, env)
	h := sha256.New()
	hashString(h, "tk:v1")

	entries, err := os.ReadDir(ticketsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "tk:v1:" + hex.EncodeToString(h.Sum(nil)), nil
		}
		return "", err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".md") {
			continue
		}
		var (
			info os.FileInfo
			err  error
		)
		if entry.Type()&os.ModeSymlink != 0 {
			info, err = os.Stat(filepath.Join(ticketsDir, entry.Name()))
			if err == nil && info.IsDir() {
				continue
			}
		} else {
			info, err = entry.Info()
		}
		hashString(h, entry.Name())
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				hashString(h, "vanished")
				continue
			}
			return "", err
		}
		hashInt64(h, info.Size())
		hashInt64(h, info.ModTime().UnixNano())
	}
	return "tk:v1:" + hex.EncodeToString(h.Sum(nil)), nil
}

func hashString(h hash.Hash, s string) {
	hashInt64(h, int64(len(s)))
	_, _ = io.WriteString(h, s)
}

func hashBytes(h hash.Hash, b []byte) {
	hashInt64(h, int64(len(b)))
	_, _ = h.Write(b)
}

func hashInt64(h hash.Hash, v int64) {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(v))
	_, _ = h.Write(buf[:])
}

func hashFileStatOnly(h hash.Hash, label, path string) error {
	hashString(h, label)
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			hashString(h, "missing")
			return nil
		}
		return fmt.Errorf("stat %s: %w", label, err)
	}
	hashString(h, "present")
	hashInt64(h, info.Size())
	hashInt64(h, info.ModTime().UnixNano())
	return nil
}

func hashFileSizeOnly(h hash.Hash, label, path string) error {
	hashString(h, label)
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			hashString(h, "missing")
			return nil
		}
		return fmt.Errorf("stat %s: %w", label, err)
	}
	hashString(h, "present")
	hashInt64(h, info.Size())
	return nil
}

func hashFileHeadContentOnly(h hash.Hash, label, path string, maxBytes int64) error {
	hashString(h, label)
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			hashString(h, "missing")
			return nil
		}
		return fmt.Errorf("stat %s: %w", label, err)
	}
	if !info.Mode().IsRegular() {
		hashString(h, "nonregular")
		return nil
	}
	hashString(h, "present")
	data, err := readFileCapped(path, maxBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			hashString(h, "vanished")
			return nil
		}
		return fmt.Errorf("read %s: %w", label, err)
	}
	hashBytes(h, data)
	return nil
}

func hashFileStatAndFull(h hash.Hash, label, path string, maxBytes int64) error {
	hashString(h, label)
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			hashString(h, "missing")
			return nil
		}
		return fmt.Errorf("stat %s: %w", label, err)
	}
	if !info.Mode().IsRegular() {
		hashString(h, "nonregular")
		return nil
	}
	hashString(h, "present")
	hashInt64(h, info.Size())
	hashInt64(h, info.ModTime().UnixNano())
	data, err := readFileCapped(path, maxBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			hashString(h, "vanished")
			return nil
		}
		return fmt.Errorf("read %s: %w", label, err)
	}
	hashBytes(h, data)
	return nil
}

func hashFileStatAndSamples(h hash.Hash, label, path string, headLen, tailLen int, required bool) error {
	hashString(h, label)
	info, err := os.Stat(path)
	if err != nil {
		if !required && errors.Is(err, os.ErrNotExist) {
			hashString(h, "missing")
			return nil
		}
		return fmt.Errorf("stat %s: %w", label, err)
	}
	if !info.Mode().IsRegular() {
		if required {
			return fmt.Errorf("%s is not a regular file", label)
		}
		hashString(h, "nonregular")
		return nil
	}
	hashString(h, "present")
	hashInt64(h, info.Size())
	hashInt64(h, info.ModTime().UnixNano())

	if headLen <= 0 && tailLen <= 0 {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		if !required && errors.Is(err, os.ErrNotExist) {
			hashString(h, "vanished")
			return nil
		}
		return fmt.Errorf("open %s: %w", label, err)
	}
	defer f.Close()

	if headLen > 0 {
		buf := make([]byte, headLen)
		n, readErr := io.ReadFull(f, buf)
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return fmt.Errorf("read %s head: %w", label, readErr)
		}
		hashBytes(h, buf[:n])
	}
	if tailLen > 0 && info.Size() > 0 {
		offset := info.Size() - int64(tailLen)
		if offset < 0 {
			offset = 0
		}
		if _, seekErr := f.Seek(offset, io.SeekStart); seekErr == nil {
			buf := make([]byte, tailLen)
			n, readErr := io.ReadFull(f, buf)
			if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
				return fmt.Errorf("read %s tail: %w", label, readErr)
			}
			hashBytes(h, buf[:n])
		}
	}
	return nil
}
