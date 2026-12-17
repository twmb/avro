//go:build cisuite

package avro_test

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestDifferentialRelease gives the same values, documents, and bytes to the
// last release and to this tree, and fails where this tree refuses what the
// release accepts, or gives something else, unless testdata/release/known.go
// has the reason. Every other test compares this tree with itself or with
// another implementation, so none can show what an upgrade changes.
//
// One build cannot hold two versions of a module, so we copy the release's
// source under another module name, and testdata/release/lib once for each.
func TestDifferentialRelease(t *testing.T) {
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	run := func(dir, name string, args ...string) []byte {
		t.Helper()
		cmd := exec.Command(name, args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOFLAGS=-mod=mod", "GOWORK=off")
		out, err := cmd.Output()
		if err != nil {
			var stderr []byte
			if e, ok := err.(*exec.ExitError); ok {
				stderr = e.Stderr
			}
			t.Fatalf("%s %s: %v\n%s%s", name, strings.Join(args, " "), err, out, stderr)
		}
		return out
	}
	// write copies the .go files of src to dst, where they import to rather
	// than from.
	write := func(dst, src, from, to string) {
		t.Helper()
		err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			text, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(src, path)
			if err != nil {
				return err
			}
			text = bytes.ReplaceAll(text, []byte(`"`+from), []byte(`"`+to))
			if err := os.MkdirAll(filepath.Dir(filepath.Join(dst, rel)), 0o755); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(dst, rel), text, 0o644)
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	const avroPath = "github.com/twmb/avro"
	run(dir, "go", "mod", "init", "compare")
	var last struct{ Version, Dir string }
	if err := json.Unmarshal(run(dir, "go", "mod", "download", "-json", avroPath+"@latest"), &last); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(dir, "oldavro")
	write(old, last.Dir, avroPath, "oldavro")
	run(old, "go", "mod", "init", "oldavro")
	src := filepath.Join(root, "testdata", "release")
	write(dir, src, avroPath, avroPath) // lib too, which nothing imports there
	write(filepath.Join(dir, "cur"), filepath.Join(src, "lib"), avroPath, avroPath)
	write(filepath.Join(dir, "old"), filepath.Join(src, "lib"), avroPath, "oldavro")
	run(dir, "go", "mod", "edit", "-require", avroPath+"@v0.0.0", "-replace", avroPath+"="+root, "-require", "oldavro@v0.0.0", "-replace", "oldavro="+old)
	run(dir, "go", "build", "-o", "compare", ".")
	t.Logf("%s", run(dir, filepath.Join(dir, "compare"), last.Version))
}
