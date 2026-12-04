package evvapartner

// The import path is go.evvahub.com/partner for good: the public repository behind it may move without breaking a
// single import. These tests pin that every module of the SDK is declared under it and that no file names a
// repository as an import path — a repository URL may appear only as a link (https://…).

import (
	"bufio"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// ModulePath is the SDK's import path (the root module).
const ModulePath = "go.evvahub.com/partner"

func moduleOf(t *testing.T, goMod string) string {
	t.Helper()
	f, err := os.Open(goMod)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if line := strings.TrimSpace(sc.Text()); strings.HasPrefix(line, "module ") {
			return strings.TrimSpace(strings.TrimPrefix(line, "module "))
		}
	}
	t.Fatalf("%s declares no module", goMod)
	return ""
}

func TestEveryModuleIsDeclaredUnderTheVanityImportPath(t *testing.T) {
	if got := moduleOf(t, "go.mod"); got != ModulePath {
		t.Fatalf("go.mod: module %q, want exactly %q", got, ModulePath)
	}
	found := 0
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == ".git" || d.Name() == "testdata") {
			return filepath.SkipDir
		}
		if d.IsDir() || d.Name() != "go.mod" || path == "go.mod" {
			return nil
		}
		found++
		want := ModulePath + "/" + filepath.ToSlash(filepath.Dir(path))
		if got := moduleOf(t, path); got != want {
			t.Errorf("%s: module %q, want %q (every module lives under %s)", path, got, want, ModulePath)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if found == 0 {
		t.Fatal("no nested module found: the walk went blind (evvawt and examples are modules)")
	}
}

// repositoryPath matches a code-hosting path of this SDK's own code: any organisation named after EVVA, or any
// partner-sdk-* repository. Third-party dependencies (github.com/gorilla/websocket and the like) are not matched.
// Without a scheme in front such a path would be an import or module path; with https:// it is a link.
var repositoryPath = regexp.MustCompile(`(?i)(https?://)?(?:www\.)?(?:github\.com|gitlab\.com|bitbucket\.org)/(?:[\w.-]*evva[\w.-]*|[\w.-]+/partner-sdk-[\w.-]*)(?:/[\w./-]*)?`)

func TestNoFileUsesARepositoryAsTheImportPath(t *testing.T) {
	checked := 0
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		switch filepath.Ext(path) {
		case ".go", ".mod", ".md", ".json", ".yml", ".yaml", ".sh", "":
		default:
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		checked++
		for i, line := range strings.Split(string(raw), "\n") {
			for _, m := range repositoryPath.FindAllStringSubmatch(line, -1) {
				if m[1] == "" { // not a URL: an import or module path
					t.Errorf("%s:%d names a repository as a path (%q): import %s and its subpackages instead", path, i+1, m[0], ModulePath)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checked < 20 {
		t.Fatalf("only %d files checked: the walk went blind", checked)
	}
}

func TestRepositoryPathMatcherTellsALinkFromAnImportPath(t *testing.T) {
	host, repo := "github.com/", "evvahub/partner-sdk-go" // split so that this file never names the path itself
	bare := func(line string) bool {
		for _, m := range repositoryPath.FindAllStringSubmatch(line, -1) {
			if m[1] == "" {
				return true
			}
		}
		return false
	}
	for line, want := range map[string]bool{
		`import "` + host + repo + `"`:                              true,
		`import "` + host + repo + `/evvawt"`:                       true,
		"module " + host + repo:                                     true,
		"go get " + host + "evvahub/anything@latest":                true,
		"require " + host + "someone/partner-sdk-go v0.1.0":         true,
		"Source: https://" + host + repo:                            false,
		"[repository](https://" + host + repo + "/issues)":          false,
		`import "go.evvahub.com/partner/evvawt"`:                    false,
		"require " + host + "gorilla/websocket v1.5.3":              false,
		"require " + host + "quic-go/webtransport-go v0.9.0 // dep": false,
	} {
		if got := bare(line); got != want {
			t.Errorf("%q: flagged %v, want %v", line, got, want)
		}
	}
}
