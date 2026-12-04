#!/bin/sh
# Go stages, in golang:<recommended>-bookworm. Env: VERSION. The public modules are the root and evvawt (a separate
# module so the core SDK keeps one dependency); examples is a module of its own that is never tagged.
. /tools/stages/lib.sh
CYCLONEDX_GOMOD=${CYCLONEDX_GOMOD:-github.com/CycloneDX/cyclonedx-gomod/cmd/cyclonedx-gomod@v1.12.0}
GOVULNCHECK=${GOVULNCHECK:-golang.org/x/vuln/cmd/govulncheck@v1.10.0}
export GOPATH=/tmp/go GOCACHE=/tmp/gocache GOFLAGS=-modcacherw GOTOOLCHAIN=local CGO_ENABLED=1
echo "RUNTIME $(go version)"
prepare_workdir
# cyclonedx-gomod derives the main module's version from git (the release tag in the public repository; a pseudo-version
# of the export commit before it), so the Go work copy keeps the tree's .git.
[ -d /src/.git ] && cp -a /src/.git "$WORK/.git" && git config --global --add safe.directory "$WORK"
MODULES=". evvawt examples"
PUBLIC_MODULES=". evvawt"

selftest() {
  status=0
  for m in $MODULES; do
    echo "== $m"
    out=$(cd "$m" && gofmt -l .); [ -z "$out" ] || { echo "gofmt needed: $out"; status=1; }
    (cd "$m" && go vet ./... && go test -race -count=1 ./...) || status=1
  done
  return $status
}

# The release archive of a Go module is its tagged source; release.sh writes it from the export commit (git archive).
# Here: the public modules must build and their go.sum must verify.
build() {
  status=0
  for m in $PUBLIC_MODULES; do (cd "$m" && go build ./... && go mod verify) || status=1; done
  return $status
}

sbom() {
  go install "$CYCLONEDX_GOMOD" >/tmp/gomod-install.log 2>&1 || { tail -20 /tmp/gomod-install.log; return 1; }
  status=0
  for m in $PUBLIC_MODULES; do
    sbom_name=$( [ "$m" = . ] && echo evva-partner-sdk-go || echo "evva-partner-sdk-go-$m" )
    (cd "$m" && /tmp/go/bin/cyclonedx-gomod mod -json -licenses -output-version 1.6 -output "/out/sbom/$sbom_name-$VERSION.cdx.json" .) || status=1
  done
  return $status
}

# govulncheck is symbol-level and reports no severity: any vulnerability the code can reach fails.
audit() {
  go install "$GOVULNCHECK" >/tmp/gv-install.log 2>&1 || { tail -20 /tmp/gv-install.log; return 1; }
  status=0
  : > /out/reports/audit-runtime.txt
  for m in $PUBLIC_MODULES; do
    echo "== $m" | tee -a /out/reports/audit-runtime.txt
    (cd "$m" && /tmp/go/bin/govulncheck ./...) >> /out/reports/audit-runtime.txt 2>&1 || status=1
    (cd "$m" && /tmp/go/bin/govulncheck -format json ./...) > "/out/reports/audit-$( [ "$m" = . ] && echo root || echo "$m").json" 2>/dev/null
  done
  cat /out/reports/audit-runtime.txt
  verdict=$( [ $status = 0 ] && echo PASS || echo FAIL )
  printf '{\n  "tool": "%s",\n  "gate": "any vulnerability the code can reach fails (govulncheck reports no severity)",\n  "modules": ["root", "evvawt"],\n  "verdict": "%s"\n}\n' \
    "$(/tmp/go/bin/govulncheck -version 2>/dev/null | grep -m1 -i 'scanner' | tr -d '"' || echo govulncheck)" "$verdict" > /out/reports/audit-summary.json
  return $status
}

stage selftest selftest
stage build build
stage sbom sbom
stage audit audit
