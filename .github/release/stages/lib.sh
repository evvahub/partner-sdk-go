# Release stages of the SDK: self-test, build, SBOM, dependency audit. Sourced by stages/<language>.sh, which runs
# INSIDE the ecosystem's official image: /src is the SDK tree (read-only: nothing is ever built inside the reviewed
# tree), /out receives dist/, sbom/ and reports/, /tools is the directory holding stages/. The same scripts produce the
# release candidate before a release and run again in this repository's release workflow.
# Each stage's exit code and duration go to /out/reports/stages.tsv; every stage runs even after a failure, so one
# report shows everything that is wrong, and the caller fails on any non-zero code.

set -u
STAGES=${STAGES:-selftest build sbom audit}
mkdir -p /out/dist /out/sbom /out/reports
: > /out/reports/stages.tsv

# A writable copy of the export: build outputs, caches and installed dependencies never land in /src. The containers
# run as the invoking user (no root-owned files in /out), so the copy lives under $HOME (=/tmp).
WORK=${WORK:-/tmp/work}
prepare_workdir() {
  rm -rf "$WORK" && mkdir -p "$WORK" && cp -a /src/. "$WORK"/ && rm -rf "$WORK/.git"
  cd "$WORK" || exit 2
}

wanted() { case " $STAGES " in *" $1 "*) return 0 ;; *) return 1 ;; esac; }

# stage <name> <shell function>: runs the function, records "<name>\t<rc>\t<seconds>".
stage() {
  _stage_name=$1
  shift
  wanted "$_stage_name" || return 0
  echo "::group::stage $_stage_name"
  _stage_started=$(date +%s)
  "$@"
  _stage_rc=$?
  printf '%s\t%s\t%s\n' "$_stage_name" "$_stage_rc" "$(($(date +%s) - _stage_started))" >> /out/reports/stages.tsv
  echo "::endgroup::"
  echo "stage $_stage_name rc=$_stage_rc"
  return 0
}
