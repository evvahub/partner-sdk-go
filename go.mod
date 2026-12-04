module go.evvahub.com/partner

// Go 1.25 is NOT supported (out of upstream support since Go 1.27, its last patch carries unfixed standard-library
// vulnerabilities). A floor for the INTEGRATOR's toolchain only, not EVVA's. One dependency:
// github.com/coder/websocket. The generated contract's YAML parser lives in tools/gencontract, a separate module, so it
// never reaches an integrator's build.
go 1.26

require github.com/coder/websocket v1.8.15
