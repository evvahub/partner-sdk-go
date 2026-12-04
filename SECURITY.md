# Security policy

This policy covers the EVVA Partner SDK for Go (`go.evvahub.com/partner`), published from
https://github.com/evvahub/partner-sdk-go. Documentation: https://developers.evvahub.com/sdks/go.

## Reporting a vulnerability

Report suspected vulnerabilities privately. Do not open a public issue, pull request or discussion for them.

- **GitHub:** use "Report a vulnerability" on the
  [Security tab](https://github.com/evvahub/partner-sdk-go/security/advisories/new) of this repository
  (GitHub private vulnerability reporting).
- **E-mail:** [security@evvahub.com](mailto:security@evvahub.com).

Please include the affected version(s), what an attacker could achieve, the steps or a minimal proof of concept to
reproduce it, and a suggested fix if you have one. Use test values only: never send real credentials, access tokens,
webhook secrets or personal data.

The same address takes reports about the EVVA Partner API itself.

## What happens next

1. We confirm that we received the report and start an assessment.
2. We agree the details and a disclosure date with you, and keep you informed until a fix is released.
3. The fix ships as a new release. A GitHub Security Advisory describes the issue, the affected and the fixed
   versions, and credits you unless you prefer otherwise. A CVE identifier is requested where one applies.

Please give us a reasonable time to release a fix before you disclose the issue publicly.

## Supported versions

The SDK follows [Semantic Versioning](https://semver.org/). Security fixes are released for the latest minor version
of the current major version. During initial development (`0.y.z`) only the latest `0.y` release line receives
fixes: upgrade to it to get them.

The runtime versions each release supports are listed in its README; a runtime that is out of support upstream is not
supported by the SDK.

## Verifying a release

Each release is a version tag of this repository (`vX.Y.Z`, and `evvawt/vX.Y.Z` for the WebTransport module) — see
its [tags](https://github.com/evvahub/partner-sdk-go/tags). The `go` command checks every module version it downloads
against the public checksum database (sum.golang.org), and your `go.sum` pins them.

From 0.1.1 on, every release is built, tested and published by the release workflow of this repository
([`.github/workflows/release.yml`](.github/workflows/release.yml)) on GitHub-hosted runners, from the version tag
`vX.Y.Z`, without a long-lived registry token. Each
[GitHub release](https://github.com/evvahub/partner-sdk-go/releases) holds the release files and
their CycloneDX SBOM, each with a build-provenance attestation signed through Sigstore.

**Build attestations.** The release holds the source archive of the tag (`evva-partner-sdk-go-X.Y.Z.tar.gz`) and the
SBOMs of both modules. With the [GitHub CLI](https://cli.github.com):

```sh
gh release download vX.Y.Z --repo evvahub/partner-sdk-go
gh attestation verify evva-partner-sdk-go-X.Y.Z.tar.gz --repo evvahub/partner-sdk-go \
  --signer-workflow evvahub/partner-sdk-go/.github/workflows/release.yml
```

The same command verifies each SBOM (`evva-partner-sdk-go-X.Y.Z.cdx.json`, `evva-partner-sdk-go-evvawt-X.Y.Z.cdx.json`,
CycloneDX 1.6). 0.1.0 was published before this workflow existed: the checksum database is what verifies it.
