# Security policy

## Supported versions

We support the newest patch release of each of the two newest minor release lines. Security fixes
ship as patch releases of those lines, free of charge.

## Reporting a vulnerability

Please do not open a public issue. Report it privately, in either of these ways:

- GitHub private vulnerability reporting: the "Report a vulnerability" button on this repository's
  Security tab.
- Email: security@pulsusiq.com.

Include what you can of the following: the affected version, the configuration, the steps to
reproduce, what an attacker gains, and any proof of concept.

## What happens next

We reply to your report, with our assessment, and aim to release a fix within these times:

| Severity | Reply | Fix |
|---|---|---|
| Critical | 2 working days | 7 days |
| High | 2 working days | 30 days |
| Medium | 5 working days | 90 days |
| Low | 5 working days | the next normal release |

## Disclosure

Disclosure is coordinated with the reporter. Every fixed vulnerability gets a GitHub Security
Advisory with a CVE, published with the fix. We credit reporters who want it.

## EU Cyber Resilience Act

The manufacturer is DIGITALIS.IO LIMITED, 124 City Road, London, England, EC1V 2NX.

We notify actively exploited vulnerabilities and severe incidents through the single reporting
platform: an early warning within 24 hours, a notification within 72 hours, and a final report
within 14 days of a corrective measure being available (one month for an incident). We tell users
about the vulnerability and the fix. We keep vulnerability-handling records for the support period.

## What every release carries

Each release has these files attached:

- `security-report.md` and `security-report.json`: the vulnerability counts for the source, each
  image and each binary, the Rust advisories, the secrets scan, the licences, the CodeQL alerts open
  at the tag, and the rebuild check. A short form is in the release notes.
- `pulsusdb-<version>.openvex.json`: an OpenVEX statement for each accepted vulnerability found in
  the release.
- SBOMs of the source, each image and each binary, in SPDX, CycloneDX and syft form
  (`sbom-*.json`), and their vulnerability scans (`grype-*.json`).
- `THIRD-PARTY-LICENSES.md` and `licences.json`: the licence texts and inventory.
- `SECURITY-SHA256SUMS`: the SHA-256 of each of these files.

The image is signed with cosign (keyless) and carries SLSA build provenance and an SPDX SBOM
attestation.

## Cryptography

TLS uses rustls with the `ring` provider. It is not a FIPS-validated module. Cloud credentials come
from the environment or workload identity and are never logged.
