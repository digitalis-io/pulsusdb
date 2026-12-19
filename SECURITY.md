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

## Cryptography

TLS uses rustls with the `ring` provider. It is not a FIPS-validated module. Cloud credentials come
from the environment or workload identity and are never logged.
