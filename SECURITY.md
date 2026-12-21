# Security Policy

## Supported Versions

We actively provide security updates for the latest major release of `Beskar.Leases`.

## Reporting a Vulnerability

We take the security and correctness of `Beskar.Leases` seriously. If you discover a potential SQL injection, fencing-token bypass, race condition, or access-control issue, please do not disclose it publicly via GitHub issues. Instead, follow this process:

1. **Private Report:** Submit a private vulnerability report via [GitHub Security Advisories](https://github.com/Beskar-Libraries/Beskar.Leases/security/advisories/new).
2. **Details to Include:**
   * A description of the issue and affected package(s).
   * Potential impact and attack vector.
   * Steps to reproduce or a minimal Proof of Concept (PoC).
3. **Response Time:** You can expect an acknowledgment of your report within 48-72 hours.

## Our Approach to Security Changes

As with all contributions to this project:
* The maintainer reserves the **exclusive right** to determine if a reported issue constitutes a security vulnerability.
* We reserve the right to accept, reject, or modify any proposed security patches or PRs.
* Any security-related PRs submitted without prior private discussion may be closed to prevent public disclosure of the exploit.

## Best Practices for Users

When deploying **Beskar.Leases** in production:
* Enforce monotonic `FencingToken` checks on downstream storage systems using `FencingGuard` or database version checks so paused zombie lease holders cannot overwrite newer writes.
* Configure `WithExpirySafetyMargin(...)` and observe `ILeaseHandle.LostToken` inside every long-running critical section.
* Protect database and MQTT broker credentials and restrict break-glass `ForceRevokeAsync` and `RevokeByOwnerAsync` calls to authenticated administrative paths audited via `Beskar.Leases.Audit`.
* Run the Roslyn source generator within a controlled build environment and keep packages up to date.

---
*Thank you for helping keep Beskar.Leases secure.*
