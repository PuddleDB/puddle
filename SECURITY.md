# Security policy

## Supported versions

Security fixes are provided for the latest release line of the `@puddledb/*` packages. If you run an earlier version, upgrade to the latest release when a fix is available.

## Report a vulnerability

Submit a private report through [GitHub Security Advisories](https://github.com/PuddleDB/puddle/security/advisories/new). If you cannot use GitHub's private reporting form, email [hello@protos.rip](mailto:hello@protos.rip). Keep vulnerability details out of public issues, pull requests, and discussions while the report is under review.

Include enough information for the maintainers to reproduce the issue safely:

- The affected `@puddledb/*` package versions, runtime version (Node.js or Bun), and storage backend (S3-compatible or GCS).
- A minimal reproduction script and SQLite operations triggering the behavior.
- The observed behavior, expected behavior, and potential impact.

Remove credentials, bucket names, signed URLs, and production data from reports and attachments. Test only buckets and applications you own or have permission to assess.

Maintainers will review the report privately and coordinate disclosure with you.
