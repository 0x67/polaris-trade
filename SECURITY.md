# Security policy

## Reporting a vulnerability

Report a vulnerability through GitHub's private reporting: open the [Security tab](https://github.com/0x67/polaris-trade/security) of this repository and choose "Report a vulnerability". The report is visible to the maintainers only. Please do not open a public issue for it.

Include the affected crate and version, what an attacker can do, and the steps or input that show it. A capture or a stream file that triggers the problem helps most for the parsers and format readers.

## Supported versions

Security fixes go to `main` and are part of the next release. Only the latest release is supported, and earlier tags are not patched. The crates in the workspace share one version, so the latest release is the latest `vX.Y.Z` tag.
