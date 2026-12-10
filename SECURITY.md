# Security Policy

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues.

Instead, report them privately via [GitHub Security Advisories](https://github.com/dorobot-org/arp-sdk/security/advisories/new) on this repository. Include:

- Affected component (`arp-sdk`, `robot-gateway`, `mcp-adapter`, `ws-adapter`) and version/commit
- Reproduction steps or proof of concept
- Expected impact (e.g., authentication bypass, lease/fence bypass, unintended motion trigger)

We will acknowledge receipt and coordinate a fix before public disclosure.

## Safety Scope

- `arp-sdk`, `robot-gateway`, and `mcp-adapter` enforce software-layer authorization, session leases, capability pins, and stop-proof rearming, **not** functional safety (ISO 13849 / IEC 61508).
- Always keep an independent physical emergency stop (e-stop) accessible whenever operating real robot hardware.
- Never bind `mcp-adapter` or `robot-gateway` to untrusted network interfaces without external transport security and authentication; by default `mcp-adapter serve` refuses non-loopback hosts.
