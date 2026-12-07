# Security policy

## Release status

No public release or supported security-maintenance version exists yet;
`0.1.0.dev0` is development software. Do not depend on it as a security
boundary or an application-level sandbox.

## Reporting security issues

Please report sensitive findings privately to the project maintainer, using
the repository's private vulnerability reporting feature **if it is
enabled** or an established private maintainer contact. If neither is
available, request a private channel from the maintainer without publishing
vulnerability details or credentials. Include affected revision/version,
OS/Python version, a description of the observed behavior, impact, and
non-sensitive reproduction information. Do not include real user data,
tokens, keys or third-party secrets. No response-time SLA is promised.

## Trust and resource boundaries

- Submit only trusted importable functions and trusted, pickleable values.
  Python serialization and process spawning are not isolation from
  malicious code. Workers run with the application's execution privileges.
- The queue and worker budget bound owned task counts, not bytes, CPU
  consumption, native threads, child processes created by tasks, or
  unbounded upstream producer traffic. Enforce real limits externally and
  bound input/body sizes before submission.
- A caller timeout or disconnect does not necessarily stop computation;
  non-idempotent work may have side effects even after the caller leaves.
  Shutdown drains tracked backend work and can block on a hung worker;
  use an external process supervisor for recovery.
- FastAPI error translation is not authentication, authorization or
  general HTTP rate limiting. Only use proactive disconnect handling
  after the complete request body is consumed and while the adapter owns
  the receive channel exclusively.
- Inspection reads local resource information; review diagnostic output
  before sharing it outside the application environment.

The library does not require Docker daemon access or elevated privileges.
See the [execution design](docs/design/03-execution.md) and
[FastAPI guide](docs/fastapi.md) for operational constraints.
