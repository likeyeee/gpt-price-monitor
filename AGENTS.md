# Engineering Guide

- Read `README.md` and `docs/ARCHITECTURE.md` before changing data flow or deployment.
- Treat collection frequency, Redis locks, request gaps and cooldowns as safety-critical behavior.
- Never add production `.env`, database files, dumps, logs, proxy lists, host addresses or credentials.
- Keep MySQL schema changes idempotent and update both the initialization SQL and runtime compatibility checks.
- Preserve root-path localhost deployment and configurable HTTPS/subpath cookie behavior.
- Run compileall, unittest, secret scan, Compose config validation and Docker build before publishing.
- Prefer minimal compatible changes; document deployment, schema and collection behavior changes.
