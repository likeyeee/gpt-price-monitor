# Contributing

1. Create a focused branch from `main`.
2. Keep production data and secrets outside the repository.
3. Preserve the shared Redis locks, platform rate limit and cooldown behavior.
4. Run the validation commands documented in `README.md`.
5. Explain behavior, deployment and schema changes in the pull request.

Public API, database schema, authentication, collection cadence and external request behavior are compatibility-sensitive. Changes to these areas require a rollback plan and migration notes.
