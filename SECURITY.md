# Security Policy

## Secrets

- Never commit `.env`, database dumps, logs, cookies, proxy credentials or server addresses.
- Deployment scripts generate local random credentials; rotate them after any suspected disclosure.
- Keep MySQL and Redis on the internal Compose network.
- Use HTTPS and `GPT_WEB_COOKIE_SECURE=1` whenever the Web service is exposed outside localhost.

CI runs a high-confidence secret scan, but it does not replace human review or GitHub secret scanning.

## Reporting

Do not open a public issue for a vulnerability or exposed credential. Use a private GitHub security advisory for this repository, or contact the repository owner through an already established private channel.

Include affected versions, reproduction steps, impact and any suggested mitigation. Do not include real production credentials or personal data in the report.
