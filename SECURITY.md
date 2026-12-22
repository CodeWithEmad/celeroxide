# Security

Please report vulnerabilities privately through
[GitHub](https://github.com/CodeWithEmad/celery-stalk/security/advisories/new), not in a public
issue. Only the latest release gets fixes.

The HTTP server has no authentication and no TLS. `/metrics` shows task names, hostnames and
queue names, so don't expose it to the internet.
