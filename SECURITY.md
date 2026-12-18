# Security Policy

## Credential and Secret Handling

- Never commit access tokens, Personal Access Tokens (PATs), connection strings, passwords, or service principal secrets to this repository.
- Microsoft Fabric notebooks in this repository obtain short-lived tokens dynamically at runtime via `notebookutils.credentials.getToken("pbi")` and must never use interactive prompts (`input()`, `getpass.getpass()`).
- CI enforces automated secret/token pattern scanning on every push and pull request.

## Reporting a Vulnerability

If you discover a security issue or accidental credential exposure in this repository, please open a private security advisory on GitHub or contact the repository maintainer directly before disclosing publicly.
