# Agent Guide

Read the root README and the source files relevant to the task. Use docs/CONTEXT.md for domain terms and docs/CURRENT_PROJECT_AUDIT.md for the verification boundary.

- Python 3.13 or later. Run `python -B -m unittest discover -s tests` before publishing behavior changes.
- Use loopback simulations for automated tests. Never exercise a live seller account or publish an artifact without the owner's explicit authorization.
- Keep seller files, tokens, marking codes, local approvals, exports, and SQLite state out of Git.
- Inventory history is scoped by API environment and warehouse. Keep identity and readback checks in place when changing any write path.
- Use English project documentation. Commit intentional changes after verification. Consult the global architecture and verification workflows for consequential changes.
