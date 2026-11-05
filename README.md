# master

gamed, the supervisor. Sources are at the repository root. `docs/architecture/` is the daemon design.

Lanes:

- `main` is the integration branch.
- `code` is the working branch and the source of truth.
- `docs` is the branch the Grok.com web UI pushes. A session may add markdown under `docs/architecture` there. `merge-to-main.sh docs` merges that branch into `main`. `merge-to-main.sh code` merges `code` into `main`. Then `sync-lanes.sh` brings `main` back into `code` and `docs`.
