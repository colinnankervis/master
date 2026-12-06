## Project instructions

- `masterd`, the supervisor. One process on a game host. No public game port. `masterd.c` is the program. `build/masterd` is the binary. It does not link a ruleset.
- When `core_daemons=yes` it spawns simulation, communication, and message for a game. Those children always run together. `core_daemons=no` starts none of them. When `agent=yes` it spawns `agenthost`. That child may be the only one on this host and does not receive their memfds. The keys `pair` and `triple` are refused. This process does not spawn a map daemon, a lock daemon, or the simulation's threads.
- It creates the control memfd, the queue-slab memfd, and the scaffold memfd, and does not map them. The game listener is passed to communication. The store directory is passed to simulation as `--map`. Protocol layouts stay in the protocol repository. Fd 9 is the queue slab and fd 16 is the scaffold, in simulation and communication. Message receives neither. Fd 5 is unused. Spawn is `docs/architecture/master-daemon.md`.
- `config/etc-gamed/` holds the samples for `gamed.conf`, `masterd.cnf`, and `control.key`. `config/game-root/game.conf` is the per-game sample. `config/start-up/` holds the OpenRC, sysvinit, and systemd samples. `config/logrotate.d/` is the rotate sample. Passwords and the control key in the samples are placeholders.
- `docs/architecture/master-daemon.md` binds the daemon. `docs/etc-gamed.txt` is the host directory. `docs/logging.txt` is the stderr directory and the rotate rule. `docs/start-up.txt` is how a launcher starts `gamed`.
- Create applies the game tables from `masterd.c`, then calls `core.grant_game_accounts`. The procedure and the grants belong to historian. This repository does not restate them. The agent key file is `agent/<name>.key`, three lines, written only while a port is published.
- `docs/architecture/ruleset6.md` is that role. `core.hosts.core_daemons_supervise` is 1 when `core_daemons=yes`.

## Branch rules

- Work on `code`. That branch is the source of truth for the programs and the notes. Update markdown there.
- `docs` is the branch the Grok.com web UI pushes. A session may add markdown under `docs/architecture` there. `merge-to-main.sh docs` merges that branch into `main`. `merge-to-main.sh code` merges `code` into `main`. Then `sync-lanes.sh` brings `main` back into `code` and `docs`.

## Architecture notes

Each decision has one owner. Another repository keeps a note only when that process does something the owner does not already say.

| Decision | Owner |
|---|---|
| Frame layouts, action ids, result codes | protocol |
| Movement, harvest, affordances, the store, the entity set | ruleset |
| Tick, queue, save thread, which export runs | simulation |
| What is extracted and sent on a session | communication |
| Drawing and keys | client |
| Readout and the script worker | agent |
| Tables and grants | historian |
| Process spawn and game.conf | master |
| Shared maps and desires, once those exist | message |
| Utility to create map-trees and stores | map_creator |


This repository owns master. Do not restate another owner's decision. Do not move or delete architecture notes unless this session was asked to sort documents. An unbuilt phase stays.

