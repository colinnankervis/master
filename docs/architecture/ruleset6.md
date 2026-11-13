# Ruleset 6 (master)

Phase 2: aware of belief_map column and team/team_member tables.

Phase 3: the triple.
Config key `triple` causes the master to spawn the message process as a sibling of simulation and communication.
Master creates two memfd rings per game (comm→message, message→comm) and passes the fds.
SIGHUP (or equivalent control opcode) tells the message process to re-read the team tables; no full game restart is required for team or membership changes.
stderr is captured and placed under /var/log/gamed when the master runs as a daemon, same as the other children.
The message process is mandatory; a game is incomplete without it.
