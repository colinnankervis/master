# Ruleset 6 (master)

Phase 2: aware of the team_map column and the team and team_member tables.

Phase 3: `core_daemons` is the supervisor role for the co-located game children.
`core_daemons` is a key in the topology file, read once at startup, the same way as `agent`. `core_daemons=yes` starts simulation, communication, and message together. `core_daemons=no`, or a missing line, starts none of them. `agent=yes` starts `agenthost` and may be the only role on that host. One game can run all four children, the core daemons without the agent, or the agent by itself. A later child that shares this lifecycle is added to this role. A service that can run on its own host gets its own key, as `agent` does. The keys `pair` and `triple` are refused. A token other than `yes` or `no` is refused.
The master creates two memfd rings per game, initializes them, and passes the descriptors. Fd 7 is message to communication. Fd 8 is communication to message. Communication receives `--bus-read-fd 7` and `--bus-write-fd 8`. Message is started in the game directory with `--database`, `--read-fd 8`, and `--write-fd 7`. It does not receive the supervisor socket, the control region, the map, or the listen socket. Its stderr is the log named `message`, in the same directory as the other children. Communication's working directory is the game directory. Start does not require `<game>/comm`.
The message binary is resolved at startup with the other two: `MESSAGE`, the supervisor `message=` key, `--message PATH`, then `message` beside this executable, then `/usr/local/bin/message`. A missing binary fails startup. An agent-only host does not require it.
If any of the three dies, the master stops the other two and respawns all three. `core.hosts.core_daemons_supervise` is 1 when `core_daemons=yes`.
The unbuilt scaffold phase still spawns these three children. The master creates the queue slab on fd 9 and the scaffold on fd 16, and does not pass leaf policy. Message still receives neither. The descriptors are `protocol/docs/architecture/scaffold.md`.

The master's own SIGHUP still restarts the three children. It does not re-read `core_daemons` or `agent`. Wire value 13 is refused. Message learns who is on a team from subscribe slots that communication posts at bind.
