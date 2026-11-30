masterd
=======

masterd is the supervisor. It is the parent. One process on each game host. It has no
public port. It talks to the LAN. When `core_daemons=yes` it spawns
simulation, communication, and message for a game. Those children always
run together. `core_daemons=no` starts none of them. When `agent=yes` it
spawns `agenthost`, and that may be the only child on this host.
A host may run the core daemons and the agent, the core daemons alone, or the
agent alone. The keys `pair` and `triple` are refused. The rings are
`docs/architecture/ruleset6.md`.
It does not spawn a map daemon or a lock daemon.

The name `sim_engine` is retired. This program is masterd, the supervisor. The
name `sim_worker` is retired too. Scheduled, spurious, and
player-event work are threads inside the simulation daemon. The
master does not spawn those threads.

Protocol layouts live in the protocol repository. The listener this
process opens for the web is the control protocol. The view protocol
is a separate document. The shared-memory header is a protocol
header. This file does not enumerate its bytes.

The plane host and the worker live in the agent repository.
`agentworker` is a client of the communication daemon. When
`agent=yes` this process spawns `agenthost` and reaps it.
That child does not receive the core_daemons memfds.

Devuan starts services with OpenRC or sysvinit. A systemd unit is the
same idea on a host that uses systemd. In every case the launcher
runs the program in the foreground and sends SIGTERM to stop it and
SIGHUP to reload it. The program detaches itself only when a person
asks it to with --daemon. `docs/start-up.txt` is the procedure. The
samples are `config/start-up/`.


Startup
-------

It reads `/etc/gamed/gamed.conf`. That file defines the topology.
If the file is missing or the
peer list is empty, it does not open the control listener. Once
that listener is open, the logging thread registers this host in
`core`: host id, display name, address, and heartbeat. It then
refreshes that timestamp about once a minute, and the timestamp of
every game whose core_daemons are still alive. The games list treats a
heartbeat older than a minute as stale, so the first write happens
before that wait. On a clean shutdown the last heartbeat is left
as it stands. Each game keeps its published port, and the
live games are marked stopped. The list drops the host
when that timestamp is a minute old.

Process startup opens the logging connection, then the control
listener, before any child exists. The core_daemons are spawned when this host
accepts a game.


Control listener
----------------

TCP, bound to the address in the topology file. Peer allowlist from
that file, not from `core`. Messages carry a key shared with PHP.
That key is how the admin pages create, start, stop, restart, and
delete a game. The master reads it from `/etc/gamed/control.key`,
mode 0400. PHP reads the same digits from the `[control]` section
of `gameweb.cnf`. Both files hold the secret: the master does not
read the PHP credential file, and the web server cannot read
`control.key`. The value is 32 bytes, stored as 64 hex digits on a
`key=` line. `openssl rand -hex 32` prints those digits. The master
refuses all zeros and refuses control messages while the file is
absent. The daemon re-checks the role in `core` and the catalog
state.

This is the supervisor's listen socket. `--listen` names it. The
topology file supplies the bind address and the peer allowlist. The
accept thread owns the socket. A client is another process: the web
host, or an allowlisted peer.

Opcodes are `create`, `start`, `stop`, `restart`, `delete`,
`create-agent`, `delete-agent`, `start-agent`, `stop-agent`,
`restart-agent`, and `reload-teams`. `create-family` and
`delete-family` are gone. Wire values 8 and 9 stay unused.
Start-agent, stop-agent, and restart-agent stay 10, 11, and 12.
`reload-teams` is 13. `read-config` is 14. It is not a catalog
opcode string. The accept thread reads
`<game_root>/<config_name>/<config_name>.conf` for the catalog id
when `host_id` is this process, and replies on the same socket.
The reply type is 0 with the file bytes, at most 65536, 1 when
the file is unavailable, or 2 when the actor is not an application
admin. Name lengths on the request are 0. It does not enqueue, does
not set `opcode`, and does not signal a child. `create-agent` and `delete-agent` may be
sent by a game master of that catalog id. `reload-teams` may
also be sent by that admin or that game master. It is a catalog
opcode, not an agent opcode. It signals the message child and
does not change catalog state. Enumeration of the bytes is
left to the control protocol in the protocol repository. The
payload is one `proto_control`, including `actor_user_id` after
the shared key. That id is the `core.users` id of the person who
asked. Zero is refused and the opcode is cleared. The first five
opcodes require `application_admin` = 1. The master reads that
flag through `core.user_is_application_admin`, a definer function,
and has no `SELECT` on `core.users`. Create-agent, delete-agent, and reload-teams
allow that admin or a row in
`core.membership` with
`member_role` `master` for this catalog id. Anything else is
logged as a refused role, the opcode is cleared, and the game is
not marked failed. A database error on the role check does the
same. A login hint cannot parse as one of these. `delete` is the
teardown request. The master writes `destroy-requested`, stops
the core_daemons, drops that database, and then removes the catalog row.
That is the only drop.

The web inserts or updates the catalog opcode, sends one control
message, and closes the socket. It polls the row until `opcode`
is NULL. It does not advance the row and it does not hold the
connection open while it waits. `read-config` is the exception:
the socket stays open for one reply, and the catalog opcode is not
written. The listener is how that command
reaches this process.

A refused control connection is one line on stderr. It names the
peer and the check that failed: wrong peer, a peer that cannot be
read, timeout, short read, bad magic, bad version, bad size, bad
type, bad key, catalog id, or a name field that is too long. Bad
type is an opcode outside the live set. Wire values 8 and 9
are unused and refused. That
check closes the socket before the payload is read, so the
catalog opcode stays set. The
key stays off the line. If accept fails while the master is still
up, for a reason other than an interrupt, the accept thread logs
strerror and stops taking connections. The process keeps running.
A full control queue logs the catalog id from the body it already
read.


Create
------

The pending row names the game, the database, the config, and the
host. This master accepts it only if it is that host. It checks the
config name, joins `/home/gamed/<name>/<name>.conf`, rejects escape or a
missing file, and rejects a second ready game on that config name.
It creates the database, applies tables, grants the limited accounts,
allocates the core_daemons memory, spawns the children, publishes the port,
and only then marks the row ready. Failure marks the row failed and
closes any memory it allocated for that attempt.

DDL stays in this process, on the provisioning connection. Not in a
stored procedure. Not in a shell script. The accept thread does not
touch that connection. The control thread runs it after it has left
the signal path.

The grant is `CALL core.grant_game_accounts` with the catalog
database name, after the tables exist and before the row is marked
ready. This process does not issue `GRANT`. A failed call leaves
the database in place and marks the row failed. Delete is the drop.
The applied tables include `player_profile`, `agent_profile`,
`team`, `team_member`, `caste`, and `worker_slot`. There is no `family` table and no
`family_actor`. `communication_log` has `agent_id` and no
`family_id`. `agent_log` has `agent_id` and `caste_id` and no
`family_id`. `player_state` is not created. Profile rows are
edited by PHP. This process inserts `agent_profile` when it
creates an agent. This process does not alter a table that already
exists.


Catalog state
-------------

The master is the writer of `state`, `host_id`, `published_port`,
and `game_heartbeat`. PHP sets `opcode` and waits. The master
clears `opcode` when it finishes the row, on success and on
failure. A successful delete removes the row, so there is no
opcode left to clear. The control message is not stored. At
startup, ready and failed rows for this host, or with no host yet,
are marked stopped. The published port stays. No core_daemons are running.
Start runs only from stopped, so a failed row left as failed cannot
be started. pending stays pending so create can be sent again.
destroy-requested stays so the next delete can finish the drop.
An opcode still set on a row whose `host_id` is this host or NULL is
then cleared. The admin can send the command again. The
states are `pending`, `ready`, `stopped`, `failed`, and
`destroy-requested`.

`create` runs from `pending`. Success allocates the memory, spawns
the core_daemons, publishes the port, sets `ready`, and clears `opcode`.
Failure sets `failed`, clears `opcode`, and closes any memory
allocated for that attempt.

`start` runs from `stopped`. When the row already has a published
port, success binds that port. A row with an empty port takes the
lowest free port in the range, and that number is what gets stored.
Success sets `ready` and clears `opcode`. Failure sets `failed` and
clears `opcode`. Once a port has been stored, it stays on either
result.

`stop` runs from `ready`. The master signals the three children, reaps
them, closes their memfds, sets `stopped`, and clears `opcode`.
The published port stays. The database stays. The communication process
deletes every `active_player` row before it exits.

`restart` runs from `ready`. It is the same replacement as SIGHUP
for that game's core_daemons: stop the children, release the memory, reread
the game config, allocate new memory, and spawn again. The new
communication process deletes every `active_player` row again
before it accepts a client. Success leaves the row `ready` and
clears `opcode`. Failure sets `failed` and clears `opcode`.

`delete` is accepted from `ready`, `stopped`, or `failed`. The
master sets `destroy-requested`, stops the core_daemons if they are alive,
releases the memory, drops the database, and only then removes the
catalog row. A row already in `destroy-requested` is the retry of
that drop. No other opcode drops a database. Failure of a delete
sets `failed` and clears `opcode`. The published port stays
until the row is removed.

The drop is `DROP DATABASE IF EXISTS` for that catalog database
name. The row is removed by `CALL core.remove_game_row`. That
procedure deletes one row that is still `destroy-requested` with
opcode `delete`, and only after the database is gone. It does not
drop the database. Membership on the row goes with it. Dropping
the database does not revoke the grants for that name. The next
create calls the grant procedure again.

`create-agent` is accepted while the game is `ready`, `stopped`,
or `failed`. The master writes the key while `published_port` is
set. Stop and failure leave that column set, so a stopped game
still has its port. A row whose port is still empty clears the
opcode, draws no key, and leaves the state as it is. When the
port is set, the master draws 32 bytes with `getrandom`, stores SHA-256 of those bytes as 64 lowercase hex
characters in `agent.key_hash`, and inserts `agent_name` with
`config_name` equal to that name. Before it draws the key it
refuses the name when
`<agent_name>.key` is already in the agent directory. Key files stay `<name>.key`. A file left
from an earlier row is enough. Both cases log
`catalog <id> agent name taken`, clear the opcode, and insert no
row. The master inserts `operator_audit` with action `create-agent`,
target the database name, and outcome `name-taken`. The actor is
the host id. Any other create that clears the opcode without
leaving the row uses outcome `refused`. PHP inserts outcome `ok`
only after the agent row is visible. It creates
`/home/gamed/<config_name>/agent` mode 0700, owned by the user
this process is running as, and writes `<agent_name>.key` mode
0400. The file is three lines:

    key=<64 lowercase hex digits of the raw 32 bytes>
    host=<core.hosts.address of the core_daemons host>
    port=<published port>

`host` is `core.hosts.address` for `catalog.host_id`, the core_daemons
host. `port` is the game's published port. The
game keeps that port across stop, failure, and a later start.
Restart binds it again. The master leaves the key file as written. The hash in the table is SHA-256 of
the raw bytes, not of the hex text. The write uses a temporary
`.<agent_name>.key.tmp`, fsync, then `rename`. After
the agent row is inserted, and before `rename`, it inserts
`agent_profile` with that `agent_id` and the same `agent_name`.
`belief_map` stays 0. If that insert fails, the agent row
is deleted and the temporary file is removed. If the agent insert
fails, the temporary file is removed and the opcode is cleared.
Errno 1062, a duplicate `agent_name`, is the same log line. Other insert and
delete errors log the mysql errno and not the statement text,
because that text can echo the hash. If `rename` fails, the row
is deleted and the temporary file is removed only when that
delete succeeds. A hash is not left
without its file. The catalog state is not changed and the game
is not marked failed. The raw key is not logged and is not
returned to PHP. A later options file may be `<agent_name>.conf`.
This cut does not create one.

`delete-agent` uses the same states. It deletes the agent row and
unlinks `<agent_name>.key`. `agent_profile` goes with the foreign
key. A missing file is success. If the
unlink fails for another reason, stderr names the path, the game
is not marked failed, and the opcode is still cleared. It does
not look for an options file. A live socket is not kicked.
Deleting the agent cascades `caste` rows. The host still drops
those sockets.


Port
----

The topology file names the game-port range as a base and a count.
`game_port_base=9000` and `game_port_count=100` are ports 9000
through 9099. The master that binds a port is the one that publishes
it. The admin does not pick it. PHP does not write it.

The first successful create or start of a game takes the lowest
port in that range that is not already stored on any catalog row.
It binds the communication listener to that port and only then
writes `published_port`. If the bind fails, it tries the next. If
the range is exhausted, the command fails, the row is marked
`failed`, and `opcode` is cleared.

A later start or restart binds that stored port and no other. If
that bind fails, the command fails and the column stays. A stored
port outside the topology range fails the start the same way,
without listening. Stop, failure, and a master restart leave the
column set. The listener is closed on stop. Delete removes the
row, and that frees the number.


Shared memory
-------------

The master allocates the game's memory after the config is resolved
and before the children are spawned. There is one anonymous memfd for the control region, and one
anonymous memfd for the map. It also creates the two message rings. Those descriptors are `docs/architecture/ruleset6.md`. The config must name `ruleset_name`
and `root_store_location`. An empty value counts as missing. The master
leaves `agent-control` unread. Communication dials that `host:port` for GM commands.
The master reads that `root_store_location` line, resolves it under `<game>/sim/`,
and opens the descriptor. The
simulation loads the bytes. A file that omits either key does not
spawn. The master stops that game: it reaps the core_daemons, sets the
catalog row to `stopped` and clears the opcode. The published
port stays.
The logging thread inserts one `operator_audit` row. `actor` is
the host id, `target` is the database name, `action` is `config`,
and `outcome` is `no_ruleset`, `no_map`, or `no_ruleset_map`.
`actor_user_id` stays null. A failure to insert is a line on
stderr and is retried. The game stays stopped.

Every memfd is `O_CLOEXEC` in the master. The master does not map
the region and does not take its locks. It holds the descriptors
until the three children have been reaped, then closes them. The last
close drops the pages. A name in the filesystem is not used.

The control region holds the ready word, one action queue per
session, one `proto_enter` annex beside each queue, and the process-shared mutexes, condition variables, and
one rwlock per map slot. Communication writes that annex under the
session mutex when it queues ENTER. The game listen backlog is the session
cap. Those locks are bytes in the mapping. Simulation and
communication include the protocol header, so each lock is an
offset. Message does not map this region. Nothing looks the locks
up by name, and no lock process sits on the path.

Spawn file actions `dup2` the descriptors onto the fds named in the
child's command line and close the originals. The same actions set
the simulation working directory to `<game>/sim` and the
communication working directory to `<game>/comm`. The master's own
working directory stays `/`. Start requires both directories and
does not require `agent`. The control memfd is
fd 4. This version passes one map memfd on fd 5. A master that has
not yet learned that map's size creates the memfd empty. The
simulation `ftruncate`s it, publishes the size in the control
region, and only then publishes ready. The communication daemon
maps the published size after it sees ready.

The simulation is the only initializer. If any of the core_daemons
exits, including when simulation exits before ready, the master
stops the others, reaps all three, closes the descriptors, and
discards the region. A later attempt gets new descriptors.

This version does not add a map after the core_daemons are up. The map named
in the config is already a descriptor at spawn. The children do not
connect to each other.

The unbuilt scaffold creates two empty memfds instead of the one
map memfd on fd 5. Fd 9 is the queue slab. Fd 16 is the scaffold.
Both are `dup2`'d onto those numbers in simulation and in
communication. Message does not receive them. The master does not
map them, does not `ftruncate` them, and does not pass a leaf
policy. Fds 3, 4, 6, 7, and 8 stay. The layout is
`protocol/docs/architecture/scaffold.md`.


Spawn
-----

posix_spawn is how each child starts. `--daemon` forks once, at
startup, before any thread exists. The master does not fork to make
a child. A forked copy of this process would not be a fresh
simulation or communication program.

The simulation receives the resolved config path, the game database
name, `--control-fd 4`, `--map-fd 5`, and `--supervisor-fd 3`. The
communication child receives the port, the database name, the same
fd flags, and `--config`. Children do not re-read the
catalog to discover their config. An operator does not type this
command line. The master builds it.

Each child also receives its end of a unix socketpair on fd 3, the
supervision socket. The master keeps the other end. It is not the
game port and not the control listener.

The spawn attributes are set on every call. A NULL attribute
pointer inherits the master's mask and dispositions.
posix_spawnattr_setsigdefault resets SIGHUP, SIGTERM, SIGINT, and
SIGCHLD to SIG_DFL in the child. posix_spawnattr_setsigmask gives
the child an empty mask. The child then installs PDEATHSIG in its
own main. A hand-rolled fork plus exec would have to reset
dispositions in the child before exec, and a signal delivered in
that gap would run the master's handler in the child.

posix_spawn does not pass the master's entire environ. The master
passes a short list. PATH is on it, so a child that execs a helper
can find it. HOME, database passwords, and the credentials for
anything the master talks to stay in the master. A child that needs
a secret of its own reads it from a file the master opened and
passed, not from a copied environment.

A restart passes the same config path again. SIGHUP re-reads the
supervisor config and that game file, stops the core_daemons, closes the
old descriptors, allocates new ones, and spawns the core_daemons again.


1. Become the daemon before any child exists
---------------------------------------------

Children are born with PR_SET_PDEATHSIG set to SIGTERM. If their
parent exits, the kernel delivers SIGTERM to each child. The process that
calls posix_spawn must be the process that stays alive. Each child
installs that in its own main. If getppid is 1 at startup, the
parent is already gone and the child exits 1 before it starts.

Detach, call setsid, chdir, and set the umask at startup, and only
then accept games. A fork after the children exist, including the
second fork of the old double-fork recipe, makes the original parent
exit. PDEATHSIG then kills the children. One process is the daemon
for its whole life. The children do not detach. A fork inside a
child would make the master the wrong parent.

chdir to / or to a directory that is supposed to stay mounted. umask
027, or 022, so files do not depend on the shell that started the
process. Drop root, if the process had it, before the first spawn,
so the children are not root either. Set RLIMIT_NOFILE high enough
for the listen socket, the supervision sockets, and the memfds.
Time the shutdown wait with CLOCK_MONOTONIC, so a step of the wall
clock does not stretch or skip the deadline.


2. One thread receives signals
------------------------------

The daemon has socket threads and a logging thread, so the kernel
may deliver a signal on any of them. Before those threads are
created, block SIGHUP, SIGTERM, SIGINT, and SIGCHLD with
pthread_sigmask. One control thread takes them with sigwait or
signalfd. That wait records the request. Stopping the core_daemons, a
respawn, and a database call run on the control thread after it has
left the signal path.

A handler that stops children, calls malloc, printf, or a database
client is not async-signal-safe. Those calls belong on the control
thread.

SIGPIPE is the exception. Set it to SIG_IGN for the whole process.
A peer that closes its socket would otherwise kill the daemon on the
next write. The write returns EPIPE, and the socket thread
reconnects or accepts the next connection.


3. SIGTERM, SIGHUP, and SIGCHLD
-------------------------------

SIGTERM is a clean shutdown. The control thread stops accepting new
frames, joins the logging thread, signals the three children of every
game to stop, waits until they have been reaped, and closes their
memfds. It then sends SIGTERM to each plane host this process
spawned, waits the same reap budget, and sets those rows'
`agent_state` to `stopped`. An agent-only master does not sweep
game state. SIGINT does the same thing when the program is
attached to a terminal. A second SIGTERM during that wait takes the
kill path the stop already has. If the master crashes, PDEATHSIG
still delivers SIGTERM to the children, so a crash does not leave
them behind.

SIGHUP replaces games. It does not re-read `core_daemons` or `agent`, and
it does not signal a plane host. It does not re-exec the master, and it does
not ask a child to re-read the game file in place. The shared
memory was allocated by the parent. The control thread marks the
game stopped, signals the three children, waits for those pids, closes the
old memfds, rereads the supervisor config and the game file,
allocates new memfds, and posix_spawns the three children again. A
re-exec of the master would keep the same pid, so PDEATHSIG would
not fire, but every thread would disappear under the children. A
core_daemons that exit immediately get a backoff. Bad core_daemons must not
become a tight spawn loop.

SIGCHLD means a child changed state. Signals coalesce: one SIGCHLD
can cover several exits. The control thread loops waitpid(-1,
WNOHANG) until no child is ready. The shutdown path also waits for
those pids. One owner calls waitpid. If the shutdown path and the
signal thread both reap, one of them steals the status and the other
thinks the child is still alive.

The three children are one lifecycle. An unexpected exit of any child stops
the other two. All three are reaped, the old region is closed, and they
are respawned onto new descriptors with the same backoff. An exit
requested by SIGTERM is reaped and not respawned. An exit requested
by SIGHUP is the replacement above, not a crash.

Leave SIGCHLD delivered. Ignoring it makes Linux discard the status,
and the master then cannot tell a crash from a shutdown it asked for.


4. What the child inherits
--------------------------

Every socket, log file, and memfd the master opens is O_CLOEXEC.
The exceptions are the memfds and the supervision socket end that
this child is supposed to receive. The spawn file actions dup2
those onto the fds in the command line and close the originals. A
child that inherits the listen socket keeps it open, and a reconnect
in the master is not the last user of the old connection.

The child's command line is built by the master. A missing flag
makes that child print a usage line and exit 2.


5. Environment variables
------------------------

A flag on the master overrides the matching variable. The variable
overrides the file found beside the executable, which overrides the
path compiled in.

    SIMULATION
        Absolute path to the simulation binary. The master looks
        here, then beside its own executable, then the compiled
        default. --simulation on the master wins over this variable.

    COMMUNICATION
        Absolute path to the communication binary. The same search
        applies. --communication wins over this variable.

    PATH
        Passed through so a child that execs a helper can find it.
        Keep it short. The master does not search PATH for the
        simulation or the communication binary. Those paths are
        absolute.

    AGENT_HOST
        `agenthost`, used when `agent=yes`. `--agent-host` wins.

    AGENT_WORKER
        `agentworker`. `--agent-worker` wins.

    AGENT_CORE
        `agent.core`. The master checks that the file is readable.
        `--agent-core` wins.

    AGENT_CNF
        MariaDB option file for the plane host. The default is
        `/etc/gamed/agent.cnf`. `--agent-cnf` wins.

    AGENT_CONFIG
        One catalog `config_name` per line. The default is
        `/etc/gamed/agent.conf`. `--agent-config` wins. A missing
        or empty file does not fail startup. `start-agent` checks
        the line.

    SBCL_HOME
        The linkable runtime that saved `agent.core`. Required
        when `agent=yes`, and it must be non-empty. The master
        passes it to the plane host. The distro `sbcl` cannot
        load that core.

Each core_daemons child receives `PATH`. The plane host receives `PATH`,
`SBCL_HOME`, `AGENT_LISP_CORE`, and `AGENT_LISP_WORKER`. A launcher
exports the master's names in one place:
/etc/conf.d/gamed for OpenRC, the top of the sysvinit script, or
Environment= lines in the systemd unit. The same names appear in
all three. The files are in `config/start-up/`. `docs/start-up.txt`
is how they are installed.


6. Command-line flags
---------------------

These are the flags for the master. Paths from the command line win
over the environment. The topology file still supplies the control
listener's bind address and peer allowlist.

    --foreground
        Stay attached. This is the default, and it is what every
        init script uses. No setsid, no second fork. A terminal
        keeps its stdio. When stderr is already a file and
        /var/log/gamed is a directory, stdout and stderr move to
        masterd.<host_id>.log. A pipe stays a pipe.

    --daemon
        Detach. Allowed from a terminal when the operator wants the
        shell back. The parent prints the pid to stdout and exits 0.
        The child calls setsid and chdir("/"). Stdin goes to
        /dev/null. When /var/log/gamed is a directory, stdout and
        stderr go to masterd.<host_id>.log in that directory.
        host_id comes from the topology file. Each game's core_daemons then
        write simulation.<host_id>.<game_id>.log,
        communication.<host_id>.<game_id>.log, and
        message.<host_id>.<game_id>.log. game_id is the
        catalog id. Both streams share the file, so every line
        after detach is in the log. When the directory is missing,
        stdout and stderr go to /dev/null. Init scripts do not
        pass this flag. Passing it under start-stop-daemon
        --background or OpenRC command_background forks twice.

    --pidfile PATH
        Write the master pid and take an flock. A second start finds
        the lock held and exits. Remove the file on the clean
        SIGTERM path. Unnecessary when systemd or supervise-daemon
        already tracks the pid. Useful for a sysvinit script and for
        --daemon.

    --simulation PATH
        Simulation binary. Overrides SIMULATION.

    --communication PATH
        Communication binary. Overrides COMMUNICATION.

    --listen PATH
        The control listener. UNIX socket, or host:port. The accept
        thread owns this socket.

    --config PATH
        Optional file of the same settings. Flags override the file.
        SIGHUP rereads it, then replaces the core_daemons. The game config
        under /home/gamed is a different file.

    --cluster-name NAME
        Directory token. The default is `gamed`, also used when
        `CLUSTER_NAME` is missing or empty. The flag wins over the
        variable. The topology file is `/etc/<name>/<name>.conf`,
        the control key is `/etc/<name>/control.key`, and logs go
        in `/var/log/<name>/`. Children receive `--cnf` for
        `simulation.cnf`, `communication.cnf`, and `message.cnf`
        in that directory. The value is one path segment of
        letters, digits, `_`, and `-`.

    --user NAME
        Drop to this user and group before the first spawn, when the
        process was started as root. Ignored when already
        unprivileged. The service scripts in `config/start-up/`
        pass the user themselves. Use the flag for a root shell
        launch.

    --agent-host PATH
        `agenthost`. Overrides `AGENT_HOST`.

    --agent-worker PATH
        `agentworker`. Overrides `AGENT_WORKER`.

    --agent-core PATH
        `agent.core`. Overrides `AGENT_CORE`.

    --agent-cnf PATH
        The plane host's MariaDB option file. Overrides `AGENT_CNF`.

    --agent-config PATH
        The game-name list. Overrides `AGENT_CONFIG`.

Unknown flags print a usage line to stderr and exit 2. A role set
to `yes` fails before any child is spawned when its binary is
missing. `core_daemons=yes` requires the game port range and the message
binary. A missing `core_daemons` or `agent` line is `no`. The keys `pair`
and `triple` are refused. Neither role, or both `no`, exits 2
before the listener opens. A token other than `yes` or `no` exits 2.


7. Starting it from a terminal
------------------------------

If stderr is a terminal, the program is in the foreground. It does
not call setsid, does not close stdio, and does not write a pid file
unless --pidfile was given.

It writes a short banner to stderr, then the resolved paths, then a
line when the listener is ready. Each line starts with the local
time and the program name:

    2026-10-25 12:00:00 masterd: supervise core_daemons=yes agent=yes
    2026-10-25 12:00:00 masterd: foreground
    2026-10-25 12:00:00 masterd: simulation:     /usr/local/bin/simulation
    2026-10-25 12:00:00 masterd: communication:  /usr/local/bin/communication
    2026-10-25 12:00:00 masterd: message:        /usr/local/bin/message
    2026-10-25 12:00:00 masterd: plane host:     /usr/local/bin/agenthost
    2026-10-25 12:00:00 masterd: agent worker:   /usr/local/bin/agentworker
    2026-10-25 12:00:00 masterd: listen:         /run/gamed.sock
    2026-10-25 12:00:00 masterd: PROTO_LAYOUT_VERSION 1
    2026-10-25 12:00:00 masterd: PROTO_CONTROL_MAGIC CTL1
    2026-10-25 12:00:00 masterd: PROTO_QUEUE_MAGIC QUE1
    2026-10-25 12:00:00 masterd: PROTO_CONTROL_REGION_MAGIC REG1
    2026-10-25 12:00:00 masterd: ready

The master does not link a ruleset. After the listener line it
writes the layout magics it includes: `PROTO_LAYOUT_VERSION`,
`PROTO_CONTROL_MAGIC`, `PROTO_QUEUE_MAGIC`, and
`PROTO_CONTROL_REGION_MAGIC`. A magic is the four characters of
its value. `--daemon` writes the listener line and those lines
into the log and skips the foreground banner and the ready line.
Simulation and communication write their own ruleset line. That list is in the
simulation and communication documents.

Log lines from the master itself go to stderr as well as to the
operator audit, when that connection is up. A failure to reach the
database for the audit is a line on stderr. It is not fatal in a
terminal session. The logging thread retries. Registering the host
row, and provisioning a game, are fatal for that operation.

SIGINT and SIGTERM both run the clean shutdown. Ctrl-C is SIGINT.
The shell shows the process until that shutdown finishes, then the
program exits 0. A failed boot exits non-zero and leaves the message
on stderr. No child is left behind, because the stop path still runs.

--daemon from a terminal is the other choice. The parent prints one
line, "YYYY-MM-DD HH:MM:SS masterd: pid NNNN", and exits 0 so the shell prompt returns.
The child has no controlling terminal. When /var/log/gamed exists,
later lines are in masterd.<host_id>.log. When it does not, stdout
and stderr go to /dev/null. The operator audit is a separate row
in MariaDB. SIGINT no longer reaches it. SIGTERM and SIGHUP
still do, from kill. Stopping it is:

    kill -TERM NNNN

A pipeline is not a terminal. isatty(stderr) is false when stderr is
a pipe, so the program stays in the foreground without the banner's
interactive assumption, and it still does not detach. The caller
asked to capture the output. Detach only for an explicit --daemon.

A second copy started from another terminal fails if the pid file is
locked, or if the listen socket is already taken. It prints the
reason and exits non-zero. It does not spawn a second set of
children.


8. OpenRC
---------

The service scripts are `config/start-up/`. `docs/start-up.txt` is
the install procedure. The scripts stay in the foreground.
error_log, --output, and StandardError name
/var/log/gamed/masterd.log for lines written before the topology
file is read. When /var/log/gamed exists, the process then opens
masterd.<host_id>.log, and each game's core_daemons open
simulation.<host_id>.<game_id>.log,
communication.<host_id>.<game_id>.log, and
message.<host_id>.<game_id>.log. game_id is the catalog id.

OpenRC uses `config/start-up/openrc-gamed` as /etc/init.d/gamed
and `config/start-up/openrc-gamed.conf` as /etc/conf.d/gamed.
supervise-daemon backgrounds the foreground program and records
the pid. The command does not include --daemon. OpenRC sends
SIGTERM on stop and can send SIGHUP for reload. A respawn here
is OpenRC restarting the master after it dies. It is not the
master restarting core_daemons. Those are different events. core_daemons
respawn stays inside the master, on SIGCHLD. A role error
exits 2. `docs/start-up.txt` is the note on `respawn_max`.
The sample leaves it at 5. Set it to 1 for one repetition.
A value of 0 means unlimited.


9. sysvinit
-----------

`config/start-up/sysvinit-gamed` is /etc/init.d/gamed on a
sysvinit host. start-stop-daemon backgrounds the foreground
program and writes the pid file. --retry TERM/15/KILL/5 sends
SIGTERM and waits 15 seconds, which is long enough for the stop
path to reap the children, then SIGKILL. The master's own
timeout should be shorter than that, so the clean path finishes
first. reload sends SIGHUP and leaves the pid in place.
--background already forked once.


10. systemd
-----------

`config/start-up/gamed.service` is
/etc/systemd/system/gamed.service. Type=simple is the foreground
program. systemd tracks the pid. Type=forking would require
--daemon and a pid file. Type=simple does not.
Restart=on-failure is systemd replacing the master after it
crashes. RestartPreventExitStatus=2 leaves a role error stopped.
A child's crash stays inside the master.
KillSignal=SIGTERM is the clean shutdown. TimeoutStopSec is the
deadline before SIGKILL, and it should be longer than the
master's own reap timeout. The unit sets Environment= for
SIMULATION, COMMUNICATION, PATH, AGENT_HOST, AGENT_WORKER,
AGENT_CORE, AGENT_CNF, and SBCL_HOME.


11. Threads
-----------

One thread owns the listen socket. One logging thread owns the
operator audit in `core`, and the minute heartbeat. Each waits in
poll or in its client. Neither maps a game region.

The listen thread reads a frame and hands a plain struct to the
control thread. Decisions and admin commands run there, including
DDL on the provisioning connection. A client of this socket is
another process. It is not a thread inside this daemon.

The logging connection comes up before the first spawn, so a child
that fails to boot has somewhere to be reported. On shutdown the
children stop first and the logging connection closes last. A
failure to log is retried on that thread. It does not stall a
spawn.

The simulation's threads stay inside the simulation daemon:
scheduled tasks, spurious tasks, player-event tasks, its logging
thread, and its signal thread. The communication daemon's threads
stay inside that process: incoming network connections, its logging
thread, and its signal thread. The master does not create them and
does not share their address space.


12. Host files
--------------

Samples for `/etc/gamed`, one game config, the logrotate rule,
and the service scripts are in `config/`. `docs/etc-gamed.txt`
explains each file and the `<name>/<name>.conf` in the game
directory. `docs/logging.txt` explains `/var/log/gamed`, the
`install -d` command, and the rotate rule. `docs/start-up.txt`
explains the terminal, OpenRC, sysvinit, and systemd procedures.
The service samples are `config/start-up/`. The account in those
files is `sim`.


13. Order
---------

Startup is the logging connection, then the control listener. A
game comes when this host accepts it: allocate the memfds, then
posix_spawn simulation, communication, and message. Shutdown stops accepting frames, runs
SIGTERM through the stop path, closes the memfds, then closes the
logging connection. SIGHUP keeps the listener and the logging
connection up and replaces the core_daemons on new descriptors. SIGCHLD is
the unplanned version of that replacement.

A pid file, locked with flock, matters when the process detached
itself and init is not holding the pid. The lock stops two masters
from spawning two sets of children. Write it after the process has
become the long-lived one, and remove it on the clean SIGTERM path.
OpenRC's pidfile and systemd's Type=simple cover this without a
second lock. The sysvinit script's --make-pidfile covers it there.
--pidfile inside the program is for --daemon from a shell, so two
terminals cannot both detach.


14. What this program does not do
---------------------------------

The master does not simulate and does not speak the view protocol.
It does not map the shared region and does not take the core_daemons
locks. It does not re-exec on SIGHUP, and it does not fork itself
to make a child.

When `agent=yes` it spawns `agenthost` and reaps it. That
child is not one of the core_daemons and does not receive the core_daemons memfds. This
process creates the agent row and writes the key file on the
agent host. `host=` is `core.hosts.address` for the catalog core_daemons
host. `port=` is the published port. The worker inside that host
is a client of the communication daemon, not of this listen socket.

There is no map daemon and no lock daemon. The master allocates the
memfds. The locks live in the control region. map and lock, as
code, are the layout and the operations simulation and communication include.

The service scripts in `config/start-up/` are the shape of the
launcher. They are not part of the binary.

Login is in the protocol repository. Simulation and communication
duties are their own files.
