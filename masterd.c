/* Master daemon.
 *
 * Listens for one control frame, then updates core.catalog and
 * posix_spawns simulation, communication, and message together.
 * core_daemons=yes in the topology file is that role.
 * core_daemons=no starts none of those children. agent=yes
 * posix_spawns agenthost on this host, including when it is the
 * only child. That child does not receive their memfds. The keys
 * pair and triple are refused.
 * Create applies the game tables on the provisioning connection,
 * then calls core.grant_game_accounts. Delete sets
 * destroy-requested, stops the three children, drops that database,
 * and calls core.remove_game_row. Create-agent and delete-agent do
 * not change catalog state. They are agent_opcode values. Wire
 * values 8, 9, and 13 are refused. read-config is 14. The accept
 * thread reads one game config and replies. It does not enqueue
 * and does not set opcode. The master that supervises agents
 * writes the key file on this host, under agent/<name>.key. The
 * file is three lines: the raw key, the game host's registered
 * address, and the published port. Create writes it only while a
 * port is published. The raw key is not logged and is not returned.
 * The game listener is fd 6. The control memfd is fd 4. Its size
 * is sizeof(struct proto_control_region). One map memfd is fd 5
 * when the game config names a map. The master creates both before
 * spawn and does not map them. The simulation loads the map file.
 * The same spawn creates two message rings and passes them to
 * communication and to the message process. Fd 7 is message to
 * communication. Fd 8 is communication to message. SIGHUP to this
 * process still restarts the children. Message learns team
 * subscribers from communication. Wire value 13 is refused.
 */

#include "control/control.h"
#include "message/bus.h"
#include "region/region.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <mysql.h>
#include <openssl/sha.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <pwd.h>
#include <signal.h>
#include <spawn.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/random.h>
#include <sys/resource.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

_Static_assert(sizeof(struct proto_frame) == 16, "proto_frame");
_Static_assert(sizeof(struct proto_control) == 184, "proto_control");

/* Filled by resolve_cluster. The default name is gamed. */
#define PAIR_MAX 128
#define TAKEN_MAX 256
#define QUEUE_MAX 32
#define LISTEN_FD 6
#define QUEUE_FD 9
#define SCAFFOLD_FD 16
#define CONTROL_FD 4
#define SUPERVISOR_FD 3
/* message writes fd 7. communication writes fd 8. */
#define MSG_TO_COMM_FD 7
#define COMM_TO_MSG_FD 8
#define PLANE_MAX 64
/* Filled by resolve_cluster from /etc/<cluster>/. */

enum {
	ROLE_MISSING = 0,
	ROLE_NO = 1,
	ROLE_YES = 2,
	ROLE_BAD = 3
};

enum {
	ACT_OK = 0,
	ACT_ERR = -1,
	ACT_STALE = -2,
	ACT_CONFIG = -3
};

struct topology {
	char host_id[33];
	char display_name[65];
	char bind_address[64];
	char php_peer[64];
	char credential_file[256];
	char game_root[256];
	int control_port;
	int game_port_base;
	int game_port_count;
};

struct pair {
	int used;
	uint64_t catalog_id;
	char database_name[33];
	char config_path[512];
	int port;
	pid_t sim_pid;
	pid_t comm_pid;
	pid_t msg_pid;
	int sim_sup;
	int comm_sup;
	int memfd;
	int queue_fd;
	int scaffold_fd;
	int to_comm;
	int to_msg;
	int stopping;
	int pending_respawn;
	int backoff_ms;
	int64_t respawn_at;
	char config_fault[32];
};

#define AUDIT_CAP 16

struct audit_row {
	char actor[64];
	char target[64];
	char action[32];
	char outcome[32];
};

struct request {
	uint64_t catalog_id;
	uint16_t opcode;
	uint16_t game_name_len;
	uint16_t database_name_len;
	uint16_t config_name_len;
	uint16_t host_id_len;
	uint8_t game_name[PROTO_CONTROL_NAME_MAX];
	uint8_t database_name[PROTO_CONTROL_NAME_MAX];
	uint8_t config_name[PROTO_CONTROL_NAME_MAX];
	uint8_t host_id[PROTO_CONTROL_NAME_MAX];
	uint64_t actor_user_id;
};

struct row {
	int found;
	char game_name[33];
	char database_name[33];
	char config_name[33];
	char host_id[33];
	char state[33];
	char opcode[17];
	char agent_host_id[33];
	char agent_state[33];
	char agent_opcode[17];
	unsigned port;
	int host_null;
	int opcode_null;
	int port_null;
	int agent_host_null;
	int agent_opcode_null;
};

struct plane {
	int used;
	uint64_t catalog_id;
	char config_name[33];
	pid_t pid;
	int expect_exit;
};

static struct topology topo;
static struct pair pairs[PAIR_MAX];
static struct plane planes[PLANE_MAX];
static pthread_mutex_t pairs_mu = PTHREAD_MUTEX_INITIALIZER;
static struct request queue[QUEUE_MAX];
static int queue_head;
static int queue_count;
static pthread_mutex_t queue_mu = PTHREAD_MUTEX_INITIALIZER;

static uint8_t control_key[PROTO_TOKEN_BYTES];
static struct in_addr bind_addr;
static struct in_addr peer_addr;
static char sim_path[PATH_MAX];
static char comm_path[PATH_MAX];
static char msg_path[PATH_MAX];
static char plane_path[PATH_MAX];
static char agent_worker_path[PATH_MAX];
static char agent_core_path[PATH_MAX];
static char agent_cnf_path[PATH_MAX];
static char agent_conf_path[PATH_MAX];
static char sbcl_home[PATH_MAX];
static char listen_override[80];
static char config_path[PATH_MAX];
static char cluster_name[64];
static int cluster_from_flag;
static char topology_path[PATH_MAX];
static char key_path[PATH_MAX];
static char log_dir[PATH_MAX];
static char default_agent_cnf[PATH_MAX];
static char default_agent_conf[PATH_MAX];
static char sim_cnf_path[PATH_MAX];
static char comm_cnf_path[PATH_MAX];
static char msg_cnf_path[PATH_MAX];
static char child_path_env[1024];
static char *child_env[2];
static char plane_env_path[1024];
static char plane_env_sbcl[PATH_MAX + 16];
static char plane_env_core[PATH_MAX + 32];
static char plane_env_worker[PATH_MAX + 32];
static char *plane_env[5];
static char pid_path[PATH_MAX];
static int pid_fd = -1;
static int control_listen = -1;
static int signal_fd = -1;
static int wake_fd = -1;
static MYSQL *catalog_db;
static pthread_t accept_thread;
static pthread_t logging_thread;
static pthread_mutex_t beat_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t beat_cv;
static struct audit_row audit_q[AUDIT_CAP];
static uint32_t audit_head;
static uint32_t audit_count;
static atomic_int shutting_down;
static int kill_fast;
static int hup_pending;
static int host_fk_logged;
static const char *user_name;
static int daemon_mode;
static int opt_sim;
static int opt_comm;
static int opt_msg;
static int opt_listen;
static int opt_pid;
static int opt_plane;
static int opt_agent_worker;
static int opt_agent_core;
static int opt_agent_cnf;
static int opt_agent_conf;
static int role_core_daemons;
static int role_agent;
static int role_core_daemons_seen;
static int role_agent_seen;
static int legacy_pair;
static int legacy_triple;
static int parsing_roles;
static int clear_agent_column;
static char ignored_keys[32][64];
static int ignored_count;

/* Local time, the program name, then the message. flockfile keeps
 * one line whole when several threads write.
 */
static void emit_line(FILE *fp, const char *fmt, va_list ap)
{
	char stamp[32];
	time_t now;
	struct tm tm;

	now = time(NULL);
	if (localtime_r(&now, &tm) == NULL ||
	    strftime(stamp, sizeof stamp, "%Y-%m-%d %H:%M:%S", &tm) == 0)
		snprintf(stamp, sizeof stamp, "0000-00-00 00:00:00");
	flockfile(fp);
	fprintf(fp, "%s masterd: ", stamp);
	vfprintf(fp, fmt, ap);
	funlockfile(fp);
}

__attribute__((format(printf, 1, 2)))
static void note(const char *fmt, ...)
{
	va_list ap;

	va_start(ap, fmt);
	emit_line(stderr, fmt, ap);
	va_end(ap);
}

__attribute__((format(printf, 1, 2)))
static void note_out(const char *fmt, ...)
{
	va_list ap;

	va_start(ap, fmt);
	emit_line(stdout, fmt, ap);
	va_end(ap);
}

static void die(const char *msg)
{
	note("%s\n", msg);
	exit(1);
}

static int64_t mono_ms(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void copy_str(char *dst, size_t dst_n, const char *src)
{
	snprintf(dst, dst_n, "%s", src);
}

static int ident_ok(const char *s)
{
	size_t i;
	size_t n;

	if (s == NULL)
		return 0;
	n = strlen(s);
	if (n < 1 || n > 32)
		return 0;
	if (!isalpha((unsigned char)s[0]))
		return 0;
	for (i = 1; i < n; i++) {
		unsigned char c = (unsigned char)s[i];

		if (!isalnum(c) && c != '_')
			return 0;
	}
	return 1;
}

static int reserved_database(const char *name)
{
	static const char *reserved[] = {
		"core", "mysql", "information_schema", "performance_schema", "sys"
	};
	size_t i;

	for (i = 0; i < sizeof reserved / sizeof reserved[0]; i++) {
		if (strcmp(name, reserved[i]) == 0)
			return 1;
	}
	return 0;
}

static int name_eq(const uint8_t *bytes, uint16_t len, const char *row)
{
	size_t n;

	if (len == 0)
		return 1;
	if (len > PROTO_CONTROL_NAME_MAX)
		return 0;
	n = strlen(row);
	if (n != len)
		return 0;
	return memcmp(bytes, row, len) == 0;
}

static int parse_kv_file(const char *path, int (*take)(const char *, const char *, void *), void *ctx)
{
	FILE *fp;
	char line[1024];

	fp = fopen(path, "r");
	if (fp == NULL) {
		note("cannot read %s: %s\n", path, strerror(errno));
		return -1;
	}
	while (fgets(line, sizeof line, fp) != NULL) {
		char *p = line;
		char *eq;
		char *value;

		while (*p == ' ' || *p == '\t')
			p++;
		if (*p == '\0' || *p == '#' || *p == '\n')
			continue;
		eq = strchr(p, '=');
		if (eq == NULL)
			continue;
		*eq = '\0';
		value = eq + 1;
		value[strcspn(value, "\r\n")] = '\0';
		if (take(p, value, ctx) != 0) {
			fclose(fp);
			return -1;
		}
	}
	fclose(fp);
	return 0;
}

static void take_role(const char *value, int *role, int *seen);
static void note_ignored_key(const char *key);

static int take_topology(const char *key, const char *value, void *ctx)
{
	struct topology *t = ctx;

	if (strcmp(key, "host_id") == 0)
		copy_str(t->host_id, sizeof t->host_id, value);
	else if (strcmp(key, "display_name") == 0)
		copy_str(t->display_name, sizeof t->display_name, value);
	else if (strcmp(key, "bind_address") == 0)
		copy_str(t->bind_address, sizeof t->bind_address, value);
	else if (strcmp(key, "php_peer") == 0)
		copy_str(t->php_peer, sizeof t->php_peer, value);
	else if (strcmp(key, "credential_file") == 0)
		copy_str(t->credential_file, sizeof t->credential_file, value);
	else if (strcmp(key, "game_root") == 0)
		copy_str(t->game_root, sizeof t->game_root, value);
	else if (strcmp(key, "control_port") == 0)
		t->control_port = atoi(value);
	else if (strcmp(key, "game_port_base") == 0)
		t->game_port_base = atoi(value);
	else if (strcmp(key, "game_port_count") == 0)
		t->game_port_count = atoi(value);
	else if (strcmp(key, "core_daemons") == 0) {
		if (parsing_roles)
			take_role(value, &role_core_daemons, &role_core_daemons_seen);
	} else if (strcmp(key, "pair") == 0) {
		if (parsing_roles)
			legacy_pair = 1;
	} else if (strcmp(key, "triple") == 0) {
		if (parsing_roles)
			legacy_triple = 1;
	} else if (strcmp(key, "agent") == 0) {
		if (parsing_roles)
			take_role(value, &role_agent, &role_agent_seen);
	} else if (parsing_roles) {
		note_ignored_key(key);
	}
	return 0;
}

static void take_role(const char *value, int *role, int *seen)
{
	*seen = 1;
	if (strcmp(value, "yes") == 0)
		*role = ROLE_YES;
	else if (strcmp(value, "no") == 0)
		*role = ROLE_NO;
	else
		*role = ROLE_BAD;
}

static void note_ignored_key(const char *key)
{
	char name[64];
	int i;

	copy_str(name, sizeof name, key);
	for (i = 0; i < ignored_count; i++) {
		if (strcmp(ignored_keys[i], name) == 0)
			return;
	}
	note("ignored key %s\n", name);
	if (ignored_count < (int)(sizeof ignored_keys / sizeof ignored_keys[0]))
		copy_str(ignored_keys[ignored_count++], sizeof ignored_keys[0], name);
}

static void role_word(int seen, int role, int neither, char *out, size_t out_n)
{
	if (!seen && neither)
		copy_str(out, out_n, "(absent)");
	else if (!seen)
		copy_str(out, out_n, "no (default)");
	else if (role == ROLE_YES)
		copy_str(out, out_n, "yes");
	else if (role == ROLE_NO)
		copy_str(out, out_n, "no");
	else
		copy_str(out, out_n, "refused");
}

static void format_supervise(char *out, size_t out_n)
{
	int neither = !role_core_daemons_seen && !role_agent_seen;
	char core_word[32];
	char agent_word[32];

	role_word(role_core_daemons_seen, role_core_daemons, neither, core_word, sizeof core_word);
	role_word(role_agent_seen, role_agent, neither, agent_word, sizeof agent_word);
	snprintf(out, out_n, "supervise core_daemons=%s agent=%s\n", core_word, agent_word);
}

/* absent: neither line. none: both resolve to no. refused: a bad token.
 * A master with at least one yes, and no bad token, stays up. */
static const char *role_outcome(void)
{
	if (role_core_daemons == ROLE_BAD || role_agent == ROLE_BAD)
		return "refused";
	if (!role_core_daemons_seen && !role_agent_seen)
		return "absent";
	if (role_core_daemons != ROLE_YES && role_agent != ROLE_YES)
		return "none";
	if (role_core_daemons == ROLE_YES && role_agent == ROLE_YES)
		return "core_daemons,agent";
	if (role_core_daemons == ROLE_YES)
		return "core_daemons";
	return "agent";
}

static int role_stops(void)
{
	if (role_core_daemons == ROLE_BAD || role_agent == ROLE_BAD)
		return 1;
	return role_core_daemons != ROLE_YES && role_agent != ROLE_YES;
}

static int topology_ranges_ok(const struct topology *t)
{
	long end;

	if (!ident_ok(t->host_id) || t->bind_address[0] == '\0' || t->php_peer[0] == '\0')
		return 0;
	if (t->credential_file[0] == '\0' || t->game_root[0] == '\0')
		return 0;
	if (t->control_port < 1 || t->control_port > 65535)
		return 0;
	if (role_core_daemons == ROLE_YES) {
		if (t->game_port_base < 1 || t->game_port_count < 1)
			return 0;
		end = (long)t->game_port_base + (long)t->game_port_count - 1;
		if (end > 65535)
			return 0;
	}
	return 1;
}

/* apply_roles is set only at startup. SIGHUP reloads addresses and
 * ports and leaves the roles resolved on the first read.
 * 0 is usable, -1 is a bad file, 2 is a role that has nothing to do.
 */
static int load_topology(struct topology *out, int apply_roles)
{
	struct topology next;

	memset(&next, 0, sizeof next);
	if (apply_roles) {
		role_core_daemons = ROLE_MISSING;
		role_agent = ROLE_MISSING;
		role_core_daemons_seen = 0;
		role_agent_seen = 0;
		legacy_pair = 0;
		legacy_triple = 0;
		ignored_count = 0;
	}
	parsing_roles = apply_roles;
	if (parse_kv_file(topology_path, take_topology, &next) != 0) {
		parsing_roles = 0;
		return -1;
	}
	parsing_roles = 0;
	if (apply_roles && (legacy_pair || legacy_triple)) {
		if (legacy_pair)
			note("pair is not a role; use core_daemons\n");
		if (legacy_triple)
			note("triple is not a role; use core_daemons\n");
		role_core_daemons = ROLE_BAD;
		role_core_daemons_seen = 1;
	}
	if (apply_roles && role_stops()) {
		*out = next;
		return 2;
	}
	if (!topology_ranges_ok(&next)) {
		note("topology file is incomplete\n");
		return -1;
	}
	struct in_addr bind_next;
	struct in_addr peer_next;

	if (inet_pton(AF_INET, next.bind_address, &bind_next) != 1 ||
	    inet_pton(AF_INET, next.php_peer, &peer_next) != 1) {
		note("topology addresses must be IPv4\n");
		return -1;
	}
	bind_addr = bind_next;
	peer_addr = peer_next;
	*out = next;
	return 0;
}

static int hex_nibble(char c)
{
	if (c >= '0' && c <= '9')
		return c - '0';
	if (c >= 'a' && c <= 'f')
		return c - 'a' + 10;
	if (c >= 'A' && c <= 'F')
		return c - 'A' + 10;
	return -1;
}

static int take_key(const char *key, const char *value, void *ctx)
{
	uint8_t *out = ctx;
	size_t n;
	size_t i;

	if (strcmp(key, "key") != 0)
		return 0;
	n = strlen(value);
	if (n != PROTO_TOKEN_BYTES * 2)
		return -1;
	for (i = 0; i < PROTO_TOKEN_BYTES; i++) {
		int hi = hex_nibble(value[i * 2]);
		int lo = hex_nibble(value[i * 2 + 1]);

		if (hi < 0 || lo < 0)
			return -1;
		out[i] = (uint8_t)((hi << 4) | lo);
	}
	return 0;
}

static int load_key(void)
{
	uint8_t next[PROTO_TOKEN_BYTES];
	uint8_t zero[PROTO_TOKEN_BYTES];

	memset(next, 0, sizeof next);
	memset(zero, 0, sizeof zero);
	if (parse_kv_file(key_path, take_key, next) != 0)
		return -1;
	if (memcmp(next, zero, sizeof next) == 0) {
		note("control key is missing\n");
		return -1;
	}
	memcpy(control_key, next, sizeof control_key);
	return 0;
}

static int key_ok(const uint8_t *got)
{
	unsigned diff = 0;
	size_t i;

	for (i = 0; i < PROTO_TOKEN_BYTES; i++)
		diff |= (unsigned)got[i] ^ (unsigned)control_key[i];
	return diff == 0;
}

static int take_settings(const char *key, const char *value, void *ctx)
{
	(void)ctx;
	if (strcmp(key, "simulation") == 0 && !opt_sim)
		copy_str(sim_path, sizeof sim_path, value);
	else if (strcmp(key, "communication") == 0 && !opt_comm)
		copy_str(comm_path, sizeof comm_path, value);
	else if (strcmp(key, "message") == 0 && !opt_msg)
		copy_str(msg_path, sizeof msg_path, value);
	else if (strcmp(key, "listen") == 0 && !opt_listen)
		copy_str(listen_override, sizeof listen_override, value);
	else if (strcmp(key, "pidfile") == 0 && !opt_pid)
		copy_str(pid_path, sizeof pid_path, value);
	return 0;
}

static int load_settings(void)
{
	if (config_path[0] == '\0')
		return 0;
	return parse_kv_file(config_path, take_settings, NULL);
}

static void resolve_one(char *path, size_t path_n, const char *env_name,
		       const char *leaf, int exec_ok)
{
	const char *env;
	char exe[PATH_MAX];
	ssize_t n;
	char *slash;
	int mode = exec_ok ? X_OK : R_OK;

	if (path[0] == '/')
		return;
	env = getenv(env_name);
	if (env != NULL && env[0] == '/') {
		copy_str(path, path_n, env);
		return;
	}
	n = readlink("/proc/self/exe", exe, sizeof exe - 1);
	if (n > 0) {
		exe[n] = '\0';
		slash = strrchr(exe, '/');
		if (slash != NULL) {
			*slash = '\0';
			snprintf(path, path_n, "%s/%s", exe, leaf);
			if (access(path, mode) == 0)
				return;
		}
	}
	snprintf(path, path_n, "/usr/local/bin/%s", leaf);
}

static void resolve_file(char *path, size_t path_n, int from_flag,
			 const char *env_name, const char *fallback)
{
	const char *env;

	if (from_flag && path[0] != '\0')
		return;
	env = getenv(env_name);
	if (env != NULL && env[0] != '\0') {
		copy_str(path, path_n, env);
		return;
	}
	if (path[0] == '\0')
		copy_str(path, path_n, fallback);
}

static int message_binary(void);

static int binaries_ready(void)
{
	const char *home;

	if (role_core_daemons == ROLE_YES) {
		resolve_one(sim_path, sizeof sim_path, "SIMULATION", "simulation", 1);
		resolve_one(comm_path, sizeof comm_path, "COMMUNICATION", "communication", 1);
		if (access(sim_path, X_OK) != 0 || access(comm_path, X_OK) != 0) {
			note("simulation or communication binary is missing\n");
			return -1;
		}
		if (message_binary() != 0)
			return -1;
	}
	if (role_agent == ROLE_YES) {
		resolve_one(plane_path, sizeof plane_path, "AGENT_HOST", "agenthost", 1);
		resolve_one(agent_worker_path, sizeof agent_worker_path, "AGENT_WORKER",
			"agentworker", 1);
		resolve_one(agent_core_path, sizeof agent_core_path, "AGENT_CORE", "agent.core", 0);
		resolve_file(agent_cnf_path, sizeof agent_cnf_path, opt_agent_cnf,
			"AGENT_CNF", default_agent_cnf);
		resolve_file(agent_conf_path, sizeof agent_conf_path, opt_agent_conf,
			"AGENT_CONFIG", default_agent_conf);
		if (access(plane_path, X_OK) != 0 || access(agent_worker_path, X_OK) != 0 ||
		    access(agent_core_path, R_OK) != 0) {
			note("agenthost, worker, or core is missing\n");
			return -1;
		}
		home = getenv("SBCL_HOME");
		if (home == NULL || home[0] == '\0') {
			note("SBCL_HOME is not set\n");
			return -1;
		}
		copy_str(sbcl_home, sizeof sbcl_home, home);
		if (access(agent_cnf_path, R_OK) != 0) {
			note("agent credential file is not readable\n");
			return -1;
		}
	}
	return 0;
}

static void init_child_env(void)
{
	const char *path = getenv("PATH");

	if (path == NULL || path[0] == '\0')
		path = "/usr/local/bin:/usr/bin:/bin";
	snprintf(child_path_env, sizeof child_path_env, "PATH=%s", path);
	child_env[0] = child_path_env;
	child_env[1] = NULL;
}

static void init_plane_env(void)
{
	const char *path = getenv("PATH");

	if (path == NULL || path[0] == '\0')
		path = "/usr/local/bin:/usr/bin:/bin";
	snprintf(plane_env_path, sizeof plane_env_path, "PATH=%s", path);
	snprintf(plane_env_sbcl, sizeof plane_env_sbcl, "SBCL_HOME=%s", sbcl_home);
	snprintf(plane_env_core, sizeof plane_env_core, "AGENT_LISP_CORE=%s", agent_core_path);
	snprintf(plane_env_worker, sizeof plane_env_worker, "AGENT_LISP_WORKER=%s",
		agent_worker_path);
	plane_env[0] = plane_env_path;
	plane_env[1] = plane_env_sbcl;
	plane_env[2] = plane_env_core;
	plane_env[3] = plane_env_worker;
	plane_env[4] = NULL;
}

static int cluster_ok(const char *text)
{
	size_t i;

	if (text == NULL || text[0] == '\0' || strlen(text) >= sizeof cluster_name)
		return 0;
	for (i = 0; text[i] != '\0'; i++) {
		unsigned char c = (unsigned char)text[i];

		if (!isalnum(c) && c != '_' && c != '-')
			return 0;
	}
	return 1;
}

static int copy_cluster(const char *text)
{
	if (!cluster_ok(text))
		return -1;
	copy_str(cluster_name, sizeof cluster_name, text);
	return 0;
}

static int build_cluster_paths(void)
{
	int n;

	n = snprintf(topology_path, sizeof topology_path, "/etc/%s/%s.conf",
		cluster_name, cluster_name);
	if (n < 0 || (size_t)n >= sizeof topology_path)
		return -1;
	n = snprintf(key_path, sizeof key_path, "/etc/%s/control.key", cluster_name);
	if (n < 0 || (size_t)n >= sizeof key_path)
		return -1;
	n = snprintf(log_dir, sizeof log_dir, "/var/log/%s", cluster_name);
	if (n < 0 || (size_t)n >= sizeof log_dir)
		return -1;
	n = snprintf(default_agent_cnf, sizeof default_agent_cnf,
		"/etc/%s/agent.cnf", cluster_name);
	if (n < 0 || (size_t)n >= sizeof default_agent_cnf)
		return -1;
	n = snprintf(default_agent_conf, sizeof default_agent_conf,
		"/etc/%s/agent.conf", cluster_name);
	if (n < 0 || (size_t)n >= sizeof default_agent_conf)
		return -1;
	n = snprintf(sim_cnf_path, sizeof sim_cnf_path,
		"/etc/%s/simulation.cnf", cluster_name);
	if (n < 0 || (size_t)n >= sizeof sim_cnf_path)
		return -1;
	n = snprintf(comm_cnf_path, sizeof comm_cnf_path,
		"/etc/%s/communication.cnf", cluster_name);
	if (n < 0 || (size_t)n >= sizeof comm_cnf_path)
		return -1;
	n = snprintf(msg_cnf_path, sizeof msg_cnf_path,
		"/etc/%s/message.cnf", cluster_name);
	if (n < 0 || (size_t)n >= sizeof msg_cnf_path)
		return -1;
	return 0;
}

/* Flag wins. An empty environment variable is the same as missing. */
static int resolve_cluster(void)
{
	const char *env;

	if (!cluster_from_flag) {
		env = getenv("CLUSTER_NAME");
		if (env != NULL && env[0] != '\0') {
			if (copy_cluster(env) != 0)
				return -1;
		} else if (copy_cluster("gamed") != 0) {
			return -1;
		}
	}
	return build_cluster_paths();
}

static void usage(void)
{
	note(
		"usage: masterd [--foreground] [--daemon] [--pidfile PATH]\n"
		"               [--simulation PATH] [--communication PATH] [--message PATH]\n"
		"               [--listen HOST:PORT] [--config PATH] [--user NAME]\n"
		"               [--cluster-name NAME]\n"
		"               [--agent-host PATH] [--agent-worker PATH] [--agent-core PATH]\n"
		"               [--agent-cnf PATH] [--agent-config PATH]\n");
}

static int parse_listen(const char *text, char *host, size_t host_n, int *port)
{
	const char *colon = strrchr(text, ':');
	long n;
	char *end = NULL;

	if (colon == NULL || colon == text)
		return -1;
	if ((size_t)(colon - text) >= host_n)
		return -1;
	memcpy(host, text, (size_t)(colon - text));
	host[colon - text] = '\0';
	errno = 0;
	n = strtol(colon + 1, &end, 10);
	if (errno != 0 || end == colon + 1 || *end != '\0' || n < 1 || n > 65535)
		return -1;
	*port = (int)n;
	return 0;
}

static void parse_args(int argc, char **argv)
{
	int i;

	for (i = 1; i < argc; i++) {
		if (strcmp(argv[i], "--foreground") == 0) {
			daemon_mode = 0;
		} else if (strcmp(argv[i], "--daemon") == 0) {
			daemon_mode = 1;
		} else if (strcmp(argv[i], "--pidfile") == 0 && i + 1 < argc) {
			copy_str(pid_path, sizeof pid_path, argv[++i]);
			opt_pid = 1;
		} else if (strcmp(argv[i], "--simulation") == 0 && i + 1 < argc) {
			copy_str(sim_path, sizeof sim_path, argv[++i]);
			opt_sim = 1;
		} else if (strcmp(argv[i], "--communication") == 0 && i + 1 < argc) {
			copy_str(comm_path, sizeof comm_path, argv[++i]);
			opt_comm = 1;
		} else if (strcmp(argv[i], "--message") == 0 && i + 1 < argc) {
			copy_str(msg_path, sizeof msg_path, argv[++i]);
			opt_msg = 1;
		} else if (strcmp(argv[i], "--listen") == 0 && i + 1 < argc) {
			copy_str(listen_override, sizeof listen_override, argv[++i]);
			opt_listen = 1;
		} else if (strcmp(argv[i], "--config") == 0 && i + 1 < argc) {
			copy_str(config_path, sizeof config_path, argv[++i]);
		} else if (strcmp(argv[i], "--cluster-name") == 0 && i + 1 < argc) {
			if (copy_cluster(argv[++i]) != 0) {
				usage();
				exit(2);
			}
			cluster_from_flag = 1;
		} else if (strcmp(argv[i], "--user") == 0 && i + 1 < argc) {
			user_name = argv[++i];
		} else if (strcmp(argv[i], "--agent-host") == 0 && i + 1 < argc) {
			copy_str(plane_path, sizeof plane_path, argv[++i]);
			opt_plane = 1;
		} else if (strcmp(argv[i], "--agent-worker") == 0 && i + 1 < argc) {
			copy_str(agent_worker_path, sizeof agent_worker_path, argv[++i]);
			opt_agent_worker = 1;
		} else if (strcmp(argv[i], "--agent-core") == 0 && i + 1 < argc) {
			copy_str(agent_core_path, sizeof agent_core_path, argv[++i]);
			opt_agent_core = 1;
		} else if (strcmp(argv[i], "--agent-cnf") == 0 && i + 1 < argc) {
			copy_str(agent_cnf_path, sizeof agent_cnf_path, argv[++i]);
			opt_agent_cnf = 1;
		} else if (strcmp(argv[i], "--agent-config") == 0 && i + 1 < argc) {
			copy_str(agent_conf_path, sizeof agent_conf_path, argv[++i]);
			opt_agent_conf = 1;
		} else {
			usage();
			exit(2);
		}
	}
}

/* Root creates this directory once. The process does not. */

static int log_dir_ready(void)
{
	struct stat st;

	if (stat(log_dir, &st) != 0)
		return 0;
	return S_ISDIR(st.st_mode);
}

static int stderr_is_file(void)
{
	struct stat st;

	if (fstat(STDERR_FILENO, &st) != 0)
		return 0;
	return S_ISREG(st.st_mode);
}

static void line_buffer_stdio(void)
{
	setvbuf(stdout, NULL, _IOLBF, 0);
	setvbuf(stderr, NULL, _IOLBF, 0);
}

/* stdout and stderr both follow fd, so a line on either stream is
 * in the same file. dup2 drops FD_CLOEXEC on the standard streams.
 */
static void take_stdio(int fd)
{
	if (fd < 0)
		return;
	dup2(fd, STDOUT_FILENO);
	dup2(fd, STDERR_FILENO);
	if (fd > STDERR_FILENO)
		close(fd);
	line_buffer_stdio();
}

static int open_log_file(const char *path)
{
	int fd = open(path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0640);

	if (fd < 0) {
		int err = errno;

		note("log file %s: %s\n", path, strerror(err));
	}
	return fd;
}

static int master_log_fd(void)
{
	char path[PATH_MAX];
	int n;

	n = snprintf(path, sizeof path, "%s/masterd.%s.log", log_dir, topo.host_id);
	if (n < 0 || (size_t)n >= sizeof path)
		return -1;
	return open_log_file(path);
}

/* A terminal stays a terminal. A pipe stays a pipe. A log file, or
 * --daemon, uses log_dir for every later line. game_id is the
 * catalog id. The caller closes the fd after spawn.
 */
static int open_pair_log(const char *program, uint64_t catalog_id)
{
	char path[PATH_MAX];
	int n;

	if (!log_dir_ready() || isatty(STDERR_FILENO))
		return -1;
	if (!daemon_mode && !stderr_is_file())
		return -1;
	n = snprintf(path, sizeof path, "%s/%s.%s.%llu.log",
		log_dir, program, topo.host_id, (unsigned long long)catalog_id);
	if (n < 0 || (size_t)n >= sizeof path)
		return -1;
	return open_log_file(path);
}

static void attach_master_log(void)
{
	int fd;

	if (!log_dir_ready())
		return;
	fd = master_log_fd();
	if (fd >= 0)
		take_stdio(fd);
}

static void discard_output(void)
{
	int fd = open("/dev/null", O_RDWR);

	if (fd < 0)
		return;
	dup2(fd, STDOUT_FILENO);
	dup2(fd, STDERR_FILENO);
	if (fd > STDERR_FILENO)
		close(fd);
}

/* Detach only. The log file is opened after drop_user so a root
 * start creates it as that account.
 */
static void become_daemon(void)
{
	pid_t pid;
	int fd;

	if (!daemon_mode)
		return;
	pid = fork();
	if (pid < 0)
		die("fork failed");
	if (pid > 0) {
		note_out("pid %ld\n", (long)pid);
		fflush(stdout);
		_exit(0);
	}
	if (setsid() < 0)
		die("setsid failed");
	if (chdir("/") != 0)
		die("chdir failed");
	fd = open("/dev/null", O_RDWR);
	if (fd >= 0) {
		dup2(fd, STDIN_FILENO);
		if (fd > STDERR_FILENO)
			close(fd);
	}
}

static void take_master_log(void)
{
	if (!daemon_mode && !stderr_is_file())
		return;
	if (!log_dir_ready()) {
		if (daemon_mode) {
			note("no %s; stderr to /dev/null\n", log_dir);
			discard_output();
		}
		return;
	}
	attach_master_log();
}

static int drop_user(void)
{
	struct passwd *pw;

	if (user_name == NULL || geteuid() != 0)
		return 0;
	pw = getpwnam(user_name);
	if (pw == NULL)
		return -1;
	if (setgid(pw->pw_gid) != 0 || setuid(pw->pw_uid) != 0)
		return -1;
	return 0;
}

static int take_pidfile(void)
{
	char buf[32];
	int n;

	if (pid_path[0] == '\0')
		return 0;
	pid_fd = open(pid_path, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
	if (pid_fd < 0) {
		note("pid file: %s\n", strerror(errno));
		return -1;
	}
	if (flock(pid_fd, LOCK_EX | LOCK_NB) != 0) {
		note("pid file is locked\n");
		return -1;
	}
	if (ftruncate(pid_fd, 0) != 0)
		return -1;
	n = snprintf(buf, sizeof buf, "%ld\n", (long)getpid());
	if (write(pid_fd, buf, (size_t)n) != n)
		return -1;
	return 0;
}

static void raise_nofile(void)
{
	struct rlimit rl;

	if (getrlimit(RLIMIT_NOFILE, &rl) != 0)
		return;
	if (rl.rlim_cur >= 4096)
		return;
	rl.rlim_cur = rl.rlim_max < 4096 ? rl.rlim_max : 4096;
	setrlimit(RLIMIT_NOFILE, &rl);
}

static MYSQL *connect_db(void)
{
	MYSQL *db;
	unsigned int timeout = 5;

	db = mysql_init(NULL);
	if (db == NULL)
		return NULL;
	mysql_options(db, MYSQL_READ_DEFAULT_FILE, topo.credential_file);
	mysql_options(db, MYSQL_READ_DEFAULT_GROUP, "client");
	mysql_options(db, MYSQL_OPT_CONNECT_TIMEOUT, &timeout);
	if (mysql_real_connect(db, NULL, NULL, NULL, "core", 0, NULL, CLIENT_FOUND_ROWS) == NULL) {
		note("database: %s\n", mysql_error(db));
		mysql_close(db);
		return NULL;
	}
	mysql_autocommit(db, 1);
	mysql_set_character_set(db, "utf8mb4");
	/* Children must not inherit the catalog socket. */
	{
		my_socket sock = mysql_get_socket(db);

		if (sock != (my_socket)-1)
			fcntl((int)sock, F_SETFD, FD_CLOEXEC);
	}
	return db;
}

static int db_live(MYSQL **db)
{
	if (*db != NULL && mysql_ping(*db) == 0)
		return 0;
	if (*db != NULL)
		mysql_close(*db);
	*db = connect_db();
	return *db == NULL ? -1 : 0;
}

static void bind_u64(MYSQL_BIND *b, uint64_t *value)
{
	memset(b, 0, sizeof *b);
	b->buffer_type = MYSQL_TYPE_LONGLONG;
	b->buffer = value;
	b->is_unsigned = 1;
}

static void bind_u32(MYSQL_BIND *b, unsigned int *value)
{
	memset(b, 0, sizeof *b);
	b->buffer_type = MYSQL_TYPE_LONG;
	b->buffer = value;
	b->is_unsigned = 1;
}

static void bind_str(MYSQL_BIND *b, const char *value, unsigned long *len)
{
	*len = (unsigned long)strlen(value);
	memset(b, 0, sizeof *b);
	b->buffer_type = MYSQL_TYPE_STRING;
	b->buffer = (void *)value;
	b->buffer_length = *len;
	b->length = len;
}

static int exec_binds(const char *sql, MYSQL_BIND *params, int nparams, my_ulonglong *affected)
{
	MYSQL_STMT *st;
	int rc;

	if (db_live(&catalog_db) != 0)
		return ACT_ERR;
	st = mysql_stmt_init(catalog_db);
	if (st == NULL)
		return ACT_ERR;
	if (mysql_stmt_prepare(st, sql, (unsigned long)strlen(sql)) != 0 ||
	    (nparams > 0 && mysql_stmt_bind_param(st, params) != 0) ||
	    mysql_stmt_execute(st) != 0) {
		rc = mysql_stmt_errno(st);
		/* 1452 is the missing core.hosts row. publish_port logs that once. */
		if (rc != 1452)
			note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		if (rc == 1452)
			return 1452;
		return ACT_ERR;
	}
	if (affected != NULL)
		*affected = mysql_stmt_affected_rows(st);
	mysql_stmt_close(st);
	return ACT_OK;
}

static void finish_text(char *buf, unsigned long len, size_t cap)
{
	if (len >= cap)
		len = cap - 1;
	buf[len] = '\0';
}

static int load_row(uint64_t id, struct row *row)
{
	static const char sql[] =
		"SELECT game_name, database_name, config_name, host_id, state, opcode, "
		"published_port, agent_host_id, agent_state, agent_opcode "
		"FROM core.catalog WHERE id = ?";
	MYSQL_STMT *st;
	MYSQL_BIND param;
	MYSQL_BIND out[10];
	unsigned long lens[9];
	my_bool nulls[10];
	unsigned int port = 0;
	uint64_t id_param = id;

	memset(row, 0, sizeof *row);
	memset(lens, 0, sizeof lens);
	memset(nulls, 0, sizeof nulls);
	if (db_live(&catalog_db) != 0)
		return ACT_ERR;
	st = mysql_stmt_init(catalog_db);
	if (st == NULL)
		return ACT_ERR;
	if (mysql_stmt_prepare(st, sql, sizeof sql - 1) != 0) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return ACT_ERR;
	}
	bind_u64(&param, &id_param);
	memset(out, 0, sizeof out);
	out[0].buffer_type = MYSQL_TYPE_STRING;
	out[0].buffer = row->game_name;
	out[0].buffer_length = 32;
	out[0].length = &lens[0];
	out[0].is_null = &nulls[0];
	out[1].buffer_type = MYSQL_TYPE_STRING;
	out[1].buffer = row->database_name;
	out[1].buffer_length = 32;
	out[1].length = &lens[1];
	out[1].is_null = &nulls[1];
	out[2].buffer_type = MYSQL_TYPE_STRING;
	out[2].buffer = row->config_name;
	out[2].buffer_length = 32;
	out[2].length = &lens[2];
	out[2].is_null = &nulls[2];
	out[3].buffer_type = MYSQL_TYPE_STRING;
	out[3].buffer = row->host_id;
	out[3].buffer_length = 32;
	out[3].length = &lens[3];
	out[3].is_null = &nulls[3];
	out[4].buffer_type = MYSQL_TYPE_STRING;
	out[4].buffer = row->state;
	out[4].buffer_length = 32;
	out[4].length = &lens[4];
	out[4].is_null = &nulls[4];
	out[5].buffer_type = MYSQL_TYPE_STRING;
	out[5].buffer = row->opcode;
	out[5].buffer_length = 16;
	out[5].length = &lens[5];
	out[5].is_null = &nulls[5];
	out[6].buffer_type = MYSQL_TYPE_LONG;
	out[6].buffer = &port;
	out[6].is_unsigned = 1;
	out[6].is_null = &nulls[6];
	out[7].buffer_type = MYSQL_TYPE_STRING;
	out[7].buffer = row->agent_host_id;
	out[7].buffer_length = 32;
	out[7].length = &lens[6];
	out[7].is_null = &nulls[7];
	out[8].buffer_type = MYSQL_TYPE_STRING;
	out[8].buffer = row->agent_state;
	out[8].buffer_length = 32;
	out[8].length = &lens[7];
	out[8].is_null = &nulls[8];
	out[9].buffer_type = MYSQL_TYPE_STRING;
	out[9].buffer = row->agent_opcode;
	out[9].buffer_length = 16;
	out[9].length = &lens[8];
	out[9].is_null = &nulls[9];
	if (mysql_stmt_bind_param(st, &param) != 0 || mysql_stmt_bind_result(st, out) != 0 ||
	    mysql_stmt_execute(st) != 0 || mysql_stmt_store_result(st) != 0) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return ACT_ERR;
	}
	if (mysql_stmt_fetch(st) == 0) {
		row->found = 1;
		finish_text(row->game_name, lens[0], sizeof row->game_name);
		finish_text(row->database_name, lens[1], sizeof row->database_name);
		finish_text(row->config_name, lens[2], sizeof row->config_name);
		finish_text(row->host_id, lens[3], sizeof row->host_id);
		finish_text(row->state, lens[4], sizeof row->state);
		finish_text(row->opcode, lens[5], sizeof row->opcode);
		finish_text(row->agent_host_id, lens[6], sizeof row->agent_host_id);
		finish_text(row->agent_state, lens[7], sizeof row->agent_state);
		finish_text(row->agent_opcode, lens[8], sizeof row->agent_opcode);
		row->host_null = nulls[3] ? 1 : 0;
		row->opcode_null = nulls[5] ? 1 : 0;
		row->port_null = nulls[6] ? 1 : 0;
		row->agent_host_null = nulls[7] ? 1 : 0;
		row->agent_opcode_null = nulls[9] ? 1 : 0;
		row->port = port;
		if (row->host_null)
			row->host_id[0] = '\0';
		if (row->opcode_null)
			row->opcode[0] = '\0';
		if (row->agent_host_null)
			row->agent_host_id[0] = '\0';
		if (row->agent_opcode_null)
			row->agent_opcode[0] = '\0';
		if (row->agent_state[0] == '\0')
			copy_str(row->agent_state, sizeof row->agent_state, "stopped");
	}
	mysql_stmt_close(st);
	return ACT_OK;
}

static int update_id(const char *sql, uint64_t id, my_ulonglong *affected)
{
	MYSQL_BIND b;
	uint64_t id_param = id;

	bind_u64(&b, &id_param);
	return exec_binds(sql, &b, 1, affected);
}

static int mark_failed(uint64_t id)
{
	static const char sql[] =
		"UPDATE core.catalog SET state = 'failed', opcode = NULL "
		"WHERE id = ?";

	/* opcode is the SQL NULL literal. This program does not store a new opcode. */
	return update_id(sql, id, NULL);
}

/* A missing ruleset or map stops the game. Start can be tried again
 * after the config names both. opcode is cleared either way.
 */
static int halt_game(uint64_t id)
{
	static const char sql[] =
		"UPDATE core.catalog SET state = 'stopped', opcode = NULL "
		"WHERE id = ?";

	return update_id(sql, id, NULL);
}

static int publish_port(uint64_t id, unsigned port, int require_opcode)
{
	const char *with_host = require_opcode
		? "UPDATE core.catalog SET published_port = ?, host_id = ? "
		  "WHERE id = ? AND opcode IS NOT NULL"
		: "UPDATE core.catalog SET published_port = ?, host_id = ? WHERE id = ?";
	const char *port_only = require_opcode
		? "UPDATE core.catalog SET published_port = ? "
		  "WHERE id = ? AND opcode IS NOT NULL"
		: "UPDATE core.catalog SET published_port = ? WHERE id = ?";
	MYSQL_BIND b[3];
	unsigned long host_len = 0;
	unsigned int port_param = port;
	uint64_t id_param = id;
	my_ulonglong affected = 0;
	int rc;

	/* A repeat of the same port changes no column. CLIENT_FOUND_ROWS makes
	 * affected count the matched row, so a restart is not mistaken for a
	 * cleared opcode. Once the host row is known missing, skip that update. */
	if (!host_fk_logged) {
		bind_u32(&b[0], &port_param);
		bind_str(&b[1], topo.host_id, &host_len);
		bind_u64(&b[2], &id_param);
		rc = exec_binds(with_host, b, 3, &affected);
		if (rc == 1452) {
			note(
				"host %s is not in core.hosts; the port is published without it\n",
				topo.host_id);
			host_fk_logged = 1;
		} else if (rc != ACT_OK) {
			return rc;
		}
	}
	if (host_fk_logged) {
		bind_u32(&b[0], &port_param);
		bind_u64(&b[1], &id_param);
		rc = exec_binds(port_only, b, 2, &affected);
	}
	if (rc != ACT_OK)
		return rc;
	if (require_opcode && affected == 0)
		return ACT_STALE;
	return ACT_OK;
}

static int mark_ready(uint64_t id, unsigned port)
{
	static const char sql[] =
		"UPDATE core.catalog SET state = 'ready', published_port = ?, "
		"game_heartbeat = UTC_TIMESTAMP(), opcode = NULL "
		"WHERE id = ? AND opcode IS NOT NULL";
	MYSQL_BIND b[2];
	unsigned int port_param = port;
	uint64_t id_param = id;
	my_ulonglong affected = 0;
	int rc;

	bind_u32(&b[0], &port_param);
	bind_u64(&b[1], &id_param);
	rc = exec_binds(sql, b, 2, &affected);
	if (rc != ACT_OK)
		return rc;
	return affected == 0 ? ACT_STALE : ACT_OK;
}

static int mark_stopped(uint64_t id)
{
	static const char sql[] =
		"UPDATE core.catalog SET state = 'stopped', opcode = NULL "
		"WHERE id = ? AND opcode IS NOT NULL";
	my_ulonglong affected = 0;
	int rc;

	rc = update_id(sql, id, &affected);
	if (rc != ACT_OK)
		return rc;
	return affected == 0 ? ACT_STALE : ACT_OK;
}

static int mark_destroy(uint64_t id)
{
	static const char sql[] =
		"UPDATE core.catalog SET state = 'destroy-requested' "
		"WHERE id = ? AND opcode = 'delete'";

	/* Same-state updates report zero changed rows. The statement succeeding is enough. */
	return update_id(sql, id, NULL);
}

static int stop_ready_row(uint64_t id)
{
	static const char sql[] =
		"UPDATE core.catalog SET state = 'stopped' "
		"WHERE id = ? AND state = 'ready'";

	return update_id(sql, id, NULL);
}

static int reconcile_ready(void)
{
	static const char sql[] =
		"UPDATE core.catalog SET state = 'stopped' "
		"WHERE state IN ('ready', 'failed') "
		"AND (host_id = ? OR host_id IS NULL)";
	MYSQL_BIND b;
	unsigned long len = 0;
	my_ulonglong affected = 0;
	int rc;

	/* No pair is running when this process starts, or after it exits.
	 * ready and failed are both stopped. The published port stays, so
	 * the next start binds the same number. NULL host_id is the row
	 * this process publishes when core.hosts has no matching host.
	 * pending stays pending so create can be sent again.
	 * destroy-requested stays so the next delete can finish the drop. */
	bind_str(&b, topo.host_id, &len);
	rc = exec_binds(sql, &b, 1, &affected);
	if (rc == ACT_OK && affected > 0)
		note("marked %llu game(s) stopped\n",
			(unsigned long long)affected);
	return rc;
}

/* No plane host is running when this process starts. ready means the
 * pid is alive. This does not touch pair state or pair opcode. */
static int reconcile_agents(void)
{
	static const char sql[] =
		"UPDATE core.catalog SET agent_state = 'stopped' "
		"WHERE agent_host_id = ? AND agent_state IN ('ready', 'failed')";
	MYSQL_BIND b;
	unsigned long len = 0;
	my_ulonglong affected = 0;
	int rc;

	bind_str(&b, topo.host_id, &len);
	rc = exec_binds(sql, &b, 1, &affected);
	if (rc == ACT_OK && affected > 0)
		note("marked %llu plane host(s) stopped\n",
			(unsigned long long)affected);
	return rc;
}

static int release_agent_opcodes(void)
{
	static const char sql[] =
		"UPDATE core.catalog SET agent_opcode = NULL "
		"WHERE agent_opcode IS NOT NULL AND agent_host_id = ?";
	MYSQL_BIND b;
	unsigned long len = 0;
	my_ulonglong affected = 0;
	int rc;

	bind_str(&b, topo.host_id, &len);
	rc = exec_binds(sql, &b, 1, &affected);
	if (rc == ACT_OK && affected > 0)
		note("cleared %llu stale agent opcode(s) at startup\n",
			(unsigned long long)affected);
	return rc;
}

/* The control message is not stored. An opcode written while this
 * process was down has nobody to finish it, and the admin will not
 * send another until the column is NULL. State is left as it stands.
 */
static int release_opcodes(void)
{
	static const char sql[] =
		"UPDATE core.catalog SET opcode = NULL "
		"WHERE opcode IS NOT NULL AND (host_id = ? OR host_id IS NULL)";
	MYSQL_BIND b;
	unsigned long len = 0;
	my_ulonglong affected = 0;
	int rc;

	bind_str(&b, topo.host_id, &len);
	rc = exec_binds(sql, &b, 1, &affected);
	if (rc == ACT_OK && affected > 0)
		note("cleared %llu stale opcode(s) at startup\n",
			(unsigned long long)affected);
	return rc;
}

static int config_taken(const char *config_name, uint64_t self)
{
	static const char sql[] =
		"SELECT COUNT(*) FROM core.catalog "
		"WHERE config_name = ? AND state = 'ready' AND id <> ?";
	MYSQL_STMT *st;
	MYSQL_BIND param[2];
	MYSQL_BIND out;
	unsigned long name_len = 0;
	uint64_t id_param = self;
	unsigned long long count = 0;
	my_bool is_null = 0;

	if (db_live(&catalog_db) != 0)
		return -1;
	st = mysql_stmt_init(catalog_db);
	if (st == NULL)
		return -1;
	if (mysql_stmt_prepare(st, sql, sizeof sql - 1) != 0) {
		mysql_stmt_close(st);
		return -1;
	}
	bind_str(&param[0], config_name, &name_len);
	bind_u64(&param[1], &id_param);
	memset(&out, 0, sizeof out);
	out.buffer_type = MYSQL_TYPE_LONGLONG;
	out.buffer = &count;
	out.is_unsigned = 1;
	out.is_null = &is_null;
	if (mysql_stmt_bind_param(st, param) != 0 || mysql_stmt_bind_result(st, &out) != 0 ||
	    mysql_stmt_execute(st) != 0 || mysql_stmt_store_result(st) != 0 ||
	    mysql_stmt_fetch(st) != 0) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	mysql_stmt_close(st);
	return count > 0 ? 1 : 0;
}

static int load_taken_ports(uint64_t self, int *taken, int *n_taken)
{
	static const char sql[] =
		"SELECT published_port FROM core.catalog "
		"WHERE published_port IS NOT NULL AND id <> ?";
	MYSQL_STMT *st;
	MYSQL_BIND param;
	MYSQL_BIND out;
	uint64_t id_param = self;
	unsigned int port = 0;
	my_bool is_null = 0;

	*n_taken = 0;
	if (db_live(&catalog_db) != 0)
		return -1;
	st = mysql_stmt_init(catalog_db);
	if (st == NULL)
		return -1;
	if (mysql_stmt_prepare(st, sql, sizeof sql - 1) != 0) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	bind_u64(&param, &id_param);
	memset(&out, 0, sizeof out);
	out.buffer_type = MYSQL_TYPE_LONG;
	out.buffer = &port;
	out.is_unsigned = 1;
	out.is_null = &is_null;
	if (mysql_stmt_bind_param(st, &param) != 0 ||
	    mysql_stmt_bind_result(st, &out) != 0 ||
	    mysql_stmt_execute(st) != 0 ||
	    mysql_stmt_store_result(st) != 0) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	for (;;) {
		int fr = mysql_stmt_fetch(st);

		if (fr == MYSQL_NO_DATA)
			break;
		if (fr != 0) {
			note("catalog: %s\n", mysql_stmt_error(st));
			mysql_stmt_close(st);
			return -1;
		}
		if (*n_taken >= TAKEN_MAX) {
			note("catalog port list is full\n");
			mysql_stmt_close(st);
			return -1;
		}
		if (!is_null)
			taken[(*n_taken)++] = (int)port;
	}
	mysql_stmt_close(st);
	return 0;
}

static struct pair *find_id(uint64_t id)
{
	int i;

	for (i = 0; i < PAIR_MAX; i++) {
		if (pairs[i].used && pairs[i].catalog_id == id)
			return &pairs[i];
	}
	return NULL;
}

static struct pair *find_pid(pid_t pid)
{
	int i;

	if (pid <= 0)
		return NULL;
	for (i = 0; i < PAIR_MAX; i++) {
		if (!pairs[i].used)
			continue;
		if (pairs[i].sim_pid == pid || pairs[i].comm_pid == pid ||
		    pairs[i].msg_pid == pid)
			return &pairs[i];
	}
	return NULL;
}

static struct pair *alloc_pair(uint64_t id, const char *database, const char *config_path)
{
	struct pair *g;
	int i;

	g = find_id(id);
	if (g != NULL)
		return g;
	pthread_mutex_lock(&pairs_mu);
	for (i = 0; i < PAIR_MAX; i++) {
		if (pairs[i].used)
			continue;
		memset(&pairs[i], 0, sizeof pairs[i]);
		pairs[i].used = 1;
		pairs[i].catalog_id = id;
		pairs[i].memfd = -1;
		pairs[i].queue_fd = -1;
		pairs[i].scaffold_fd = -1;
		pairs[i].sim_sup = -1;
		pairs[i].comm_sup = -1;
		pairs[i].to_comm = -1;
		pairs[i].to_msg = -1;
		pairs[i].backoff_ms = 1000;
		copy_str(pairs[i].database_name, sizeof pairs[i].database_name, database);
		copy_str(pairs[i].config_path, sizeof pairs[i].config_path, config_path);
		pthread_mutex_unlock(&pairs_mu);
		return &pairs[i];
	}
	pthread_mutex_unlock(&pairs_mu);
	return NULL;
}

static void close_fd(int *fd)
{
	if (*fd >= 0) {
		close(*fd);
		*fd = -1;
	}
}

static void close_pair_fds(struct pair *g)
{
	close_fd(&g->memfd);
	close_fd(&g->queue_fd);
	close_fd(&g->scaffold_fd);
	close_fd(&g->sim_sup);
	close_fd(&g->comm_sup);
	close_fd(&g->to_comm);
	close_fd(&g->to_msg);
}

static void free_pair(struct pair *g)
{
	if (g == NULL)
		return;
	close_pair_fds(g);
	pthread_mutex_lock(&pairs_mu);
	memset(g, 0, sizeof *g);
	pthread_mutex_unlock(&pairs_mu);
}

static int memory_holds(int port, uint64_t self)
{
	int i;

	for (i = 0; i < PAIR_MAX; i++) {
		if (!pairs[i].used || pairs[i].catalog_id == self)
			continue;
		if (pairs[i].port == port)
			return 1;
	}
	return 0;
}

static int listen_on(int port)
{
	int fd;
	int on = 1;
	struct sockaddr_in addr;

	fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
	if (fd < 0)
		return -1;
	setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on);
	memset(&addr, 0, sizeof addr);
	addr.sin_family = AF_INET;
	addr.sin_addr = bind_addr;
	addr.sin_port = htons((uint16_t)port);
	if (bind(fd, (struct sockaddr *)&addr, sizeof addr) != 0 ||
	    listen(fd, (int)PROTO_CONTROL_REGION_SESSION_CAP) != 0) {
		close(fd);
		return -1;
	}
	return fd;
}

static int bind_lowest(uint64_t self, int *port_out)
{
	int taken[TAKEN_MAX];
	int n_taken = 0;
	int base = topo.game_port_base;
	int count = topo.game_port_count;
	int i;

	if (load_taken_ports(self, taken, &n_taken) != 0)
		return -1;
	for (i = 0; i < count; i++) {
		int port = base + i;
		int busy = 0;
		int t;
		int fd;

		for (t = 0; t < n_taken; t++) {
			if (taken[t] == port)
				busy = 1;
		}
		if (busy || memory_holds(port, self))
			continue;
		fd = listen_on(port);
		if (fd >= 0) {
			*port_out = port;
			return fd;
		}
	}
	return -1;
}

static void spawn_attr(posix_spawnattr_t *attr)
{
	sigset_t def;
	sigset_t mask;

	posix_spawnattr_init(attr);
	sigemptyset(&def);
	sigaddset(&def, SIGHUP);
	sigaddset(&def, SIGTERM);
	sigaddset(&def, SIGINT);
	sigaddset(&def, SIGCHLD);
	sigemptyset(&mask);
	posix_spawnattr_setsigdefault(attr, &def);
	posix_spawnattr_setsigmask(attr, &mask);
	posix_spawnattr_setflags(attr, POSIX_SPAWN_SETSIGDEF | POSIX_SPAWN_SETSIGMASK);
}

static int relative_map_ok(const char *s)
{
	const char *p;

	if (s == NULL || s[0] == '\0' || s[0] == '/')
		return 0;
	for (p = s; *p != '\0'; ) {
		const char *slash = strchr(p, '/');
		size_t n = slash != NULL ? (size_t)(slash - p) : strlen(p);

		if (n == 0 || (n == 1 && p[0] == '.') ||
		    (n == 2 && p[0] == '.' && p[1] == '.'))
			return 0;
		if (slash == NULL)
			break;
		p = slash + 1;
	}
	return 1;
}

/* Directory that holds the game conf. config is an absolute path. */
static int conf_dir(const char *config, char *out, size_t out_n)
{
	char *slash;
	size_t n;

	if (config == NULL || config[0] != '/' || out_n == 0)
		return -1;
	n = strlen(config);
	if (n == 0 || n >= out_n)
		return -1;
	memcpy(out, config, n + 1);
	slash = strrchr(out, '/');
	if (slash == NULL || slash == out)
		return -1;
	*slash = '\0';
	return 0;
}

static int join_path(char *out, size_t out_n, const char *dir, const char *leaf)
{
	int n;

	n = snprintf(out, out_n, "%s/%s", dir, leaf);
	if (n < 0 || (size_t)n >= out_n)
		return -1;
	return 0;
}

static int require_dir(const char *path)
{
	struct stat st;

	if (stat(path, &st) != 0 || !S_ISDIR(st.st_mode)) {
		note("directory missing: %s\n", path);
		return -1;
	}
	return 0;
}

#define CONF_OK 1
#define CONF_BAD -1
#define CONF_ABSENT -2

struct game_conf {
	const char *config;
	char *out;
	size_t out_n;
	int map_found;
	int ruleset_found;
};

static int take_game_conf(const char *key, const char *value, void *ctx)
{
	struct game_conf *m = ctx;
	char dir[512];
	char *slash;
	int nw;

	if (strcmp(key, "simulation_trace") == 0 || strcmp(key, "flush") == 0 ||
	    strcmp(key, "pause") == 0 || strcmp(key, "agent-control") == 0)
		return 0;
	if (strcmp(key, "ruleset_name") == 0) {
		if (m->ruleset_found) {
			note("bad ruleset_name in %s\n", m->config);
			return -1;
		}
		if (value[0] == '\0')
			return 0;
		m->ruleset_found = 1;
		return 0;
	}
	if (strcmp(key, "root_store_location") != 0) {
		note("unknown key in %s\n", m->config);
		return -1;
	}
	if (value[0] == '\0') {
		if (m->map_found) {
			note("bad root_store_location in %s\n", m->config);
			return -1;
		}
		return 0;
	}
	if (m->map_found || !relative_map_ok(value)) {
		note("bad root_store_location in %s\n", m->config);
		return -1;
	}
	copy_str(dir, sizeof dir, m->config);
	slash = strrchr(dir, '/');
	if (slash == NULL || slash == dir) {
		note("config path has no directory in %s\n", m->config);
		return -1;
	}
	*slash = '\0';
	nw = snprintf(m->out, m->out_n, "%s/sim/%s", dir, value);
	if (nw < 0 || (size_t)nw >= m->out_n) {
		note("map path is too long in %s\n", m->config);
		return -1;
	}
	m->map_found = 1;
	return 0;
}

static void conf_why(int ruleset, int map, char *why, size_t why_n)
{
	const char *token = "no_ruleset_map";

	if (ruleset && !map)
		token = "no_map";
	else if (!ruleset && map)
		token = "no_ruleset";
	copy_str(why, why_n, token);
}

/* CONF_OK when out holds the store path and a ruleset is named.
 * CONF_ABSENT when ruleset_name or root_store_location is missing;
 * why receives no_ruleset, no_map, or no_ruleset_map. CONF_BAD when
 * the file is unusable for another reason. An empty value counts
 * as missing. The store path is <game>/sim/ plus the relative value.
 * Same key=value reader as the topology file.
 */
static int read_game_conf(const char *config, char *out, size_t out_n,
			  char *why, size_t why_n)
{
	struct game_conf loc;

	if (access(config, R_OK) != 0) {
		if (errno == ENOENT) {
			conf_why(0, 0, why, why_n);
			return CONF_ABSENT;
		}
		note("cannot read %s: %s\n", config, strerror(errno));
		return CONF_BAD;
	}
	loc.config = config;
	loc.out = out;
	loc.out_n = out_n;
	loc.map_found = 0;
	loc.ruleset_found = 0;
	if (parse_kv_file(config, take_game_conf, &loc) != 0)
		return CONF_BAD;
	if (!loc.ruleset_found || !loc.map_found) {
		conf_why(loc.ruleset_found, loc.map_found, why, why_n);
		return CONF_ABSENT;
	}
	if (access(out, R_OK) != 0) {
		note("cannot read map %s: %s\n", out, strerror(errno));
		return CONF_BAD;
	}
	return CONF_OK;
}

static int init_ring(int fd)
{
	void *mem;
	struct proto_msg_ring *head;

	if (ftruncate(fd, (off_t)PROTO_MSG_BYTES) != 0)
		return -1;
	mem = mmap(NULL, PROTO_MSG_BYTES, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
	if (mem == MAP_FAILED)
		return -1;
	memset(mem, 0, PROTO_MSG_BYTES);
	head = mem;
	head->magic = PROTO_MSG_MAGIC;
	head->version = PROTO_MSG_VERSION;
	head->slot_count = PROTO_MSG_SLOTS;
	head->slot_bytes = PROTO_MSG_SLOT;
	if (munmap(mem, PROTO_MSG_BYTES) != 0)
		return -1;
	return 0;
}

/* Resolved at startup when the role is core_daemons. An agent-only host
 * does not call this.
 */
static int message_binary(void)
{
	resolve_one(msg_path, sizeof msg_path, "MESSAGE", "message", 1);
	if (access(msg_path, X_OK) != 0) {
		note("message binary is missing\n");
		return -1;
	}
	return 0;
}

static int child_target_fd(int fd)
{
	return fd == STDOUT_FILENO || fd == STDERR_FILENO || fd == SUPERVISOR_FD ||
	       fd == CONTROL_FD || fd == LISTEN_FD || fd == MSG_TO_COMM_FD ||
	       fd == COMM_TO_MSG_FD || fd == QUEUE_FD || fd == SCAFFOLD_FD;
}

/* The control memfd is fd 9 once the logging connection is open, and
 * fd 9 is the queue slot. Dup2 of the queue onto 9, then close of the
 * original memfd number, closes the queue. Copy any source that sits
 * on a child slot aside before those slots are filled.
 */
static int park_source(posix_spawn_file_actions_t *fa, int fd, int *hi,
		       const int *held, int nheld)
{
	int park;
	int i;

	if (fd < 0)
		return -1;
	if (!child_target_fd(fd))
		return fd;
	park = *hi;
	for (;;) {
		int clash = child_target_fd(park);

		for (i = 0; i < nheld && !clash; i++) {
			if (held[i] == park)
				clash = 1;
		}
		if (!clash)
			break;
		park++;
	}
	posix_spawn_file_actions_adddup2(fa, fd, park);
	posix_spawn_file_actions_addclose(fa, fd);
	*hi = park + 1;
	return park;
}

static int spawn_child(const char *path, uint64_t catalog_id, char **argv, const char *cwd,
		       int sup_fd, int memfd, int queue_fd, int scaffold_fd,
		       int game_fd, int log_fd, int to_comm, int to_msg, pid_t *pid)
{
	posix_spawn_file_actions_t fa;
	posix_spawnattr_t attr;
	int held[8];
	int nheld = 0;
	int hi = 32;
	int src_log;
	int src_sup;
	int src_mem;
	int src_queue;
	int src_scaffold;
	int src_game;
	int src_to_comm;
	int src_to_msg;
	int rc;

	if (cwd == NULL || cwd[0] == '\0')
		return -1;
	if (log_fd >= 0)
		held[nheld++] = log_fd;
	if (sup_fd >= 0)
		held[nheld++] = sup_fd;
	if (memfd >= 0)
		held[nheld++] = memfd;
	if (queue_fd >= 0)
		held[nheld++] = queue_fd;
	if (scaffold_fd >= 0)
		held[nheld++] = scaffold_fd;
	if (game_fd >= 0)
		held[nheld++] = game_fd;
	if (to_comm >= 0)
		held[nheld++] = to_comm;
	if (to_msg >= 0)
		held[nheld++] = to_msg;
	posix_spawn_file_actions_init(&fa);
	rc = posix_spawn_file_actions_addchdir_np(&fa, cwd);
	if (rc != 0) {
		note("chdir %s: %s\n", cwd, strerror(rc));
		posix_spawn_file_actions_destroy(&fa);
		return -1;
	}
	src_log = park_source(&fa, log_fd, &hi, held, nheld);
	src_sup = park_source(&fa, sup_fd, &hi, held, nheld);
	src_mem = park_source(&fa, memfd, &hi, held, nheld);
	src_queue = park_source(&fa, queue_fd, &hi, held, nheld);
	src_scaffold = park_source(&fa, scaffold_fd, &hi, held, nheld);
	src_game = park_source(&fa, game_fd, &hi, held, nheld);
	src_to_comm = park_source(&fa, to_comm, &hi, held, nheld);
	src_to_msg = park_source(&fa, to_msg, &hi, held, nheld);
	if (src_log >= 0) {
		posix_spawn_file_actions_adddup2(&fa, src_log, STDOUT_FILENO);
		posix_spawn_file_actions_adddup2(&fa, src_log, STDERR_FILENO);
	}
	if (src_sup >= 0)
		posix_spawn_file_actions_adddup2(&fa, src_sup, SUPERVISOR_FD);
	if (src_mem >= 0)
		posix_spawn_file_actions_adddup2(&fa, src_mem, CONTROL_FD);
	if (src_queue >= 0)
		posix_spawn_file_actions_adddup2(&fa, src_queue, QUEUE_FD);
	if (src_scaffold >= 0)
		posix_spawn_file_actions_adddup2(&fa, src_scaffold, SCAFFOLD_FD);
	if (src_game >= 0)
		posix_spawn_file_actions_adddup2(&fa, src_game, LISTEN_FD);
	if (src_to_comm >= 0)
		posix_spawn_file_actions_adddup2(&fa, src_to_comm, MSG_TO_COMM_FD);
	if (src_to_msg >= 0)
		posix_spawn_file_actions_adddup2(&fa, src_to_msg, COMM_TO_MSG_FD);
	if (src_log >= 0 && src_log != STDOUT_FILENO && src_log != STDERR_FILENO)
		posix_spawn_file_actions_addclose(&fa, src_log);
	if (src_sup >= 0 && src_sup != SUPERVISOR_FD)
		posix_spawn_file_actions_addclose(&fa, src_sup);
	if (src_mem >= 0 && src_mem != CONTROL_FD)
		posix_spawn_file_actions_addclose(&fa, src_mem);
	if (src_queue >= 0 && src_queue != QUEUE_FD)
		posix_spawn_file_actions_addclose(&fa, src_queue);
	if (src_scaffold >= 0 && src_scaffold != SCAFFOLD_FD)
		posix_spawn_file_actions_addclose(&fa, src_scaffold);
	if (src_game >= 0 && src_game != LISTEN_FD)
		posix_spawn_file_actions_addclose(&fa, src_game);
	if (src_to_comm >= 0 && src_to_comm != MSG_TO_COMM_FD)
		posix_spawn_file_actions_addclose(&fa, src_to_comm);
	if (src_to_msg >= 0 && src_to_msg != COMM_TO_MSG_FD)
		posix_spawn_file_actions_addclose(&fa, src_to_msg);
	spawn_attr(&attr);
	rc = posix_spawn(pid, path, &fa, &attr, (char *const *)argv, (char *const *)child_env);
	posix_spawn_file_actions_destroy(&fa);
	posix_spawnattr_destroy(&attr);
	if (rc != 0) {
		note("catalog %llu posix_spawn %s: %s\n",
		     (unsigned long long)catalog_id, path, strerror(rc));
		return -1;
	}
	return 0;
}

static void note_exit(pid_t pid, int status, uint64_t catalog_id, const char *config_name);

static int spawn_on(struct pair *g, int listen_fd)
{
	int sim_sv[2] = {-1, -1};
	int comm_sv[2] = {-1, -1};
	int memfd = -1;
	int queue_fd = -1;
	int scaffold_fd = -1;
	int sim_log = -1;
	int comm_log = -1;
	int msg_log = -1;
	int to_comm = -1;
	int to_msg = -1;
	char map_path[512];
	char home[512];
	char sim_cwd[512];
	char port_text[8];
	char catalog_text[32];
	char *sim_argv[24];
	int sim_argc = 0;
	pid_t sim_pid = 0;
	pid_t comm_pid = 0;
	pid_t msg_pid = 0;
	int status = 0;
	int map_rc;
	char why[32];

	g->config_fault[0] = '\0';
	map_rc = read_game_conf(g->config_path, map_path, sizeof map_path, why, sizeof why);
	if (map_rc == CONF_ABSENT) {
		copy_str(g->config_fault, sizeof g->config_fault, why);
		goto fail;
	}
	if (map_rc != CONF_OK)
		goto fail;
	if (conf_dir(g->config_path, home, sizeof home) != 0 ||
	    join_path(sim_cwd, sizeof sim_cwd, home, "sim") != 0 ||
	    require_dir(sim_cwd) != 0)
		goto fail;
	memfd = memfd_create("masterd-ctl", MFD_CLOEXEC);
	if (memfd < 0 || ftruncate(memfd, sizeof(struct proto_control_region)) != 0)
		goto fail;
	queue_fd = memfd_create("masterd-queue", MFD_CLOEXEC);
	scaffold_fd = memfd_create("masterd-scaffold", MFD_CLOEXEC);
	if (queue_fd < 0 || scaffold_fd < 0)
		goto fail;
	to_comm = memfd_create("masterd-to-comm", MFD_CLOEXEC);
	to_msg = memfd_create("masterd-to-msg", MFD_CLOEXEC);
	if (to_comm < 0 || to_msg < 0 || init_ring(to_comm) != 0 || init_ring(to_msg) != 0)
		goto fail;
	if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sim_sv) != 0)
		goto fail;
	if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, comm_sv) != 0)
		goto fail;
	snprintf(port_text, sizeof port_text, "%d", g->port);
	snprintf(catalog_text, sizeof catalog_text, "%llu",
		(unsigned long long)g->catalog_id);
	sim_argv[sim_argc++] = sim_path;
	sim_argv[sim_argc++] = "--supervisor-fd";
	sim_argv[sim_argc++] = "3";
	sim_argv[sim_argc++] = "--control-fd";
	sim_argv[sim_argc++] = "4";
	sim_argv[sim_argc++] = "--queue-fd";
	sim_argv[sim_argc++] = "9";
	sim_argv[sim_argc++] = "--scaffold-fd";
	sim_argv[sim_argc++] = "16";
	sim_argv[sim_argc++] = "--map";
	sim_argv[sim_argc++] = map_path;
	sim_argv[sim_argc++] = "--database";
	sim_argv[sim_argc++] = g->database_name;
	sim_argv[sim_argc++] = "--config";
	sim_argv[sim_argc++] = g->config_path;
	sim_argv[sim_argc++] = "--cnf";
	sim_argv[sim_argc++] = sim_cnf_path;
	sim_argv[sim_argc++] = NULL;
	{
		char *comm_argv[28];
		int comm_argc = 0;
		char *msg_argv[12];
		int msg_argc = 0;

		comm_argv[comm_argc++] = comm_path;
		comm_argv[comm_argc++] = "--supervisor-fd";
		comm_argv[comm_argc++] = "3";
		comm_argv[comm_argc++] = "--control-fd";
		comm_argv[comm_argc++] = "4";
		comm_argv[comm_argc++] = "--queue-fd";
		comm_argv[comm_argc++] = "9";
		comm_argv[comm_argc++] = "--scaffold-fd";
		comm_argv[comm_argc++] = "16";
		comm_argv[comm_argc++] = "--listen-fd";
		comm_argv[comm_argc++] = "6";
		comm_argv[comm_argc++] = "--port";
		comm_argv[comm_argc++] = port_text;
		comm_argv[comm_argc++] = "--database";
		comm_argv[comm_argc++] = g->database_name;
		comm_argv[comm_argc++] = "--catalog-id";
		comm_argv[comm_argc++] = catalog_text;
		comm_argv[comm_argc++] = "--config";
		comm_argv[comm_argc++] = g->config_path;
		comm_argv[comm_argc++] = "--cnf";
		comm_argv[comm_argc++] = comm_cnf_path;
		comm_argv[comm_argc++] = "--bus-read-fd";
		comm_argv[comm_argc++] = "7";
		comm_argv[comm_argc++] = "--bus-write-fd";
		comm_argv[comm_argc++] = "8";
		comm_argv[comm_argc++] = NULL;
		sim_log = open_pair_log("simulation", g->catalog_id);
		comm_log = open_pair_log("communication", g->catalog_id);
		if (spawn_child(sim_path, g->catalog_id, sim_argv, sim_cwd, sim_sv[1], memfd, queue_fd,
				scaffold_fd, -1, sim_log, -1, -1, &sim_pid) != 0)
			goto fail;
		if (spawn_child(comm_path, g->catalog_id, comm_argv, home, comm_sv[1], memfd,
				queue_fd, scaffold_fd, listen_fd, comm_log, to_comm, to_msg,
				&comm_pid) != 0)
			goto fail;
		msg_argv[msg_argc++] = msg_path;
		msg_argv[msg_argc++] = "--database";
		msg_argv[msg_argc++] = g->database_name;
		msg_argv[msg_argc++] = "--cnf";
		msg_argv[msg_argc++] = msg_cnf_path;
		msg_argv[msg_argc++] = "--read-fd";
		msg_argv[msg_argc++] = "8";
		msg_argv[msg_argc++] = "--write-fd";
		msg_argv[msg_argc++] = "7";
		msg_argv[msg_argc++] = NULL;
		msg_log = open_pair_log("message", g->catalog_id);
		if (spawn_child(msg_path, g->catalog_id, msg_argv, home, -1, -1, -1, -1, -1, msg_log,
				to_comm, to_msg, &msg_pid) != 0)
			goto fail;
		close_fd(&sim_log);
		close_fd(&comm_log);
		close_fd(&msg_log);
	}
	close(listen_fd);
	listen_fd = -1;
	close(sim_sv[1]);
	close(comm_sv[1]);
	sim_sv[1] = -1;
	comm_sv[1] = -1;
	g->memfd = memfd;
	g->queue_fd = queue_fd;
	g->scaffold_fd = scaffold_fd;
	queue_fd = -1;
	scaffold_fd = -1;
	g->sim_sup = sim_sv[0];
	g->comm_sup = comm_sv[0];
	g->to_comm = to_comm;
	g->to_msg = to_msg;
	to_comm = -1;
	to_msg = -1;
	g->pending_respawn = 0;
	g->stopping = 0;
	if (waitpid(sim_pid, &status, WNOHANG) == sim_pid) {
		note_exit(sim_pid, status, g->catalog_id, NULL);
		sim_pid = 0;
	}
	if (waitpid(comm_pid, &status, WNOHANG) == comm_pid) {
		note_exit(comm_pid, status, g->catalog_id, NULL);
		comm_pid = 0;
	}
	if (msg_pid > 0 && waitpid(msg_pid, &status, WNOHANG) == msg_pid) {
		note_exit(msg_pid, status, g->catalog_id, NULL);
		msg_pid = 0;
	}
	g->sim_pid = sim_pid;
	g->comm_pid = comm_pid;
	g->msg_pid = msg_pid;
	if (sim_pid == 0 || comm_pid == 0 || msg_pid == 0)
		goto fail_after;
	return 0;

fail_after:
	if (g->sim_pid > 0)
		kill(g->sim_pid, SIGKILL);
	if (g->comm_pid > 0)
		kill(g->comm_pid, SIGKILL);
	if (g->msg_pid > 0)
		kill(g->msg_pid, SIGKILL);
	if (g->sim_pid > 0)
		waitpid(g->sim_pid, &status, 0);
	if (g->comm_pid > 0)
		waitpid(g->comm_pid, &status, 0);
	if (g->msg_pid > 0)
		waitpid(g->msg_pid, &status, 0);
	g->sim_pid = 0;
	g->comm_pid = 0;
	g->msg_pid = 0;
	close_pair_fds(g);
	return -1;

fail:
	if (sim_pid > 0) {
		kill(sim_pid, SIGKILL);
		waitpid(sim_pid, &status, 0);
	}
	if (comm_pid > 0) {
		kill(comm_pid, SIGKILL);
		waitpid(comm_pid, &status, 0);
	}
	if (msg_pid > 0) {
		kill(msg_pid, SIGKILL);
		waitpid(msg_pid, &status, 0);
	}
	close_fd(&listen_fd);
	close_fd(&memfd);
	close_fd(&queue_fd);
	close_fd(&scaffold_fd);
	close_fd(&to_comm);
	close_fd(&to_msg);
	close_fd(&sim_log);
	close_fd(&comm_log);
	close_fd(&msg_log);
	close_fd(&sim_sv[0]);
	close_fd(&sim_sv[1]);
	close_fd(&comm_sv[0]);
	close_fd(&comm_sv[1]);
	return -1;
}

static int bring_up(struct pair *g, int exact_port, int from_command)
{
	int fd;
	int port = exact_port;
	int rc;

	if (exact_port > 0) {
		fd = listen_on(exact_port);
		if (fd < 0) {
			note("catalog %llu bind %d failed: %s\n",
			     (unsigned long long)g->catalog_id, exact_port, strerror(errno));
			return ACT_ERR;
		}
	} else {
		fd = bind_lowest(g->catalog_id, &port);
		if (fd < 0) {
			note("catalog %llu game port range is exhausted\n",
			     (unsigned long long)g->catalog_id);
			return ACT_ERR;
		}
	}
	g->port = port;
	rc = publish_port(g->catalog_id, (unsigned)port, from_command);
	if (rc != ACT_OK) {
		close(fd);
		g->port = 0;
		return rc;
	}
	if (spawn_on(g, fd) != 0) {
		g->port = 0;
		if (g->config_fault[0] != '\0')
			return ACT_CONFIG;
		return ACT_ERR;
	}
	note("catalog %llu listening on %d\n",
		(unsigned long long)g->catalog_id, port);
	return ACT_OK;
}

static int set_agent_row(uint64_t id, const char *state, int clear_op)
{
	static const char keep_sql[] =
		"UPDATE core.catalog SET agent_state = ? WHERE id = ?";
	static const char clear_sql[] =
		"UPDATE core.catalog SET agent_state = ?, agent_opcode = NULL WHERE id = ?";
	MYSQL_BIND b[2];
	unsigned long state_len = 0;
	uint64_t id_param = id;

	bind_str(&b[0], state, &state_len);
	bind_u64(&b[1], &id_param);
	return exec_binds(clear_op ? clear_sql : keep_sql, b, 2, NULL);
}

static int claim_agent_host(uint64_t id)
{
	static const char sql[] =
		"UPDATE core.catalog SET agent_host_id = ? WHERE id = ?";
	MYSQL_BIND b[2];
	unsigned long len = 0;
	uint64_t id_param = id;

	bind_str(&b[0], topo.host_id, &len);
	bind_u64(&b[1], &id_param);
	return exec_binds(sql, b, 2, NULL) == ACT_OK ? 0 : -1;
}

static struct plane *find_plane_pid(pid_t pid)
{
	int i;

	if (pid <= 0)
		return NULL;
	for (i = 0; i < PLANE_MAX; i++) {
		if (planes[i].used && planes[i].pid == pid)
			return &planes[i];
	}
	return NULL;
}

static struct plane *find_plane_id(uint64_t id)
{
	int i;

	for (i = 0; i < PLANE_MAX; i++) {
		if (planes[i].used && planes[i].catalog_id == id)
			return &planes[i];
	}
	return NULL;
}

/* 1 when pid belonged to a plane host. An unexpected exit is failed
 * and is not respawned. A stop or shutdown owns the row update. */
static int reap_plane(pid_t pid)
{
	struct plane *p = find_plane_pid(pid);

	if (p == NULL)
		return 0;
	p->pid = 0;
	if (!p->expect_exit && !atomic_load(&shutting_down)) {
		set_agent_row(p->catalog_id, "failed", 1);
		note("plane host %s exited\n", p->config_name);
		p->used = 0;
	}
	return 1;
}

static void note_exit(pid_t pid, int status, uint64_t catalog_id, const char *config_name)
{
	int exited;
	int code;

	if (WIFEXITED(status)) {
		exited = 1;
		code = WEXITSTATUS(status);
	} else if (WIFSIGNALED(status)) {
		exited = 0;
		code = WTERMSIG(status);
	} else {
		return;
	}
	if (config_name == NULL && catalog_id == 0) {
		struct plane *plane = find_plane_pid(pid);
		struct pair *g;

		if (plane != NULL)
			config_name = plane->config_name;
		else if ((g = find_pid(pid)) != NULL)
			catalog_id = g->catalog_id;
	}
	if (config_name != NULL && config_name[0] != '\0') {
		if (exited)
			note("plane host %s pid %ld exited %d\n", config_name, (long)pid, code);
		else
			note("plane host %s pid %ld signal %d\n", config_name, (long)pid, code);
		return;
	}
	if (catalog_id != 0) {
		if (exited)
			note("catalog %llu pid %ld exited %d\n",
			     (unsigned long long)catalog_id, (long)pid, code);
		else
			note("catalog %llu pid %ld signal %d\n",
			     (unsigned long long)catalog_id, (long)pid, code);
		return;
	}
	if (exited)
		note("pid %ld exited %d\n", (long)pid, code);
	else
		note("pid %ld signal %d\n", (long)pid, code);
}

static void reap(void)
{
	for (;;) {
		int status = 0;
		pid_t pid = waitpid(-1, &status, WNOHANG);
		struct pair *g;

		if (pid <= 0)
			break;
		note_exit(pid, status, 0, NULL);
		if (reap_plane(pid))
			continue;
		g = find_pid(pid);
		if (g == NULL)
			continue;
		if (g->sim_pid == pid)
			g->sim_pid = 0;
		if (g->comm_pid == pid)
			g->comm_pid = 0;
		if (g->msg_pid == pid)
			g->msg_pid = 0;
		if (g->sim_pid == 0 && g->comm_pid == 0 && g->msg_pid == 0) {
			close_pair_fds(g);
			if (!g->stopping && !atomic_load(&shutting_down)) {
				g->pending_respawn = 1;
				g->respawn_at = mono_ms() + g->backoff_ms;
				if (g->backoff_ms < 30000)
					g->backoff_ms *= 2;
				note("catalog %llu core_daemons exited; replacing\n",
					(unsigned long long)g->catalog_id);
			}
			continue;
		}
		if (!g->stopping) {
			if (g->sim_pid > 0)
				kill(g->sim_pid, SIGTERM);
			if (g->comm_pid > 0)
				kill(g->comm_pid, SIGTERM);
			if (g->msg_pid > 0)
				kill(g->msg_pid, SIGTERM);
		}
	}
}

static void drain_signals(int during_stop)
{
	struct signalfd_siginfo info;

	for (;;) {
		ssize_t n = read(signal_fd, &info, sizeof info);

		if (n < 0)
			return;
		if (n != (ssize_t)sizeof info)
			return;
		if (info.ssi_signo == SIGCHLD) {
			reap();
		} else if (info.ssi_signo == SIGTERM || info.ssi_signo == SIGINT) {
			if (during_stop || atomic_load(&shutting_down))
				kill_fast = 1;
			else
				atomic_store(&shutting_down, 1);
		} else if (info.ssi_signo == SIGHUP) {
			hup_pending = 1;
		}
	}
}

static void stop_processes(struct pair *g)
{
	int64_t deadline;
	struct timespec pause;

	if (g == NULL)
		return;
	g->stopping = 1;
	g->pending_respawn = 0;
	if (g->sim_pid > 0)
		kill(g->sim_pid, SIGTERM);
	if (g->comm_pid > 0)
		kill(g->comm_pid, SIGTERM);
	if (g->msg_pid > 0)
		kill(g->msg_pid, SIGTERM);
	deadline = mono_ms() + (kill_fast ? 0 : 10000);
	pause.tv_sec = 0;
	pause.tv_nsec = 50000000;
	while ((g->sim_pid > 0 || g->comm_pid > 0 || g->msg_pid > 0) && mono_ms() < deadline) {
		drain_signals(1);
		reap();
		if (g->sim_pid > 0 || g->comm_pid > 0 || g->msg_pid > 0)
			nanosleep(&pause, NULL);
	}
	if (g->sim_pid > 0)
		kill(g->sim_pid, SIGKILL);
	if (g->comm_pid > 0)
		kill(g->comm_pid, SIGKILL);
	if (g->msg_pid > 0)
		kill(g->msg_pid, SIGKILL);
	deadline = mono_ms() + 2000;
	while ((g->sim_pid > 0 || g->comm_pid > 0 || g->msg_pid > 0) && mono_ms() < deadline) {
		reap();
		nanosleep(&pause, NULL);
	}
	g->sim_pid = 0;
	g->comm_pid = 0;
	g->msg_pid = 0;
	close_pair_fds(g);
}

static int fill_pair(struct pair *g, const struct row *row)
{
	int n;

	copy_str(g->database_name, sizeof g->database_name, row->database_name);
	n = snprintf(g->config_path, sizeof g->config_path, "%s/%s/%s.conf",
		topo.game_root, row->config_name, row->config_name);
	if (n < 0 || (size_t)n >= sizeof g->config_path)
		return -1;
	return 0;
}

static char control_host[64];
static int control_port_live;
static int threads_up;

static int refresh_live(uint64_t id)
{
	static const char sql[] =
		"UPDATE core.catalog SET game_heartbeat = UTC_TIMESTAMP() "
		"WHERE id = ? AND state = 'ready'";

	return update_id(sql, id, NULL);
}

static int clear_opcode(uint64_t id)
{
	static const char pair_sql[] =
		"UPDATE core.catalog SET opcode = NULL "
		"WHERE id = ? AND opcode IS NOT NULL";
	static const char agent_sql[] =
		"UPDATE core.catalog SET agent_opcode = NULL "
		"WHERE id = ? AND agent_opcode IS NOT NULL";
	const char *sql = clear_agent_column ? agent_sql : pair_sql;
	my_ulonglong affected = 0;
	int rc;

	rc = update_id(sql, id, &affected);
	if (rc != ACT_OK)
		return rc;
	return affected == 0 ? ACT_STALE : ACT_OK;
}

static void reject_state(uint64_t id, const char *opcode, const char *state)
{
	note("catalog %llu %s rejected in state %s\n",
		(unsigned long long)id, opcode, state);
	/* The game is already in some other state. Consume the request
	 * and leave state, port, host, and heartbeat alone. */
	clear_opcode(id);
}

static struct pair *prepare_slot(uint64_t id, const struct row *row)
{
	struct pair *g;
	char path[512];
	int taken;
	int n;

	if (!ident_ok(row->game_name) || !ident_ok(row->database_name) || !ident_ok(row->config_name))
		return NULL;
	if (reserved_database(row->database_name))
		return NULL;
	taken = config_taken(row->config_name, id);
	if (taken != 0)
		return NULL;
	n = snprintf(path, sizeof path, "%s/%s/%s.conf",
		topo.game_root, row->config_name, row->config_name);
	if (n < 0 || (size_t)n >= sizeof path)
		return NULL;
	g = find_id(id);
	if (g != NULL) {
		stop_processes(g);
		free_pair(g);
	}
	return alloc_pair(id, row->database_name, path);
}

static void note_audit(const char *target, const char *action, const char *outcome);
static int insert_audit(MYSQL *db, const struct audit_row *row);

static void audit_plane(const char *target, const char *action, const char *outcome)
{
	struct audit_row row;
	const char *actor = topo.host_id[0] != '\0' ? topo.host_id : "gamed";

	/* Shutdown joins the logging thread before this can run, so a
	 * queued row would have nobody to insert it. */
	if (atomic_load(&shutting_down)) {
		if (catalog_db == NULL)
			return;
		memset(&row, 0, sizeof row);
		copy_str(row.actor, sizeof row.actor, actor);
		copy_str(row.target, sizeof row.target, target != NULL ? target : "");
		copy_str(row.action, sizeof row.action, action);
		copy_str(row.outcome, sizeof row.outcome, outcome);
		insert_audit(catalog_db, &row);
		return;
	}
	note_audit(target, action, outcome);
}
static void stop_for_config(struct pair *g, uint64_t id);

static void finish_up(struct pair *g, uint64_t id, int rc)
{
	if (rc == ACT_OK)
		rc = mark_ready(id, (unsigned)g->port);
	if (rc == ACT_CONFIG) {
		stop_for_config(g, id);
		return;
	}
	if (rc != ACT_OK) {
		stop_processes(g);
		free_pair(g);
		if (rc != ACT_STALE)
			mark_failed(id);
		return;
	}
	note("catalog %llu ready on port %d\n",
		(unsigned long long)id, g->port);
}

static uint16_t opcode_of(const char *text);
static int host_ok(const struct row *row, const struct request *req);
static int names_ok(const struct row *row, const struct request *req);
static void fail_pair(struct pair *g, uint64_t id);

static int exec_sql(const char *sql)
{
	int next;

	if (db_live(&catalog_db) != 0)
		return -1;
	if (mysql_query(catalog_db, sql) != 0) {
		note("schema: %s\n", mysql_error(catalog_db));
		return -1;
	}
	/* CALL can leave further results. A plain DDL statement has none. */
	for (;;) {
		MYSQL_RES *res = mysql_store_result(catalog_db);

		if (res != NULL)
			mysql_free_result(res);
		next = mysql_next_result(catalog_db);
		if (next == 0)
			continue;
		if (next < 0)
			return 0;
		note("schema: %s\n", mysql_error(catalog_db));
		return -1;
	}
}

/* Same tables as historian bootstrap-game.sql. This account has no
 * GRANT OPTION. core.grant_game_accounts applies the privileges.
 * A failure leaves any database this attempt already created.
 * Delete is the drop path.
 */
static int apply_game_schema(const char *database)
{
	static const char *tables[] = {
		"CREATE TABLE IF NOT EXISTS `%s`.active_player ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" user_id BIGINT UNSIGNED NOT NULL,"
		" key_hash VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" expires_at TIMESTAMP NULL DEFAULT NULL,"
		" non_expiring TINYINT(1) NOT NULL DEFAULT 0,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" PRIMARY KEY (id),"
		" UNIQUE KEY active_player_key (key_hash),"
		" UNIQUE KEY active_player_user (user_id),"
		" CONSTRAINT active_player_non_expiring CHECK (non_expiring IN (0, 1)),"
		" CONSTRAINT active_player_user FOREIGN KEY (user_id) REFERENCES core.users (id)"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.player_profile ("
		" user_id BIGINT UNSIGNED NOT NULL,"
		" display_name VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" team_map TINYINT(1) NOT NULL DEFAULT 0,"
		" spawn_x INT NULL DEFAULT NULL,"
		" spawn_y INT NULL DEFAULT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
		" PRIMARY KEY (user_id),"
		" CONSTRAINT player_profile_name_shape CHECK ("
		" display_name IS NULL OR display_name REGEXP '^[A-Za-z][A-Za-z0-9_]{0,31}$'),"
		" CONSTRAINT player_profile_team_map CHECK (team_map IN (0, 1)),"
		" CONSTRAINT player_profile_spawn_pair CHECK ("
		" (spawn_x IS NULL AND spawn_y IS NULL) OR"
		" (spawn_x IS NOT NULL AND spawn_y IS NOT NULL)),"
		" CONSTRAINT player_profile_user FOREIGN KEY (user_id) REFERENCES core.users (id)"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.board_thread ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" author_id BIGINT UNSIGNED NOT NULL,"
		" title VARCHAR(255) NOT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" PRIMARY KEY (id),"
		" KEY board_thread_author (author_id),"
		" CONSTRAINT board_thread_author FOREIGN KEY (author_id) REFERENCES core.users (id)"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.board_post ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" thread_id BIGINT UNSIGNED NOT NULL,"
		" author_id BIGINT UNSIGNED NOT NULL,"
		" body TEXT NOT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" PRIMARY KEY (id),"
		" KEY board_post_thread (thread_id, id),"
		" KEY board_post_author (author_id),"
		" CONSTRAINT board_post_thread FOREIGN KEY (thread_id) REFERENCES `%s`.board_thread (id) ON DELETE CASCADE,"
		" CONSTRAINT board_post_author FOREIGN KEY (author_id) REFERENCES core.users (id)"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.message ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" sender_id BIGINT UNSIGNED NOT NULL,"
		" recipient_id BIGINT UNSIGNED NOT NULL,"
		" body TEXT NOT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" PRIMARY KEY (id),"
		" KEY message_recipient (recipient_id, id),"
		" KEY message_sender (sender_id, id),"
		" CONSTRAINT message_sender FOREIGN KEY (sender_id) REFERENCES core.users (id),"
		" CONSTRAINT message_recipient FOREIGN KEY (recipient_id) REFERENCES core.users (id)"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.communication_log ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" event_kind VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" user_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" agent_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" ip VARCHAR(45) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" reason VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" PRIMARY KEY (id),"
		" KEY communication_log_user (user_id),"
		" KEY communication_log_agent (agent_id),"
		" CONSTRAINT communication_log_kind CHECK (event_kind IN ('request', 'connection', 'disconnection', 'denial', 'disconnect_client', 'disconnect_idle', 'disconnect_expiry', 'disconnect_second_login', 'disconnect_error', 'disconnect_kick')),"
		" CONSTRAINT communication_log_reason CHECK (reason IS NULL OR reason IN ('timeout', 'short read', 'bad magic', 'bad version', 'bad type', 'bad size', 'bad reserved', 'unknown key', 'non-expiring', 'expired', 'database down', 'not a member', 'team membership', 'agent id', 'server full', 'caste')),"
		" CONSTRAINT communication_log_user FOREIGN KEY (user_id) REFERENCES core.users (id)"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.simulation_log ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" sim_tick BIGINT UNSIGNED NOT NULL,"
		" generation BIGINT UNSIGNED NULL DEFAULT NULL,"
		" world_version BIGINT UNSIGNED NOT NULL,"
		" event_kind VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" actor_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" caste_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" action VARCHAR(32) NOT NULL,"
		" action_id SMALLINT UNSIGNED NULL DEFAULT NULL,"
		" target VARCHAR(64) NULL DEFAULT NULL,"
		" target_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" target_kind INT UNSIGNED NULL DEFAULT NULL,"
		" target_actor_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" entity_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" entity_kind INT UNSIGNED NULL DEFAULT NULL,"
		" resource_kind INT UNSIGNED NULL DEFAULT NULL,"
		" x INT NULL DEFAULT NULL,"
		" y INT NULL DEFAULT NULL,"
		" amount INT NULL DEFAULT NULL,"
		" source VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" old_value VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" new_value VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" detail VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" outcome VARCHAR(32) NOT NULL,"
		" log_rank TINYINT UNSIGNED NOT NULL,"
		" created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),"
		" PRIMARY KEY (id),"
		" KEY simulation_log_tick (sim_tick, id),"
		" KEY simulation_log_actor (actor_id),"
		" KEY simulation_log_kind (event_kind, sim_tick),"
		" CONSTRAINT simulation_log_rank CHECK (log_rank BETWEEN 1 AND 100),"
		" CONSTRAINT simulation_log_source CHECK (source IS NULL OR source IN ('gm', 'world', 'agent')),"
		" CONSTRAINT simulation_log_kind CHECK (event_kind IN ("
		"'world_start', 'world_stop', 'session_start', 'session_stop',"
		"'season', 'battle', 'first_contact',"
		"'entity_created', 'entity_destroyed', 'entity_released',"
		"'trace_mode', 'trace_target', 'log_drop',"
		"'command_rejected', 'command_accepted', 'position_settled',"
		"'inventory_change', 'vitals_change', 'affordance_rebuilt',"
		"'birth', 'death'))"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.agent ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" agent_name VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" config_name VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" key_hash VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" PRIMARY KEY (id),"
		" UNIQUE KEY agent_name (agent_name),"
		" UNIQUE KEY agent_key (key_hash),"
		" CONSTRAINT agent_name_shape CHECK (agent_name REGEXP '^[A-Za-z][A-Za-z0-9_]{0,31}$'),"
		" CONSTRAINT agent_config_name_shape CHECK (config_name REGEXP '^[A-Za-z][A-Za-z0-9_]{0,31}$')"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.agent_log ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" sim_tick BIGINT UNSIGNED NOT NULL,"
		" generation BIGINT UNSIGNED NOT NULL,"
		" world_version BIGINT UNSIGNED NULL DEFAULT NULL,"
		" agent_version BIGINT UNSIGNED NULL DEFAULT NULL,"
		" event_kind VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" agent_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" caste_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" actor_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" entity_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" action VARCHAR(32) NOT NULL,"
		" command SMALLINT UNSIGNED NULL DEFAULT NULL,"
		" target VARCHAR(32) NULL DEFAULT NULL,"
		" target_kind INT UNSIGNED NULL DEFAULT NULL,"
		" comment VARCHAR(255) NULL DEFAULT NULL,"
		" outcome VARCHAR(32) NOT NULL,"
		" sketch_id VARCHAR(64) NULL DEFAULT NULL,"
		" `cursor` VARCHAR(32) NULL DEFAULT NULL,"
		" revision INT UNSIGNED NULL DEFAULT NULL,"
		" resume_token VARCHAR(255) NULL DEFAULT NULL,"
		" reject_reason VARCHAR(32) NULL DEFAULT NULL,"
		" affordance_id VARCHAR(32) NULL DEFAULT NULL,"
		" request_seq BIGINT UNSIGNED NULL DEFAULT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" PRIMARY KEY (id),"
		" KEY agent_log_tick (sim_tick, id),"
		" KEY agent_log_agent (agent_id),"
		" KEY agent_log_actor_tick (actor_id, sim_tick),"
		" CONSTRAINT agent_log_kind CHECK (event_kind IN ("
		"'host', 'worker', 'think', 'log_drop')),"
		" CONSTRAINT agent_log_agent FOREIGN KEY (agent_id) REFERENCES `%s`.agent (id) ON DELETE SET NULL"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.agent_error_log ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" sim_tick BIGINT UNSIGNED NOT NULL,"
		" generation BIGINT UNSIGNED NOT NULL,"
		" world_version BIGINT UNSIGNED NULL DEFAULT NULL,"
		" agent_version BIGINT UNSIGNED NULL DEFAULT NULL,"
		" event_kind VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" agent_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" caste_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" actor_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" entity_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" action VARCHAR(32) NOT NULL,"
		" target VARCHAR(32) NULL DEFAULT NULL,"
		" outcome VARCHAR(32) NULL DEFAULT NULL,"
		" comment VARCHAR(255) NULL DEFAULT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" PRIMARY KEY (id),"
		" KEY agent_error_log_tick (sim_tick, id),"
		" KEY agent_error_log_actor (actor_id, sim_tick),"
		" CONSTRAINT agent_error_log_kind CHECK (event_kind IN ("
		"'host', 'worker', 'think', 'log_drop')),"
		" CONSTRAINT agent_error_log_agent FOREIGN KEY (agent_id) REFERENCES `%s`.agent (id) ON DELETE SET NULL"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.agent_profile ("
		" agent_id BIGINT UNSIGNED NOT NULL,"
		" agent_name VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" team_map TINYINT(1) NOT NULL DEFAULT 0,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
		" PRIMARY KEY (agent_id),"
		" CONSTRAINT agent_profile_name_shape CHECK ("
		" agent_name REGEXP '^[A-Za-z][A-Za-z0-9_]{0,31}$'),"
		" CONSTRAINT agent_profile_team_map CHECK (team_map IN (0, 1)),"
		" CONSTRAINT agent_profile_agent FOREIGN KEY (agent_id) REFERENCES `%s`.agent (id)"
		" ON DELETE CASCADE"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.caste ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" agent_id BIGINT UNSIGNED NOT NULL,"
		" caste_type VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" ordinal INT UNSIGNED NOT NULL,"
		" display_name VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin"
		" GENERATED ALWAYS AS (CONCAT(caste_type, '-', ordinal)) STORED,"
		" think_hz TINYINT UNSIGNED NOT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
		" PRIMARY KEY (id),"
		" UNIQUE KEY caste_ordinal (agent_id, caste_type, ordinal),"
		" CONSTRAINT caste_type_shape CHECK ("
		" caste_type REGEXP '^[A-Za-z][A-Za-z0-9_-]{0,31}$'),"
		" CONSTRAINT caste_think_hz CHECK (think_hz BETWEEN 1 AND 100),"
		" CONSTRAINT caste_agent FOREIGN KEY (agent_id) REFERENCES `%s`.agent (id)"
		" ON DELETE CASCADE"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.worker_slot ("
		" worker_name VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" slot TINYINT UNSIGNED NOT NULL,"
		" caste_id BIGINT UNSIGNED NULL,"
		" script VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL,"
		" think_hz TINYINT UNSIGNED NOT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
		" PRIMARY KEY (worker_name, slot),"
		" CONSTRAINT worker_slot_slot CHECK (slot <= 7),"
		" CONSTRAINT worker_slot_think_hz CHECK (think_hz BETWEEN 1 AND 100)"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.simulation_trace ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" sim_tick BIGINT UNSIGNED NOT NULL,"
		" generation BIGINT UNSIGNED NULL DEFAULT NULL,"
		" world_version BIGINT UNSIGNED NOT NULL,"
		" event_kind VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" actor_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" caste_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" action VARCHAR(32) NOT NULL,"
		" action_id SMALLINT UNSIGNED NULL DEFAULT NULL,"
		" target VARCHAR(64) NULL DEFAULT NULL,"
		" target_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" target_kind INT UNSIGNED NULL DEFAULT NULL,"
		" target_actor_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" entity_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" entity_kind INT UNSIGNED NULL DEFAULT NULL,"
		" resource_kind INT UNSIGNED NULL DEFAULT NULL,"
		" x INT NULL DEFAULT NULL,"
		" y INT NULL DEFAULT NULL,"
		" amount INT NULL DEFAULT NULL,"
		" source VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" old_value VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" new_value VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" detail VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" outcome VARCHAR(32) NOT NULL,"
		" log_rank TINYINT UNSIGNED NOT NULL,"
		" created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),"
		" PRIMARY KEY (id),"
		" KEY simulation_trace_tick (sim_tick, id),"
		" CONSTRAINT simulation_trace_rank CHECK (log_rank BETWEEN 1 AND 100),"
		" CONSTRAINT simulation_trace_source CHECK (source IS NULL OR source IN ('gm', 'world', 'agent')),"
		" CONSTRAINT simulation_trace_kind CHECK (event_kind IN ("
		"'world_start', 'world_stop', 'session_start', 'session_stop',"
		"'season', 'battle', 'first_contact',"
		"'entity_created', 'entity_destroyed', 'entity_released',"
		"'trace_mode', 'trace_target', 'log_drop',"
		"'command_rejected', 'command_accepted', 'position_settled',"
		"'inventory_change', 'vitals_change', 'affordance_rebuilt',"
		"'birth', 'death'))"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.team ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" name VARCHAR(64) NOT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" PRIMARY KEY (id),"
		" UNIQUE KEY team_name (name)"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.team_member ("
		" team_id BIGINT UNSIGNED NOT NULL,"
		" login_type TINYINT NOT NULL,"
		" login_id BIGINT UNSIGNED NOT NULL,"
		" PRIMARY KEY (team_id, login_type, login_id),"
		" UNIQUE KEY team_member_login (login_type, login_id),"
		" CONSTRAINT team_member_type CHECK (login_type IN (1, 2)),"
		" CONSTRAINT team_member_team FOREIGN KEY (team_id) REFERENCES `%s`.team (id)"
		" ON DELETE CASCADE"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.message_log ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" event_kind VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" team_id BIGINT UNSIGNED NULL DEFAULT NULL,"
		" detail VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NULL DEFAULT NULL,"
		" created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
		" PRIMARY KEY (id),"
		" KEY message_log_team (team_id),"
		" CONSTRAINT message_log_kind CHECK (event_kind IN "
		"('start', 'stop', 'reload', 'forward', 'drop'))"
		") ENGINE=InnoDB",

		"CREATE TABLE IF NOT EXISTS `%s`.admin_log ("
		" id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
		" process_name VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" region_name VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,"
		" current_occ INT UNSIGNED NULL DEFAULT NULL,"
		" max_occ INT UNSIGNED NULL DEFAULT NULL,"
		" threshold_pct TINYINT UNSIGNED NULL DEFAULT NULL,"
		" gc_count BIGINT UNSIGNED NULL DEFAULT NULL,"
		" gc_pause_ns BIGINT UNSIGNED NULL DEFAULT NULL,"
		" gc_tasks BIGINT UNSIGNED NULL DEFAULT NULL,"
		" gc_mailbox_full BIGINT UNSIGNED NULL DEFAULT NULL,"
		" gc_bytes BIGINT UNSIGNED NULL DEFAULT NULL,"
		" logged_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),"
		" PRIMARY KEY (id),"
		" KEY admin_log_region (process_name, region_name, logged_at)"
		") ENGINE=InnoDB"
	};
	char sql[4096];
	size_t i;
	int n;

	if (!ident_ok(database) || reserved_database(database))
		return -1;
	n = snprintf(sql, sizeof sql,
		"CREATE DATABASE `%s` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
		database);
	if (n < 0 || (size_t)n >= sizeof sql || exec_sql(sql) != 0)
		return -1;
	for (i = 0; i < sizeof tables / sizeof tables[0]; i++) {
		int marks = 0;
		const char *p;

		for (p = tables[i]; *p != '\0'; p++) {
			if (p[0] == '%' && p[1] == 's')
				marks++;
		}
		if (marks == 1)
			n = snprintf(sql, sizeof sql, tables[i], database);
		else if (marks == 2)
			n = snprintf(sql, sizeof sql, tables[i], database, database);
		else
			return -1;
		if (n < 0 || (size_t)n >= sizeof sql || exec_sql(sql) != 0)
			return -1;
	}
	/* communication_log is created before agent. The foreign key follows.
	 * A second create of the same new database does not reach this:
	 * CREATE DATABASE has no IF NOT EXISTS. */
	n = snprintf(sql, sizeof sql,
		"ALTER TABLE `%s`.communication_log "
		"DROP CONSTRAINT IF EXISTS communication_log_agent",
		database);
	if (n < 0 || (size_t)n >= sizeof sql || exec_sql(sql) != 0)
		return -1;
	n = snprintf(sql, sizeof sql,
		"ALTER TABLE `%s`.communication_log "
		"ADD CONSTRAINT communication_log_agent "
		"FOREIGN KEY (agent_id) REFERENCES `%s`.agent (id) "
		"ON DELETE SET NULL",
		database, database);
	if (n < 0 || (size_t)n >= sizeof sql || exec_sql(sql) != 0)
		return -1;
	note("schema %s applied\n", database);
	return 0;
}

/* The procedure checks the name again and grants. It does not create
 * the database and it does not write the catalog.
 */
static int grant_game_accounts(const char *database)
{
	char sql[96];
	int n;

	if (!ident_ok(database) || reserved_database(database))
		return -1;
	n = snprintf(sql, sizeof sql, "CALL core.grant_game_accounts('%s')", database);
	if (n < 0 || (size_t)n >= sizeof sql || exec_sql(sql) != 0)
		return -1;
	note("grants %s applied\n", database);
	return 0;
}

/* IF EXISTS so a retry after a successful drop can still remove the row.
 * The name was checked. This is the only statement that drops a database.
 */
static int drop_game_database(const char *database)
{
	char sql[96];
	int n;

	if (!ident_ok(database) || reserved_database(database))
		return -1;
	n = snprintf(sql, sizeof sql, "DROP DATABASE IF EXISTS `%s`", database);
	if (n < 0 || (size_t)n >= sizeof sql || exec_sql(sql) != 0)
		return -1;
	return 0;
}

/* Deletes one destroy-requested row. The procedure refuses while the
 * database still exists. Membership follows the row.
 */
static int remove_catalog_row(uint64_t id)
{
	char sql[64];
	int n;

	n = snprintf(sql, sizeof sql, "CALL core.remove_game_row(%llu)",
		(unsigned long long)id);
	if (n < 0 || (size_t)n >= sizeof sql || exec_sql(sql) != 0)
		return -1;
	return 0;
}

static void do_create(uint64_t id, const struct row *row, const struct request *req)
{
	struct pair *g;

	if (strcmp(row->state, "pending") != 0 || !host_ok(row, req) || !names_ok(row, req)) {
		reject_state(id, "create", row->state);
		return;
	}
	g = prepare_slot(id, row);
	if (g == NULL) {
		mark_failed(id);
		return;
	}
	if (apply_game_schema(row->database_name) != 0 ||
	    grant_game_accounts(row->database_name) != 0) {
		free_pair(g);
		mark_failed(id);
		return;
	}
	finish_up(g, id, bring_up(g, 0, 1));
}

static int port_in_game_range(unsigned port)
{
	long end;

	if (port < 1 || port > 65535)
		return 0;
	end = (long)topo.game_port_base + (long)topo.game_port_count - 1;
	return (long)port >= (long)topo.game_port_base && (long)port <= end;
}

static void do_start(uint64_t id, const struct row *row, const struct request *req)
{
	struct pair *g;
	int exact = 0;

	if (strcmp(row->state, "stopped") != 0 || !host_ok(row, req) || !names_ok(row, req)) {
		reject_state(id, "start", row->state);
		return;
	}
	if (!row->port_null) {
		if (!port_in_game_range(row->port)) {
			note("catalog %llu port %u is outside the game range\n",
				(unsigned long long)id, row->port);
			mark_failed(id);
			return;
		}
		exact = (int)row->port;
	}
	g = prepare_slot(id, row);
	if (g == NULL) {
		mark_failed(id);
		return;
	}
	finish_up(g, id, bring_up(g, exact, 1));
}

static void do_stop(uint64_t id, const struct row *row)
{
	struct pair *g;

	if (strcmp(row->state, "ready") != 0) {
		reject_state(id, "stop", row->state);
		return;
	}
	g = find_id(id);
	if (g != NULL) {
		stop_processes(g);
		free_pair(g);
	}
	if (mark_stopped(id) == ACT_OK)
		note("catalog %llu stopped\n", (unsigned long long)id);
}

static void do_restart(uint64_t id, const struct row *row)
{
	struct pair *g;

	if (strcmp(row->state, "ready") != 0 || row->port_null || row->port < 1) {
		reject_state(id, "restart", row->state);
		return;
	}
	g = find_id(id);
	if (g == NULL) {
		g = prepare_slot(id, row);
		if (g == NULL) {
			mark_failed(id);
			return;
		}
	} else if (fill_pair(g, row) != 0) {
		fail_pair(g, id);
		return;
	}
	stop_processes(g);
	g->stopping = 0;
	g->backoff_ms = 1000;
	finish_up(g, id, bring_up(g, (int)row->port, 1));
}

static int delete_state(const char *state)
{
	return strcmp(state, "ready") == 0 || strcmp(state, "stopped") == 0 ||
	       strcmp(state, "failed") == 0 || strcmp(state, "destroy-requested") == 0;
}

static void do_delete(uint64_t id, const struct row *row)
{
	struct pair *g;

	if (!delete_state(row->state)) {
		reject_state(id, "delete", row->state);
		return;
	}
	/* A live plane host keeps its directory and its key files.
	 * Clear the pair opcode and leave both states as they stand. */
	if (strcmp(row->agent_state, "ready") == 0) {
		note("catalog %llu delete refused while the plane host is ready\n",
			(unsigned long long)id);
		clear_opcode(id);
		return;
	}
	if (!ident_ok(row->database_name) || reserved_database(row->database_name)) {
		mark_failed(id);
		return;
	}
	if (mark_destroy(id) != ACT_OK) {
		mark_failed(id);
		return;
	}
	g = find_id(id);
	if (g != NULL) {
		stop_processes(g);
		free_pair(g);
	}
	if (drop_game_database(row->database_name) != 0 || remove_catalog_row(id) != 0) {
		mark_failed(id);
		return;
	}
	note("catalog %llu database %s dropped\n",
		(unsigned long long)id, row->database_name);
}

/* 1 admin, 0 not an admin, -1 the lookup failed. No row is not an admin.
 * The function is DEFINER. This account has no SELECT on core.users.
 * A column SELECT there makes the game-schema foreign keys fail.
 */
static int actor_is_admin(uint64_t user_id)
{
	static const char sql[] =
		"SELECT core.user_is_application_admin(?)";
	MYSQL_STMT *st;
	MYSQL_BIND param;
	MYSQL_BIND out;
	uint64_t id = user_id;
	unsigned char flag = 0;
	my_bool is_null = 0;
	int fetch;

	if (db_live(&catalog_db) != 0)
		return -1;
	st = mysql_stmt_init(catalog_db);
	if (st == NULL)
		return -1;
	if (mysql_stmt_prepare(st, sql, sizeof sql - 1) != 0) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	bind_u64(&param, &id);
	memset(&out, 0, sizeof out);
	out.buffer_type = MYSQL_TYPE_TINY;
	out.buffer = &flag;
	out.is_unsigned = 1;
	out.is_null = &is_null;
	if (mysql_stmt_bind_param(st, &param) != 0 || mysql_stmt_bind_result(st, &out) != 0 ||
	    mysql_stmt_execute(st) != 0 || mysql_stmt_store_result(st) != 0) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	fetch = mysql_stmt_fetch(st);
	if (fetch == 1) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	mysql_stmt_close(st);
	if (fetch != 0 || is_null)
		return 0;
	return flag == 1 ? 1 : 0;
}

/* 1 game master of this catalog row, 0 not, -1 the lookup failed. */
static int actor_is_game_master(uint64_t user_id, uint64_t catalog_id)
{
	static const char sql[] =
		"SELECT member_role FROM core.membership "
		"WHERE user_id = ? AND catalog_id = ? AND member_role = 'master'";
	MYSQL_STMT *st;
	MYSQL_BIND param[2];
	MYSQL_BIND out;
	uint64_t user = user_id;
	uint64_t game = catalog_id;
	char role[8];
	unsigned long role_len = 0;
	my_bool is_null = 0;
	int fetch;

	if (db_live(&catalog_db) != 0)
		return -1;
	st = mysql_stmt_init(catalog_db);
	if (st == NULL)
		return -1;
	if (mysql_stmt_prepare(st, sql, sizeof sql - 1) != 0) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	bind_u64(&param[0], &user);
	bind_u64(&param[1], &game);
	memset(role, 0, sizeof role);
	memset(&out, 0, sizeof out);
	out.buffer_type = MYSQL_TYPE_STRING;
	out.buffer = role;
	out.buffer_length = sizeof role - 1;
	out.length = &role_len;
	out.is_null = &is_null;
	if (mysql_stmt_bind_param(st, param) != 0 || mysql_stmt_bind_result(st, &out) != 0 ||
	    mysql_stmt_execute(st) != 0 || mysql_stmt_store_result(st) != 0) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	fetch = mysql_stmt_fetch(st);
	if (fetch == 1) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	mysql_stmt_close(st);
	if (fetch != 0 || is_null || role_len == 0)
		return 0;
	return 1;
}

static void refuse_role(uint64_t id)
{
	note("catalog %llu refused role\n", (unsigned long long)id);
	clear_opcode(id);
}

/* Lifecycle opcodes require an application admin. Agent opcodes allow
 * that admin or a game master of this catalog row. Zero is refused.
 * A lookup failure clears the opcode and does not mark the game failed.
 */
static int actor_allowed(const struct request *req, int agent_op)
{
	int admin;
	int master;

	if (req->actor_user_id == 0) {
		refuse_role(req->catalog_id);
		return 0;
	}
	admin = actor_is_admin(req->actor_user_id);
	if (admin < 0) {
		note("catalog %llu role check failed\n",
			(unsigned long long)req->catalog_id);
		clear_opcode(req->catalog_id);
		return 0;
	}
	if (admin)
		return 1;
	if (!agent_op) {
		refuse_role(req->catalog_id);
		return 0;
	}
	master = actor_is_game_master(req->actor_user_id, req->catalog_id);
	if (master < 0) {
		note("catalog %llu role check failed\n",
			(unsigned long long)req->catalog_id);
		clear_opcode(req->catalog_id);
		return 0;
	}
	if (!master) {
		refuse_role(req->catalog_id);
		return 0;
	}
	return 1;
}

static int agent_state_ok(const char *state)
{
	return strcmp(state, "ready") == 0 || strcmp(state, "stopped") == 0 ||
	       strcmp(state, "failed") == 0;
}

/* The agent name rides in config_name. game_name and
 * database_name lengths are 0. host_id is the supervising master. */
static int agent_name_from(const struct request *req, char *out, size_t out_n)
{
	if (req->game_name_len != 0 || req->database_name_len != 0)
		return -1;
	if (req->config_name_len < 1 || req->config_name_len > PROTO_CONTROL_NAME_MAX)
		return -1;
	if ((size_t)req->config_name_len >= out_n)
		return -1;
	memcpy(out, req->config_name, req->config_name_len);
	out[req->config_name_len] = '\0';
	if (!ident_ok(out))
		return -1;
	return 0;
}

/* Insert or delete on the agent table. The statement error can echo
 * key_hash, so this logs nothing. *err is the mysql errno, or 0.
 */
static int agent_sql(const char *sql, MYSQL_BIND *params, int nparams,
		     my_ulonglong *affected, int *err)
{
	MYSQL_STMT *st;

	*err = 0;
	if (affected != NULL)
		*affected = 0;
	if (db_live(&catalog_db) != 0)
		return -1;
	st = mysql_stmt_init(catalog_db);
	if (st == NULL)
		return -1;
	if (mysql_stmt_prepare(st, sql, (unsigned long)strlen(sql)) != 0 ||
	    (nparams > 0 && mysql_stmt_bind_param(st, params) != 0) ||
	    mysql_stmt_execute(st) != 0) {
		*err = mysql_stmt_errno(st);
		mysql_stmt_close(st);
		return -1;
	}
	if (affected != NULL)
		*affected = mysql_stmt_affected_rows(st);
	mysql_stmt_close(st);
	return 0;
}

static int agent_dir(const char *config_name, char *dir, size_t dir_n)
{
	struct stat st;
	int n;

	if (topo.game_root[0] != '/')
		return -1;
	n = snprintf(dir, dir_n, "%s/%s/agent", topo.game_root, config_name);
	if (n < 0 || (size_t)n >= dir_n)
		return -1;
	if (mkdir(dir, 0700) != 0 && errno != EEXIST) {
		note("agent directory %s: %s\n", dir, strerror(errno));
		return -1;
	}
	if (lstat(dir, &st) != 0) {
		note("agent directory %s: %s\n", dir, strerror(errno));
		return -1;
	}
	if (!S_ISDIR(st.st_mode) || st.st_uid != geteuid()) {
		note("agent directory %s refused\n", dir);
		return -1;
	}
	if (chmod(dir, 0700) != 0) {
		note("agent directory %s: %s\n", dir, strerror(errno));
		return -1;
	}
	return 0;
}

static int random_bytes(void *dst, size_t n)
{
	uint8_t *p = dst;
	size_t got = 0;

	while (got < n) {
		ssize_t r = getrandom(p + got, n - got, 0);

		if (r < 0) {
			if (errno == EINTR)
				continue;
			return -1;
		}
		if (r == 0)
			return -1;
		got += (size_t)r;
	}
	return 0;
}

static int write_all(int fd, const void *buf, size_t n)
{
	const uint8_t *p = buf;

	while (n > 0) {
		ssize_t w = write(fd, p, n);

		if (w < 0) {
			if (errno == EINTR)
				continue;
			return -1;
		}
		if (w == 0) {
			errno = EIO;
			return -1;
		}
		p += (size_t)w;
		n -= (size_t)w;
	}
	return 0;
}

static void hex_raw(const unsigned char dig[SHA256_DIGEST_LENGTH], char out[65])
{
	static const char hexd[] = "0123456789abcdef";
	size_t i;

	for (i = 0; i < SHA256_DIGEST_LENGTH; i++) {
		out[i * 2] = hexd[dig[i] >> 4];
		out[i * 2 + 1] = hexd[dig[i] & 0x0f];
	}
	out[64] = '\0';
}

/* key=, host=, port=, and the trailing newlines. */
enum { AGENT_KEY_TEXT = 192 };

/* Another master's fresh ready row stays put. Stopped, failed, or a
 * heartbeat that is not newer than one minute can be taken. The row's
 * agent_host_id becomes this master on accept. */
static int host_heartbeat_stale(const char *host_id)
{
	static const char sql[] =
		"SELECT CASE WHEN heartbeat IS NULL OR "
		"heartbeat <= UTC_TIMESTAMP() - INTERVAL 1 MINUTE THEN 1 ELSE 0 END "
		"FROM core.hosts WHERE host_id = ?";
	MYSQL_STMT *st;
	MYSQL_BIND param;
	MYSQL_BIND out;
	unsigned long len = 0;
	unsigned char flag = 0;
	my_bool is_null = 0;
	int fetch;

	if (host_id == NULL || host_id[0] == '\0')
		return 1;
	if (db_live(&catalog_db) != 0)
		return 0;
	st = mysql_stmt_init(catalog_db);
	if (st == NULL)
		return 0;
	if (mysql_stmt_prepare(st, sql, sizeof sql - 1) != 0) {
		mysql_stmt_close(st);
		return 0;
	}
	bind_str(&param, host_id, &len);
	memset(&out, 0, sizeof out);
	out.buffer_type = MYSQL_TYPE_TINY;
	out.buffer = &flag;
	out.is_unsigned = 1;
	out.is_null = &is_null;
	if (mysql_stmt_bind_param(st, &param) != 0 || mysql_stmt_bind_result(st, &out) != 0 ||
	    mysql_stmt_execute(st) != 0 || mysql_stmt_store_result(st) != 0) {
		mysql_stmt_close(st);
		return 0;
	}
	fetch = mysql_stmt_fetch(st);
	mysql_stmt_close(st);
	if (fetch == MYSQL_NO_DATA)
		return 1;
	if (fetch != 0 || is_null)
		return 0;
	return flag == 1;
}

static int agent_host_ok(uint64_t id, const struct row *row, const struct request *req)
{
	int take = 0;

	if (role_agent != ROLE_YES)
		return 0;
	if (req->host_id_len == 0 || !name_eq(req->host_id, req->host_id_len, topo.host_id))
		return 0;
	if (row->agent_host_null || strcmp(row->agent_host_id, topo.host_id) == 0)
		take = 1;
	else if (strcmp(row->agent_state, "stopped") == 0 ||
		 strcmp(row->agent_state, "failed") == 0)
		take = 1;
	else if (host_heartbeat_stale(row->agent_host_id))
		take = 1;
	if (!take)
		return 0;
	return claim_agent_host(id) == 0;
}

/* core.hosts.address for the pair host. Not this master's bind address. */
static int pair_host_address(const char *host_id, char *addr, size_t addr_n)
{
	static const char sql[] =
		"SELECT address FROM core.hosts WHERE host_id = ?";
	MYSQL_STMT *st;
	MYSQL_BIND param;
	MYSQL_BIND out;
	unsigned long len = 0;
	unsigned long got = 0;
	my_bool is_null = 0;
	struct in_addr parsed;
	int fetch;

	if (host_id == NULL || !ident_ok(host_id))
		return -1;
	if (db_live(&catalog_db) != 0)
		return -1;
	st = mysql_stmt_init(catalog_db);
	if (st == NULL)
		return -1;
	if (mysql_stmt_prepare(st, sql, sizeof sql - 1) != 0) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	bind_str(&param, host_id, &len);
	memset(addr, 0, addr_n);
	memset(&out, 0, sizeof out);
	out.buffer_type = MYSQL_TYPE_STRING;
	out.buffer = addr;
	out.buffer_length = (unsigned long)(addr_n > 0 ? addr_n - 1 : 0);
	out.length = &got;
	out.is_null = &is_null;
	if (mysql_stmt_bind_param(st, &param) != 0 || mysql_stmt_bind_result(st, &out) != 0 ||
	    mysql_stmt_execute(st) != 0 || mysql_stmt_store_result(st) != 0) {
		note("catalog: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	fetch = mysql_stmt_fetch(st);
	mysql_stmt_close(st);
	if (fetch != 0 || is_null)
		return -1;
	if (got >= addr_n)
		return -1;
	addr[got] = '\0';
	if (inet_pton(AF_INET, addr, &parsed) != 1)
		return -1;
	return 0;
}

/* Dotted IPv4, the form inet_pton(AF_INET) accepted at startup. */
static int host_for_key(const char *host)
{
	size_t i;

	if (host == NULL || host[0] == '\0')
		return 0;
	for (i = 0; host[i] != '\0'; i++) {
		char c = host[i];

		if (i >= 15)
			return 0;
		if ((c < '0' || c > '9') && c != '.')
			return 0;
	}
	return 1;
}

/* Three lines. The port is the game's published port. The game keeps it. */
static int agent_key_text(char *dst, size_t dst_n, const char *hex,
			  const char *host, unsigned port)
{
	size_t i;
	int n;

	if (dst == NULL || hex == NULL || strlen(hex) != 64 ||
	    !host_for_key(host) || port < 1 || port > 65535)
		return -1;
	for (i = 0; i < 64; i++) {
		char c = hex[i];

		if ((c < '0' || c > '9') && (c < 'a' || c > 'f'))
			return -1;
	}
	n = snprintf(dst, dst_n, "key=%s\nhost=%s\nport=%u\n", hex, host, port);
	if (n < 0 || (size_t)n >= dst_n)
		return -1;
	return n;
}

static void wipe_agent_key(uint8_t raw[PROTO_TOKEN_BYTES],
			  unsigned char dig[SHA256_DIGEST_LENGTH],
			  char hex[65], char raw_hex[65], char line[AGENT_KEY_TEXT])
{
	explicit_bzero(raw, PROTO_TOKEN_BYTES);
	explicit_bzero(dig, SHA256_DIGEST_LENGTH);
	explicit_bzero(hex, 65);
	explicit_bzero(raw_hex, 65);
	explicit_bzero(line, AGENT_KEY_TEXT);
}

static void unlink_key(const char *path)
{
	if (unlink(path) != 0 && errno != ENOENT)
		note("agent key %s: %s\n", path, strerror(errno));
}

/* Removes the row so a hash is not left behind. Logs errno only. */
static int delete_agent_row(const char *database, const char *name, int *err)
{
	char sql[128];
	MYSQL_BIND b;
	unsigned long len = 0;
	int n;

	n = snprintf(sql, sizeof sql, "DELETE FROM `%s`.agent WHERE agent_name = ?", database);
	if (n < 0 || (size_t)n >= sizeof sql)
		return -1;
	bind_str(&b, name, &len);
	return agent_sql(sql, &b, 1, NULL, err);
}

/* PHP records ok after the row is visible. A create that clears the
 * opcode without leaving the row records the refusal here. */
static void audit_create(const struct row *row, const char *action, const char *outcome)
{
	note_audit(row->database_name, action, outcome);
}

static void do_create_agent(uint64_t id, const struct row *row, const struct request *req)
{
	uint8_t raw[PROTO_TOKEN_BYTES];
	unsigned char dig[SHA256_DIGEST_LENGTH];
	char hex[65];
	char raw_hex[65];
	char line[AGENT_KEY_TEXT];
	char name[33];
	char dir[512];
	char tmp[576];
	char final[576];
	char game_addr[64];
	char sql[192];
	MYSQL_BIND b[3];
	unsigned long lens[3];
	int fd = -1;
	int err = 0;
	int n;
	int wrote = 0;
	const char *fault = NULL;

	memset(raw, 0, sizeof raw);
	memset(dig, 0, sizeof dig);
	memset(hex, 0, sizeof hex);
	memset(raw_hex, 0, sizeof raw_hex);
	memset(line, 0, sizeof line);
	if (!agent_state_ok(row->state) || !agent_host_ok(id, row, req)) {
		reject_state(id, "create-agent", row->state);
		audit_create(row, "create-agent", "refused");
		return;
	}
	if (!ident_ok(row->database_name) || reserved_database(row->database_name) ||
	    !ident_ok(row->config_name)) {
		note("catalog %llu agent database refused\n", (unsigned long long)id);
		clear_opcode(id);
		audit_create(row, "create-agent", "refused");
		return;
	}
	if (agent_name_from(req, name, sizeof name) != 0) {
		note("catalog %llu bad agent name\n", (unsigned long long)id);
		clear_opcode(id);
		audit_create(row, "create-agent", "refused");
		return;
	}
	if (agent_dir(row->config_name, dir, sizeof dir) != 0) {
		clear_opcode(id);
		audit_create(row, "create-agent", "refused");
		return;
	}
	n = snprintf(tmp, sizeof tmp, "%s/.%s.key.tmp", dir, name);
	{
		int nf = snprintf(final, sizeof final, "%s/%s.key", dir, name);

		if (n < 0 || (size_t)n >= sizeof tmp || nf < 0 || (size_t)nf >= sizeof final) {
			note("catalog %llu agent path refused\n", (unsigned long long)id);
			clear_opcode(id);
			audit_create(row, "create-agent", "refused");
			return;
		}
	}
	{
		struct stat st;

		if (lstat(final, &st) == 0) {
			note("catalog %llu agent name taken\n", (unsigned long long)id);
			clear_opcode(id);
			audit_create(row, "create-agent", "name-taken");
			return;
		}
		if (errno != ENOENT) {
			note("agent key %s: %s\n", final, strerror(errno));
			clear_opcode(id);
			audit_create(row, "create-agent", "refused");
			return;
		}
	}
	if (row->host_null || row->port_null || row->port < 1 || row->port > 65535 ||
	    pair_host_address(row->host_id, game_addr, sizeof game_addr) != 0) {
		note("catalog %llu agent has no port\n", (unsigned long long)id);
		clear_opcode(id);
		audit_create(row, "create-agent", "refused");
		return;
	}
	if (random_bytes(raw, sizeof raw) != 0) {
		note("catalog %llu agent key errno %d\n",
			(unsigned long long)id, errno);
		clear_opcode(id);
		fault = "refused";
		goto wipe;
	}
	/* The file stores the raw key. key_hash stores SHA-256 of it. */
	SHA256(raw, sizeof raw, dig);
	hex_raw(raw, raw_hex);
	hex_raw(dig, hex);
	n = agent_key_text(line, sizeof line, raw_hex, game_addr, row->port);
	if (n < 0) {
		note("catalog %llu agent key was not written\n", (unsigned long long)id);
		clear_opcode(id);
		fault = "refused";
		goto wipe;
	}
	fd = open(tmp, O_CREAT | O_EXCL | O_NOFOLLOW | O_WRONLY | O_CLOEXEC, 0400);
	if (fd < 0) {
		note("agent key %s: %s\n", tmp, strerror(errno));
		clear_opcode(id);
		fault = "refused";
		goto wipe;
	}
	if (write_all(fd, line, (size_t)n) != 0 || fchmod(fd, 0400) != 0 || fsync(fd) != 0) {
		note("agent key %s: %s\n", tmp, strerror(errno));
		close(fd);
		fd = -1;
		unlink_key(tmp);
		clear_opcode(id);
		fault = "refused";
		goto wipe;
	}
	if (close(fd) != 0) {
		note("agent key %s: %s\n", tmp, strerror(errno));
		fd = -1;
		unlink_key(tmp);
		clear_opcode(id);
		fault = "refused";
		goto wipe;
	}
	fd = -1;
	wrote = 1;
	n = snprintf(sql, sizeof sql,
		"INSERT INTO `%s`.agent (agent_name, config_name, key_hash) VALUES (?, ?, ?)",
		row->database_name);
	if (n < 0 || (size_t)n >= sizeof sql) {
		unlink_key(tmp);
		clear_opcode(id);
		fault = "refused";
		goto wipe;
	}
	bind_str(&b[0], name, &lens[0]);
	bind_str(&b[1], name, &lens[1]);
	bind_str(&b[2], hex, &lens[2]);
	if (agent_sql(sql, b, 3, NULL, &err) != 0) {
		if (err == 1062) {
			note("catalog %llu agent name taken\n", (unsigned long long)id);
			fault = "name-taken";
		} else {
			note("catalog %llu agent row errno %d\n",
				(unsigned long long)id, err);
			fault = "refused";
		}
		unlink_key(tmp);
		wrote = 0;
		clear_opcode(id);
		goto wipe;
	}
	n = snprintf(sql, sizeof sql,
		"INSERT INTO `%s`.agent_profile (agent_id, agent_name) "
		"SELECT id, agent_name FROM `%s`.agent WHERE agent_name = ?",
		row->database_name, row->database_name);
	if (n < 0 || (size_t)n >= sizeof sql) {
		if (delete_agent_row(row->database_name, name, &err) == 0)
			unlink_key(tmp);
		wrote = 0;
		clear_opcode(id);
		fault = "refused";
		goto wipe;
	}
	bind_str(&b[0], name, &lens[0]);
	if (agent_sql(sql, b, 1, NULL, &err) != 0) {
		note("catalog %llu agent row errno %d\n",
			(unsigned long long)id, err);
		if (delete_agent_row(row->database_name, name, &err) == 0)
			unlink_key(tmp);
		else
			note("catalog %llu agent row errno %d\n",
				(unsigned long long)id, err);
		wrote = 0;
		clear_opcode(id);
		fault = "refused";
		goto wipe;
	}
	/* The row exists. wipe must not remove the only copy of the key
	 * if deleting that row fails after a bad rename. */
	wrote = 0;
	if (rename(tmp, final) != 0) {
		int saved = errno;

		note("agent key %s: %s\n", final, strerror(saved));
		if (delete_agent_row(row->database_name, name, &err) != 0)
			note("catalog %llu agent row errno %d\n",
				(unsigned long long)id, err);
		else
			unlink_key(tmp);
		clear_opcode(id);
		fault = "refused";
		goto wipe;
	}
	fd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
	if (fd >= 0) {
		if (fsync(fd) != 0)
			note("agent directory %s: %s\n", dir, strerror(errno));
		close(fd);
		fd = -1;
	}
	note("catalog %llu agent %s recorded\n", (unsigned long long)id, name);
	clear_opcode(id);
wipe:
	if (fd >= 0)
		close(fd);
	if (wrote)
		unlink_key(tmp);
	wipe_agent_key(raw, dig, hex, raw_hex, line);
	if (fault != NULL)
		audit_create(row, "create-agent", fault);
}

static void do_delete_agent(uint64_t id, const struct row *row, const struct request *req)
{
	char name[33];
	char dir[512];
	char path[576];
	char sql[128];
	MYSQL_BIND b;
	unsigned long len = 0;
	my_ulonglong affected = 0;
	int err = 0;
	int n;

	if (!agent_state_ok(row->state) || !agent_host_ok(id, row, req)) {
		reject_state(id, "delete-agent", row->state);
		return;
	}
	if (!ident_ok(row->database_name) || reserved_database(row->database_name) ||
	    !ident_ok(row->config_name)) {
		note("catalog %llu agent database refused\n", (unsigned long long)id);
		clear_opcode(id);
		return;
	}
	if (agent_name_from(req, name, sizeof name) != 0) {
		note("catalog %llu bad agent name\n", (unsigned long long)id);
		clear_opcode(id);
		return;
	}
	n = snprintf(sql, sizeof sql, "DELETE FROM `%s`.agent WHERE agent_name = ?",
		row->database_name);
	if (n < 0 || (size_t)n >= sizeof sql) {
		clear_opcode(id);
		return;
	}
	bind_str(&b, name, &len);
	if (agent_sql(sql, &b, 1, &affected, &err) != 0) {
		note("catalog %llu agent row errno %d\n", (unsigned long long)id, err);
		clear_opcode(id);
		return;
	}
	if (affected == 0)
		note("catalog %llu no such agent\n", (unsigned long long)id);
	n = snprintf(dir, sizeof dir, "%s/%s/agent", topo.game_root, row->config_name);
	if (topo.game_root[0] != '/' || n < 0 || (size_t)n >= sizeof dir) {
		note("catalog %llu agent path refused\n", (unsigned long long)id);
	} else {
		int np = snprintf(path, sizeof path, "%s/%s.key", dir, name);

		if (np < 0 || (size_t)np >= sizeof path)
			note("catalog %llu agent path refused\n", (unsigned long long)id);
		else
			unlink_key(path);
	}
	note("catalog %llu agent %s removed\n", (unsigned long long)id, name);
	clear_opcode(id);
}

/* One letter, then letters, digits, or underscore, at most 31
 * characters. The file holds at most 64 names. A bad line rejects
 * the file. */
static int game_line_ok(const char *s)
{
	size_t i;
	size_t n;

	if (s == NULL || s[0] == '\0')
		return 0;
	n = strlen(s);
	if (n > 31 || !isalpha((unsigned char)s[0]))
		return 0;
	for (i = 1; i < n; i++) {
		unsigned char c = (unsigned char)s[i];

		if (!isalnum(c) && c != '_')
			return 0;
	}
	return 1;
}

/* 1 when name is a line, 0 when the file is readable and omits it,
 * -1 when the file cannot be used. */
static int agent_conf_has(const char *name)
{
	FILE *fp;
	char line[256];
	char seen[PLANE_MAX][32];
	int n = 0;
	int found = 0;

	fp = fopen(agent_conf_path, "r");
	if (fp == NULL) {
		note("cannot read %s: %s\n", agent_conf_path, strerror(errno));
		return -1;
	}
	while (fgets(line, sizeof line, fp) != NULL) {
		char *hash = strchr(line, '#');
		char *p;
		char *start;
		int i;

		if (hash != NULL)
			*hash = '\0';
		p = line;
		while (*p == ' ' || *p == '\t')
			p++;
		if (*p == '\0' || *p == '\n' || *p == '\r')
			continue;
		start = p;
		while (*p != '\0' && *p != ' ' && *p != '\t' && *p != '\n' && *p != '\r')
			p++;
		*p = '\0';
		if (strchr(start, '/') != NULL || strcmp(start, ".") == 0 ||
		    strcmp(start, "..") == 0 || !game_line_ok(start)) {
			note("bad game name in %s\n", agent_conf_path);
			fclose(fp);
			return -1;
		}
		for (i = 0; i < n; i++) {
			if (strcmp(seen[i], start) == 0) {
				note("duplicate game %s in %s\n", start, agent_conf_path);
				fclose(fp);
				return -1;
			}
		}
		if (n >= PLANE_MAX) {
			note("too many games in %s\n", agent_conf_path);
			fclose(fp);
			return -1;
		}
		copy_str(seen[n], sizeof seen[n], start);
		if (strcmp(start, name) == 0)
			found = 1;
		n++;
	}
	fclose(fp);
	if (n == 0) {
		note("no games in %s\n", agent_conf_path);
		return -1;
	}
	return found;
}

static struct plane *alloc_plane(uint64_t id, const char *config_name)
{
	struct plane *slot = find_plane_id(id);
	int i;

	if (slot != NULL)
		return slot;
	for (i = 0; i < PLANE_MAX; i++) {
		if (!planes[i].used) {
			slot = &planes[i];
			break;
		}
	}
	if (slot == NULL)
		return NULL;
	memset(slot, 0, sizeof *slot);
	slot->used = 1;
	slot->catalog_id = id;
	copy_str(slot->config_name, sizeof slot->config_name, config_name);
	return slot;
}

static int plane_log_fd(const char *name)
{
	char path[PATH_MAX];
	int n;

	if (!log_dir_ready() || isatty(STDERR_FILENO))
		return -1;
	n = snprintf(path, sizeof path, "%s/agent.%s.log", log_dir, name);
	if (n < 0 || (size_t)n >= sizeof path)
		return -1;
	return open_log_file(path);
}

/* 0 when the pid is alive. The caller records failed and spawn-failed.
 * There is no backoff and no second spawn from here. */
static int spawn_plane(uint64_t id, const char *config_name)
{
	struct plane *p;
	char dir[512];
	char *argv[12];
	posix_spawn_file_actions_t fa;
	posix_spawnattr_t attr;
	pid_t pid = 0;
	int log_fd = -1;
	int rc;
	int status = 0;
	struct stat st;
	int n;

	p = find_plane_id(id);
	if (p != NULL && p->pid > 0) {
		note("plane host %s is already running\n", config_name);
		return -1;
	}
	n = snprintf(dir, sizeof dir, "%s/%s/agent", topo.game_root, config_name);
	if (topo.game_root[0] != '/' || n < 0 || (size_t)n >= sizeof dir) {
		note("plane host %s path refused\n", config_name);
		return -1;
	}
	if (stat(dir, &st) != 0 || !S_ISDIR(st.st_mode)) {
		note("directory missing: %s\n", dir);
		return -1;
	}
	p = alloc_plane(id, config_name);
	if (p == NULL) {
		note("plane host %s table is full\n", config_name);
		return -1;
	}
	argv[0] = plane_path;
	argv[1] = "--game";
	argv[2] = p->config_name;
	argv[3] = "--cnf";
	argv[4] = agent_cnf_path;
	argv[5] = "--core";
	argv[6] = agent_core_path;
	argv[7] = "--worker";
	argv[8] = agent_worker_path;
	argv[9] = "--game-root";
	argv[10] = topo.game_root;
	argv[11] = NULL;
	log_fd = plane_log_fd(config_name);
	posix_spawn_file_actions_init(&fa);
	rc = posix_spawn_file_actions_addchdir_np(&fa, dir);
	if (log_fd >= 0) {
		posix_spawn_file_actions_adddup2(&fa, log_fd, STDOUT_FILENO);
		posix_spawn_file_actions_adddup2(&fa, log_fd, STDERR_FILENO);
		posix_spawn_file_actions_addclose(&fa, log_fd);
	}
	spawn_attr(&attr);
	if (rc == 0) {
		rc = posix_spawn(&pid, plane_path, &fa, &attr, (char *const *)argv,
			(char *const *)plane_env);
	}
	posix_spawn_file_actions_destroy(&fa);
	posix_spawnattr_destroy(&attr);
	if (log_fd >= 0)
		close(log_fd);
	if (rc != 0) {
		note("plane host %s posix_spawn %s: %s\n", config_name, plane_path, strerror(rc));
		p->used = 0;
		p->pid = 0;
		return -1;
	}
	if (waitpid(pid, &status, WNOHANG) == pid) {
		note_exit(pid, status, 0, config_name);
		p->used = 0;
		p->pid = 0;
		return -1;
	}
	p->pid = pid;
	p->expect_exit = 0;
	note("start-host %s pid %ld\n", config_name, (long)pid);
	return 0;
}

static void stop_plane(struct plane *p)
{
	int64_t deadline;
	struct timespec pause;

	if (p == NULL || !p->used)
		return;
	p->expect_exit = 1;
	if (p->pid > 0)
		kill(p->pid, SIGTERM);
	deadline = mono_ms() + (kill_fast ? 0 : 10000);
	pause.tv_sec = 0;
	pause.tv_nsec = 50000000;
	while (p->pid > 0 && mono_ms() < deadline) {
		drain_signals(1);
		reap();
		if (p->pid > 0)
			nanosleep(&pause, NULL);
	}
	if (p->pid > 0) {
		kill(p->pid, SIGKILL);
		audit_plane(p->config_name, "stop-host", "kill");
		deadline = mono_ms() + 2000;
		while (p->pid > 0 && mono_ms() < deadline) {
			reap();
			nanosleep(&pause, NULL);
		}
	} else {
		audit_plane(p->config_name, "stop-host", "ok");
	}
	set_agent_row(p->catalog_id, "stopped", 1);
	p->pid = 0;
	p->used = 0;
}

static void stop_all_planes(void)
{
	int i;

	for (i = 0; i < PLANE_MAX; i++) {
		if (planes[i].used)
			stop_plane(&planes[i]);
	}
}

static void fail_plane_start(uint64_t id, const char *config_name)
{
	set_agent_row(id, "failed", 1);
	audit_plane(config_name, "start-host", "spawn-failed");
}

static void do_start_agent(uint64_t id, const struct row *row, const struct request *req)
{
	int listed;

	if (!agent_host_ok(id, row, req)) {
		reject_state(id, "start-agent", row->agent_state);
		return;
	}
	if (strcmp(row->agent_state, "stopped") != 0 &&
	    strcmp(row->agent_state, "failed") != 0) {
		reject_state(id, "start-agent", row->agent_state);
		return;
	}
	if (!game_line_ok(row->config_name)) {
		note("catalog %llu plane host name refused\n", (unsigned long long)id);
		fail_plane_start(id, row->config_name);
		return;
	}
	listed = agent_conf_has(row->config_name);
	if (listed != 1) {
		note("catalog %llu %s is not in %s\n",
			(unsigned long long)id, row->config_name, agent_conf_path);
		fail_plane_start(id, row->config_name);
		return;
	}
	if (spawn_plane(id, row->config_name) != 0) {
		fail_plane_start(id, row->config_name);
		return;
	}
	if (set_agent_row(id, "ready", 1) != ACT_OK) {
		struct plane *spawned = find_plane_id(id);

		note("catalog %llu plane host state was not saved\n",
			(unsigned long long)id);
		if (spawned != NULL)
			stop_plane(spawned);
		else
			fail_plane_start(id, row->config_name);
		return;
	}
	audit_plane(row->config_name, "start-host", "ok");
}

static void do_stop_agent(uint64_t id, const struct row *row, const struct request *req)
{
	struct plane *p;

	if (!agent_host_ok(id, row, req)) {
		reject_state(id, "stop-agent", row->agent_state);
		return;
	}
	if (strcmp(row->agent_state, "ready") != 0) {
		reject_state(id, "stop-agent", row->agent_state);
		return;
	}
	p = find_plane_id(id);
	if (p == NULL || p->pid <= 0) {
		set_agent_row(id, "stopped", 1);
		audit_plane(row->config_name, "stop-host", "ok");
		if (p != NULL)
			p->used = 0;
		return;
	}
	stop_plane(p);
}

static void do_restart_agent(uint64_t id, const struct row *row, const struct request *req)
{
	struct plane *p;

	if (!agent_host_ok(id, row, req)) {
		reject_state(id, "restart-agent", row->agent_state);
		return;
	}
	if (strcmp(row->agent_state, "ready") != 0) {
		reject_state(id, "restart-agent", row->agent_state);
		return;
	}
	p = find_plane_id(id);
	if (p == NULL || p->pid <= 0 || kill(p->pid, 0) != 0) {
		set_agent_row(id, "failed", 1);
		if (p != NULL) {
			p->pid = 0;
			p->used = 0;
		}
		note("plane host %s is not running\n", row->config_name);
		return;
	}
	if (kill(p->pid, SIGHUP) != 0) {
		note("plane host %s: %s\n", row->config_name, strerror(errno));
		set_agent_row(id, "failed", 1);
		p->pid = 0;
		p->used = 0;
		return;
	}
	clear_opcode(id);
	note("plane host %s reread\n", row->config_name);
}

static int agent_frame(uint16_t opcode)
{
	/* 8 and 9 were create-family and delete-family. They sit inside
	 * this span and are refused below.
	 */
	return opcode >= PROTO_CONTROL_CREATE_AGENT &&
	       opcode <= PROTO_CONTROL_RESTART_AGENT;
}

static int agent_opcode_known(uint16_t opcode)
{
	return opcode == PROTO_CONTROL_CREATE_AGENT ||
	       opcode == PROTO_CONTROL_DELETE_AGENT ||
	       opcode == PROTO_CONTROL_START_AGENT ||
	       opcode == PROTO_CONTROL_STOP_AGENT ||
	       opcode == PROTO_CONTROL_RESTART_AGENT;
}

static void handle_request(const struct request *req)
{
	struct row row;
	int agent;

	if (load_row(req->catalog_id, &row) != ACT_OK)
		return;
	if (!row.found) {
		note("catalog %llu is not a row\n",
			(unsigned long long)req->catalog_id);
		return;
	}
	agent = agent_frame(req->opcode);
	clear_agent_column = agent;
	if (agent) {
		if (role_agent != ROLE_YES) {
			note("catalog %llu agent is not supervised\n",
				(unsigned long long)req->catalog_id);
			clear_opcode(req->catalog_id);
			return;
		}
		if (row.agent_opcode_null) {
			note("catalog %llu agent opcode is already clear\n",
				(unsigned long long)req->catalog_id);
			return;
		}
		if (opcode_of(row.agent_opcode) != req->opcode) {
			note("catalog %llu agent opcode does not match the frame\n",
				(unsigned long long)req->catalog_id);
			return;
		}
		if (!agent_opcode_known(req->opcode)) {
			note("catalog %llu agent opcode is not handled\n",
				(unsigned long long)req->catalog_id);
			clear_opcode(req->catalog_id);
			return;
		}
		if (req->opcode == PROTO_CONTROL_CREATE_AGENT ||
		    req->opcode == PROTO_CONTROL_DELETE_AGENT) {
			if (!actor_allowed(req, 1))
				return;
		} else if (!actor_allowed(req, 0)) {
			return;
		}
	} else {
		if (role_core_daemons != ROLE_YES) {
			note("catalog %llu core_daemons is not supervised\n",
				(unsigned long long)req->catalog_id);
			clear_opcode(req->catalog_id);
			return;
		}
		if (row.opcode_null) {
			note("catalog %llu opcode is already clear\n",
				(unsigned long long)req->catalog_id);
			return;
		}
		if (opcode_of(row.opcode) != req->opcode) {
			note("catalog %llu opcode does not match the frame\n",
				(unsigned long long)req->catalog_id);
			return;
		}
		if (req->opcode < PROTO_CONTROL_CREATE || req->opcode > PROTO_CONTROL_DELETE) {
			note("catalog %llu opcode is not handled\n",
				(unsigned long long)req->catalog_id);
			clear_opcode(req->catalog_id);
			return;
		}
		if (!actor_allowed(req, 0))
			return;
	}
	switch (req->opcode) {
	case PROTO_CONTROL_CREATE:
		do_create(req->catalog_id, &row, req);
		break;
	case PROTO_CONTROL_START:
		do_start(req->catalog_id, &row, req);
		break;
	case PROTO_CONTROL_STOP:
		do_stop(req->catalog_id, &row);
		break;
	case PROTO_CONTROL_RESTART:
		do_restart(req->catalog_id, &row);
		break;
	case PROTO_CONTROL_DELETE:
		do_delete(req->catalog_id, &row);
		break;
	case PROTO_CONTROL_CREATE_AGENT:
		do_create_agent(req->catalog_id, &row, req);
		break;
	case PROTO_CONTROL_DELETE_AGENT:
		do_delete_agent(req->catalog_id, &row, req);
		break;
	case PROTO_CONTROL_START_AGENT:
		do_start_agent(req->catalog_id, &row, req);
		break;
	case PROTO_CONTROL_STOP_AGENT:
		do_stop_agent(req->catalog_id, &row, req);
		break;
	case PROTO_CONTROL_RESTART_AGENT:
		do_restart_agent(req->catalog_id, &row, req);
		break;
	default:
		break;
	}
}

static void run_respawns(void)
{
	int i;
	int rc;
	int64_t now;

	if (atomic_load(&shutting_down))
		return;
	now = mono_ms();
	for (i = 0; i < PAIR_MAX; i++) {
		struct pair *g = &pairs[i];

		if (!g->used || !g->pending_respawn || now < g->respawn_at)
			continue;
		g->pending_respawn = 0;
		g->stopping = 0;
		rc = bring_up(g, g->port, 0);
		if (rc == ACT_CONFIG) {
			stop_for_config(g, g->catalog_id);
		} else if (rc != ACT_OK) {
			g->pending_respawn = 1;
			g->respawn_at = mono_ms() + g->backoff_ms;
			if (g->backoff_ms < 30000)
				g->backoff_ms *= 2;
			note("catalog %llu respawn delayed\n",
				(unsigned long long)g->catalog_id);
		} else {
			refresh_live(g->catalog_id);
		}
	}
}

static void reload_pairs(void)
{
	struct topology next;
	int i;

	if (load_topology(&next, 0) == 0)
		topo = next;
	else
		note("keeping the previous topology\n");
	if (config_path[0] != '\0' && load_settings() != 0)
		note("settings file was not reread\n");
	for (i = 0; i < PAIR_MAX; i++) {
		struct pair *g = &pairs[i];
		uint64_t id;
		int port;
		int rc;

		if (!g->used || g->port <= 0)
			continue;
		id = g->catalog_id;
		port = g->port;
		stop_processes(g);
		g->stopping = 0;
		g->backoff_ms = 1000;
		rc = bring_up(g, port, 0);
		if (rc == ACT_CONFIG) {
			stop_for_config(g, id);
		} else if (rc != ACT_OK) {
			note("catalog %llu replace failed\n",
				(unsigned long long)id);
			fail_pair(g, id);
		} else {
			refresh_live(id);
		}
	}
}

static int next_timeout(void)
{
	int64_t now = mono_ms();
	int64_t best = -1;
	int i;

	for (i = 0; i < PAIR_MAX; i++) {
		if (!pairs[i].used || !pairs[i].pending_respawn)
			continue;
		if (best < 0 || pairs[i].respawn_at < best)
			best = pairs[i].respawn_at;
	}
	if (best < 0)
		return -1;
	if (best <= now)
		return 0;
	if (best - now > 60000)
		return 60000;
	return (int)(best - now);
}

static int dequeue(struct request *out)
{
	pthread_mutex_lock(&queue_mu);
	if (queue_count == 0) {
		pthread_mutex_unlock(&queue_mu);
		return 0;
	}
	*out = queue[queue_head];
	queue_head = (queue_head + 1) % QUEUE_MAX;
	queue_count--;
	pthread_mutex_unlock(&queue_mu);
	return 1;
}

static int enqueue(const struct request *req)
{
	pthread_mutex_lock(&queue_mu);
	if (queue_count == QUEUE_MAX) {
		pthread_mutex_unlock(&queue_mu);
		return -1;
	}
	queue[(queue_head + queue_count) % QUEUE_MAX] = *req;
	queue_count++;
	pthread_mutex_unlock(&queue_mu);
	if (eventfd_write(wake_fd, 1) != 0)
		return -1;
	return 0;
}

/* 0 the buffer was written. -1 a write error. */
static int write_full(int fd, const void *buf, size_t n)
{
	const uint8_t *p = buf;

	while (n > 0) {
		ssize_t put = write(fd, p, n);

		if (put < 0) {
			if (errno == EINTR)
				continue;
			return -1;
		}
		if (put == 0)
			return -1;
		p += (size_t)put;
		n -= (size_t)put;
	}
	return 0;
}

/* 0 the buffer is full. 1 the peer closed. -1 a read error. */
static int read_full(int fd, void *buf, size_t n)
{
	uint8_t *p = buf;

	while (n > 0) {
		ssize_t got = read(fd, p, n);

		if (got == 0)
			return 1;
		if (got < 0) {
			if (errno == EINTR)
				continue;
			return -1;
		}
		p += got;
		n -= (size_t)got;
	}
	return 0;
}

/* 0 when the peer is IPv4 and *addr is filled. -1 when getpeername
 * fails. 1 when the peer is not IPv4. buf is host:port, or "unknown".
 */
static int peer_label(int fd, char *buf, size_t n, struct sockaddr_in *addr)
{
	struct sockaddr_in got;
	socklen_t len = sizeof got;
	char host[INET_ADDRSTRLEN];

	snprintf(buf, n, "unknown");
	memset(&got, 0, sizeof got);
	if (getpeername(fd, (struct sockaddr *)&got, &len) != 0)
		return -1;
	if (got.sin_family != AF_INET)
		return 1;
	if (inet_ntop(AF_INET, &got.sin_addr, host, sizeof host) == NULL)
		return 1;
	snprintf(buf, n, "%s:%u", host, (unsigned)ntohs(got.sin_port));
	if (addr != NULL)
		*addr = got;
	return 0;
}

static const char *read_fail(int rd)
{
	if (rd < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == ETIMEDOUT))
		return "timeout";
	return "short read";
}

/* 8, 9, and 13 stay refused. read-config is 14. */
static int control_type_ok(uint16_t type)
{
	if (type >= PROTO_CONTROL_CREATE && type <= PROTO_CONTROL_DELETE)
		return 1;
	if (type == PROTO_CONTROL_CREATE_AGENT || type == PROTO_CONTROL_DELETE_AGENT)
		return 1;
	if (type >= PROTO_CONTROL_START_AGENT && type <= PROTO_CONTROL_RESTART_AGENT)
		return 1;
	if (type == PROTO_CONTROL_READ_CONFIG)
		return 1;
	return 0;
}

static void refuse_control(int fd, const char *peer, const char *why)
{
	note("refused %s: %s\n", peer, why);
	close(fd);
}

/* 0 the reply was written. -1 the peer stopped reading. */
static int reply_conf(int fd, uint16_t status, const void *body, uint32_t n)
{
	struct proto_frame frame;
	struct timeval tv;

	tv.tv_sec = 5;
	tv.tv_usec = 0;
	setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
	memset(&frame, 0, sizeof frame);
	frame.magic = PROTO_CONTROL_MAGIC;
	frame.version = PROTO_LAYOUT_VERSION;
	frame.type = status;
	frame.nbytes = n;
	if (write_full(fd, &frame, sizeof frame) != 0)
		return -1;
	if (n == 0)
		return 0;
	return write_full(fd, body, n);
}

/* 1 admin, 0 not an admin, -1 the lookup failed. The caller's connection. */
static int admin_on(MYSQL *db, uint64_t user_id)
{
	static const char sql[] =
		"SELECT core.user_is_application_admin(?)";
	MYSQL_STMT *st;
	MYSQL_BIND param;
	MYSQL_BIND out;
	uint64_t id = user_id;
	unsigned char flag = 0;
	my_bool is_null = 0;
	int fetch;

	st = mysql_stmt_init(db);
	if (st == NULL)
		return -1;
	if (mysql_stmt_prepare(st, sql, sizeof sql - 1) != 0) {
		note("config read: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	bind_u64(&param, &id);
	memset(&out, 0, sizeof out);
	out.buffer_type = MYSQL_TYPE_TINY;
	out.buffer = &flag;
	out.is_unsigned = 1;
	out.is_null = &is_null;
	if (mysql_stmt_bind_param(st, &param) != 0 ||
	    mysql_stmt_bind_result(st, &out) != 0 ||
	    mysql_stmt_execute(st) != 0) {
		note("config read: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	fetch = mysql_stmt_fetch(st);
	mysql_stmt_close(st);
	if (fetch != 0 || is_null)
		return -1;
	return flag ? 1 : 0;
}

/* 0 filled the names. 1 no such row. -1 the lookup failed.
 * host_null is 1 when host_id is NULL. */
static int conf_names(MYSQL *db, uint64_t id, char *config, size_t config_n,
		      char *host, size_t host_n, int *host_null)
{
	static const char sql[] =
		"SELECT config_name, host_id FROM core.catalog WHERE id = ?";
	MYSQL_STMT *st;
	MYSQL_BIND param;
	MYSQL_BIND out[2];
	unsigned long lens[2];
	my_bool nulls[2];
	my_bool errs[2];
	uint64_t id_param = id;
	int fetch;

	config[0] = '\0';
	host[0] = '\0';
	*host_null = 1;
	memset(lens, 0, sizeof lens);
	memset(nulls, 0, sizeof nulls);
	memset(errs, 0, sizeof errs);
	st = mysql_stmt_init(db);
	if (st == NULL)
		return -1;
	if (mysql_stmt_prepare(st, sql, sizeof sql - 1) != 0) {
		note("config read: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	bind_u64(&param, &id_param);
	memset(out, 0, sizeof out);
	out[0].buffer_type = MYSQL_TYPE_STRING;
	out[0].buffer = config;
	out[0].buffer_length = (unsigned long)config_n;
	out[0].length = &lens[0];
	out[0].is_null = &nulls[0];
	out[0].error = &errs[0];
	out[1].buffer_type = MYSQL_TYPE_STRING;
	out[1].buffer = host;
	out[1].buffer_length = (unsigned long)host_n;
	out[1].length = &lens[1];
	out[1].is_null = &nulls[1];
	out[1].error = &errs[1];
	if (mysql_stmt_bind_param(st, &param) != 0 ||
	    mysql_stmt_bind_result(st, out) != 0 ||
	    mysql_stmt_execute(st) != 0) {
		note("config read: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	fetch = mysql_stmt_fetch(st);
	mysql_stmt_close(st);
	if (fetch == MYSQL_NO_DATA)
		return 1;
	if (fetch != 0 || nulls[0] || errs[0] || errs[1]) {
		note("config read: catalog lookup\n");
		return -1;
	}
	finish_text(config, lens[0], config_n);
	*host_null = nulls[1] ? 1 : 0;
	if (*host_null == 0)
		finish_text(host, lens[1], host_n);
	return 0;
}

/* 0 filled *buf with *out_n bytes, including an empty file.
 * -1 missing, unreadable, or larger than the cap. */
static int read_game_file(const char *config_name, uint8_t **buf, uint32_t *out_n)
{
	char path[512];
	uint8_t *block;
	size_t got = 0;
	int n;
	int fd;

	*buf = NULL;
	*out_n = 0;
	if (!ident_ok(config_name) || topo.game_root[0] != '/')
		return -1;
	n = snprintf(path, sizeof path, "%s/%s/%s.conf",
		topo.game_root, config_name, config_name);
	if (n < 0 || (size_t)n >= sizeof path)
		return -1;
	fd = open(path, O_RDONLY | O_CLOEXEC);
	if (fd < 0)
		return -1;
	block = malloc(PROTO_CONTROL_CONF_MAX);
	if (block == NULL) {
		close(fd);
		return -1;
	}
	while (got < PROTO_CONTROL_CONF_MAX) {
		ssize_t piece = read(fd, block + got, PROTO_CONTROL_CONF_MAX - got);

		if (piece < 0) {
			if (errno == EINTR)
				continue;
			free(block);
			close(fd);
			return -1;
		}
		if (piece == 0)
			break;
		got += (size_t)piece;
	}
	if (got == PROTO_CONTROL_CONF_MAX) {
		uint8_t extra;
		ssize_t piece = read(fd, &extra, 1);

		while (piece < 0 && errno == EINTR)
			piece = read(fd, &extra, 1);
		if (piece != 0) {
			free(block);
			close(fd);
			return -1;
		}
	}
	close(fd);
	*buf = block;
	*out_n = (uint32_t)got;
	return 0;
}

/* Replies on fd. Does not close it, enqueue the request, or set opcode. */
static void serve_config_read(int fd, uint64_t catalog_id, uint64_t actor)
{
	MYSQL *db;
	char config[33];
	char host[33];
	uint8_t *buf = NULL;
	uint32_t n = 0;
	int host_null = 1;
	int admin;
	int names;

	if (actor == 0) {
		reply_conf(fd, (uint16_t)PROTO_CONTROL_CONF_REFUSED, NULL, 0);
		return;
	}
	db = connect_db();
	if (db == NULL) {
		reply_conf(fd, (uint16_t)PROTO_CONTROL_CONF_UNAVAILABLE, NULL, 0);
		return;
	}
	admin = admin_on(db, actor);
	if (admin < 0) {
		mysql_close(db);
		reply_conf(fd, (uint16_t)PROTO_CONTROL_CONF_UNAVAILABLE, NULL, 0);
		return;
	}
	if (admin == 0) {
		mysql_close(db);
		reply_conf(fd, (uint16_t)PROTO_CONTROL_CONF_REFUSED, NULL, 0);
		return;
	}
	names = conf_names(db, catalog_id, config, sizeof config,
		host, sizeof host, &host_null);
	mysql_close(db);
	if (names != 0 || host_null || strcmp(host, topo.host_id) != 0 ||
	    read_game_file(config, &buf, &n) != 0) {
		free(buf);
		reply_conf(fd, (uint16_t)PROTO_CONTROL_CONF_UNAVAILABLE, NULL, 0);
		return;
	}
	reply_conf(fd, (uint16_t)PROTO_CONTROL_CONF_OK, buf, n);
	free(buf);
}

static void *accept_main(void *unused)
{
	(void)unused;
	while (!atomic_load(&shutting_down)) {
		struct proto_frame frame;
		struct proto_control body;
		struct request req;
		struct sockaddr_in addr;
		struct timeval tv;
		char peer[64];
		const char *why;
		int saw;
		int rd;
		int fd = accept(control_listen, NULL, NULL);

		if (fd < 0) {
			if (errno == EINTR || errno == ECONNABORTED || errno == EAGAIN)
				continue;
			/* Shutdown closes the listener on purpose. The line
			 * is for the accept thread dying while the process
			 * is still up and no longer taking control messages.
			 */
			if (!atomic_load(&shutting_down))
				note("accept stopped: %s\n", strerror(errno));
			break;
		}
		tv.tv_sec = 5;
		tv.tv_usec = 0;
		setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
		memset(&addr, 0, sizeof addr);
		saw = peer_label(fd, peer, sizeof peer, &addr);
		if (saw != 0 || addr.sin_addr.s_addr != peer_addr.s_addr) {
			if (saw < 0) {
				int err = errno;

				note("refused %s: peer: %s\n", peer, strerror(err));
			} else {
				note("refused %s: wrong peer\n", peer);
			}
			close(fd);
			continue;
		}
		memset(&frame, 0, sizeof frame);
		memset(&body, 0, sizeof body);
		rd = read_full(fd, &frame, sizeof frame);
		if (rd != 0)
			why = read_fail(rd);
		else if (frame.magic != PROTO_CONTROL_MAGIC)
			why = "bad magic";
		else if (frame.version != PROTO_LAYOUT_VERSION)
			why = "bad version";
		else if (frame.nbytes != sizeof body)
			why = "bad size";
		else if (!control_type_ok(frame.type))
			why = "bad type";
		else {
			rd = read_full(fd, &body, sizeof body);
			if (rd != 0)
				why = read_fail(rd);
			else if (!key_ok(body.key))
				why = "bad key";
			else if (body.catalog_id == 0)
				why = "catalog id";
			else if (body.game_name_len > PROTO_CONTROL_NAME_MAX)
				why = "game name too long";
			else if (body.database_name_len > PROTO_CONTROL_NAME_MAX)
				why = "database name too long";
			else if (body.config_name_len > PROTO_CONTROL_NAME_MAX)
				why = "config name too long";
			else if (body.host_id_len > PROTO_CONTROL_NAME_MAX)
				why = "host id too long";
			else
				why = NULL;
		}
		if (why != NULL) {
			refuse_control(fd, peer, why);
			continue;
		}
		if (frame.type == (uint16_t)PROTO_CONTROL_READ_CONFIG) {
			if (body.game_name_len != 0 || body.database_name_len != 0 ||
			    body.config_name_len != 0 || body.host_id_len != 0)
				refuse_control(fd, peer, "name length");
			else {
				serve_config_read(fd, body.catalog_id, body.actor_user_id);
				close(fd);
			}
			continue;
		}
		close(fd);
		memset(&req, 0, sizeof req);
		req.catalog_id = body.catalog_id;
		req.opcode = frame.type;
		req.game_name_len = body.game_name_len;
		req.database_name_len = body.database_name_len;
		req.config_name_len = body.config_name_len;
		req.host_id_len = body.host_id_len;
		memcpy(req.game_name, body.game_name, body.game_name_len);
		memcpy(req.database_name, body.database_name, body.database_name_len);
		memcpy(req.config_name, body.config_name, body.config_name_len);
		memcpy(req.host_id, body.host_id, body.host_id_len);
		req.actor_user_id = body.actor_user_id;
		if (enqueue(&req) != 0)
			note("control queue is full: catalog %llu\n",
				(unsigned long long)body.catalog_id);
	}
	return NULL;
}

static void beat_catalog(MYSQL *db)
{
	uint64_t ids[PAIR_MAX];
	int n = 0;
	int i;
	char query[192];

	pthread_mutex_lock(&pairs_mu);
	for (i = 0; i < PAIR_MAX; i++) {
		if (pairs[i].used && pairs[i].catalog_id != 0)
			ids[n++] = pairs[i].catalog_id;
	}
	pthread_mutex_unlock(&pairs_mu);
	if (db == NULL)
		return;
	for (i = 0; i < n; i++) {
		snprintf(query, sizeof query,
			"UPDATE core.catalog SET game_heartbeat = UTC_TIMESTAMP() "
			"WHERE id = %llu AND state = 'ready'",
			(unsigned long long)ids[i]);
		if (mysql_query(db, query) != 0)
			note("heartbeat: %s\n", mysql_error(db));
	}
}

static int register_host(MYSQL *db)
{
	static const char insert_sql[] =
		"INSERT INTO core.hosts (host_id, display_name, address, control_port, "
		"core_daemons_supervise, agent_supervise, heartbeat) "
		"VALUES (?, ?, ?, ?, ?, ?, UTC_TIMESTAMP())";
	static const char update_sql[] =
		"UPDATE core.hosts SET display_name = ?, address = ?, control_port = ?, "
		"core_daemons_supervise = ?, agent_supervise = ?, heartbeat = UTC_TIMESTAMP() "
		"WHERE host_id = ?";
	static int logged = 0;
	MYSQL_STMT *st;
	MYSQL_BIND b[6];
	unsigned long host_len = 0;
	unsigned long name_len = 0;
	unsigned long addr_len = 0;
	unsigned int port_param;
	unsigned int core_flag;
	unsigned int agent_flag;
	unsigned int err;
	const char *sql = insert_sql;

	port_param = (unsigned int)control_port_live;
	core_flag = role_core_daemons == ROLE_YES ? 1u : 0u;
	agent_flag = role_agent == ROLE_YES ? 1u : 0u;

	if (db == NULL)
		return -1;
	st = mysql_stmt_init(db);
	if (st == NULL)
		return -1;
	bind_str(&b[0], topo.host_id, &host_len);
	bind_str(&b[1], topo.display_name, &name_len);
	bind_str(&b[2], topo.bind_address, &addr_len);
	bind_u32(&b[3], &port_param);
	bind_u32(&b[4], &core_flag);
	bind_u32(&b[5], &agent_flag);
	if (mysql_stmt_prepare(st, sql, (unsigned long)strlen(sql)) != 0 ||
	    mysql_stmt_bind_param(st, b) != 0 ||
	    mysql_stmt_execute(st) != 0) {
		err = mysql_stmt_errno(st);
		mysql_stmt_close(st);
		/* 1062 is the row already registered. Refresh it. */
		if (err != 1062) {
			if (!logged) {
				note("host heartbeat is not granted\n");
				logged = 1;
			}
			return -1;
		}
		st = mysql_stmt_init(db);
		if (st == NULL)
			return -1;
		sql = update_sql;
		bind_str(&b[0], topo.display_name, &name_len);
		bind_str(&b[1], topo.bind_address, &addr_len);
		bind_u32(&b[2], &port_param);
		bind_u32(&b[3], &core_flag);
		bind_u32(&b[4], &agent_flag);
		bind_str(&b[5], topo.host_id, &host_len);
		if (mysql_stmt_prepare(st, sql, (unsigned long)strlen(sql)) != 0 ||
		    mysql_stmt_bind_param(st, b) != 0 ||
		    mysql_stmt_execute(st) != 0) {
			if (!logged) {
				note("host heartbeat is not granted\n");
				logged = 1;
			}
			mysql_stmt_close(st);
			return -1;
		}
	}
	mysql_stmt_close(st);
	return 0;
}

static void attach_host(MYSQL *db)
{
	uint64_t ids[PAIR_MAX];
	char query[1024];
	int n = 0;
	int i;
	int used;

	pthread_mutex_lock(&pairs_mu);
	for (i = 0; i < PAIR_MAX; i++) {
		if (pairs[i].used && pairs[i].catalog_id != 0)
			ids[n++] = pairs[i].catalog_id;
	}
	pthread_mutex_unlock(&pairs_mu);
	if (n == 0 || db == NULL)
		return;
	used = snprintf(query, sizeof query,
		"UPDATE core.catalog SET host_id = '%s' "
		"WHERE host_id IS NULL AND state = 'ready' AND id IN (",
		topo.host_id);
	for (i = 0; i < n && used > 0 && (size_t)used < sizeof query; i++)
		used += snprintf(query + used, sizeof query - (size_t)used,
			"%s%llu", i ? "," : "", (unsigned long long)ids[i]);
	if (used < 0 || (size_t)used + 2 >= sizeof query)
		return;
	memcpy(query + used, ")", 2);
	if (mysql_query(db, query) != 0)
		note("host attach: %s\n", mysql_error(db));
}

static const char *conf_fault_text(const char *why)
{
	if (strcmp(why, "no_ruleset") == 0)
		return "no ruleset";
	if (strcmp(why, "no_map") == 0)
		return "no map";
	return "no ruleset or map";
}

static void note_audit(const char *target, const char *action, const char *outcome)
{
	struct audit_row row;
	const char *actor = topo.host_id[0] != '\0' ? topo.host_id : "gamed";

	memset(&row, 0, sizeof row);
	copy_str(row.actor, sizeof row.actor, actor);
	copy_str(row.target, sizeof row.target, target != NULL ? target : "");
	copy_str(row.action, sizeof row.action, action);
	copy_str(row.outcome, sizeof row.outcome, outcome);
	pthread_mutex_lock(&beat_mu);
	if (audit_count >= AUDIT_CAP) {
		pthread_mutex_unlock(&beat_mu);
		note("operator audit was not logged\n");
		return;
	}
	audit_q[(audit_head + audit_count) % AUDIT_CAP] = row;
	audit_count++;
	pthread_cond_signal(&beat_cv);
	pthread_mutex_unlock(&beat_mu);
}

static void stop_for_config(struct pair *g, uint64_t id)
{
	char why[32];
	char target[33];

	why[0] = '\0';
	target[0] = '\0';
	if (g != NULL) {
		copy_str(why, sizeof why, g->config_fault);
		copy_str(target, sizeof target, g->database_name);
		note("catalog %llu stopped: %s in %s\n",
			(unsigned long long)id, conf_fault_text(why), g->config_path);
		stop_processes(g);
		free_pair(g);
	}
	halt_game(id);
	if (why[0] == '\0')
		copy_str(why, sizeof why, "no_ruleset_map");
	if (target[0] == '\0')
		copy_str(target, sizeof target, "game");
	note_audit(target, "config", why);
}

static int insert_audit(MYSQL *db, const struct audit_row *row)
{
	static const char sql[] =
		"INSERT INTO core.operator_audit (actor, target, action, outcome) "
		"VALUES (?, ?, ?, ?)";
	MYSQL_STMT *st;
	MYSQL_BIND b[4];
	unsigned long lens[4];

	if (db == NULL)
		return -1;
	st = mysql_stmt_init(db);
	if (st == NULL)
		return -1;
	bind_str(&b[0], row->actor, &lens[0]);
	bind_str(&b[1], row->target, &lens[1]);
	bind_str(&b[2], row->action, &lens[2]);
	bind_str(&b[3], row->outcome, &lens[3]);
	if (mysql_stmt_prepare(st, sql, (unsigned long)strlen(sql)) != 0 ||
	    mysql_stmt_bind_param(st, b) != 0 ||
	    mysql_stmt_execute(st) != 0) {
		note("operator audit: %s\n", mysql_stmt_error(st));
		mysql_stmt_close(st);
		return -1;
	}
	mysql_stmt_close(st);
	return 0;
}

/* 0 when the queue is empty. 1 when a row was inserted. -1 when the
 * head row is still queued. The logging thread is the only caller.
 */
static int flush_audit(MYSQL *db)
{
	for (;;) {
		struct audit_row row;
		int have = 0;

		pthread_mutex_lock(&beat_mu);
		if (audit_count > 0) {
			row = audit_q[audit_head];
			have = 1;
		}
		pthread_mutex_unlock(&beat_mu);
		if (!have)
			return 0;
		if (insert_audit(db, &row) != 0)
			return -1;
		pthread_mutex_lock(&beat_mu);
		audit_head = (audit_head + 1u) % AUDIT_CAP;
		audit_count--;
		pthread_mutex_unlock(&beat_mu);
	}
}

static void *logging_main(void *unused)
{
	MYSQL *db = connect_db();

	(void)unused;
	/* The games list hides this host until its heartbeat is under a
	 * minute old. Write that row before waiting. The control listener
	 * is already open, and startup has already stopped leftover ready
	 * and failed rows. Later passes wait a minute, or until an audit row is
	 * queued or the process is shutting down. Shutdown still flushes
	 * the audit queue and does not refresh the heartbeat.
	 */
	for (;;) {
		int stop;
		int wrote;
		struct timespec ts;

		if (db == NULL || mysql_ping(db) != 0) {
			if (db != NULL)
				mysql_close(db);
			db = connect_db();
		}
		wrote = flush_audit(db);
		pthread_mutex_lock(&beat_mu);
		stop = atomic_load(&shutting_down);
		pthread_mutex_unlock(&beat_mu);
		if (stop)
			break;
		if (wrote < 0) {
			struct timespec pause;

			pause.tv_sec = 1;
			pause.tv_nsec = 0;
			nanosleep(&pause, NULL);
			continue;
		}
		beat_catalog(db);
		if (register_host(db) == 0)
			attach_host(db);
		clock_gettime(CLOCK_MONOTONIC, &ts);
		ts.tv_sec += 60;
		pthread_mutex_lock(&beat_mu);
		while (!atomic_load(&shutting_down) && audit_count == 0) {
			if (pthread_cond_timedwait(&beat_cv, &beat_mu, &ts) == ETIMEDOUT)
				break;
		}
		pthread_mutex_unlock(&beat_mu);
	}
	if (db != NULL)
		mysql_close(db);
	return NULL;
}

static int open_control(void)
{
	struct in_addr addr = bind_addr;
	struct sockaddr_in sa;
	int port = topo.control_port;
	int fd;
	int on = 1;

	copy_str(control_host, sizeof control_host, topo.bind_address);
	if (listen_override[0] != '\0') {
		if (parse_listen(listen_override, control_host, sizeof control_host, &port) != 0 ||
		    inet_pton(AF_INET, control_host, &addr) != 1) {
			note("--listen is not HOST:PORT\n");
			return -1;
		}
	}
	control_port_live = port;
	fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
	if (fd < 0)
		return -1;
	setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on);
	memset(&sa, 0, sizeof sa);
	sa.sin_family = AF_INET;
	sa.sin_addr = addr;
	sa.sin_port = htons((uint16_t)port);
	if (bind(fd, (struct sockaddr *)&sa, sizeof sa) != 0 || listen(fd, 16) != 0) {
		note("control listen %s:%d: %s\n", control_host, port, strerror(errno));
		close(fd);
		return -1;
	}
	control_listen = fd;
	return 0;
}

static void shutdown_master(void)
{
	int i;

	atomic_store(&shutting_down, 1);
	if (control_listen >= 0) {
		shutdown(control_listen, SHUT_RDWR);
		close(control_listen);
		control_listen = -1;
	}
	if (threads_up) {
		pthread_join(accept_thread, NULL);
		pthread_mutex_lock(&beat_mu);
		pthread_cond_signal(&beat_cv);
		pthread_mutex_unlock(&beat_mu);
		pthread_join(logging_thread, NULL);
		threads_up = 0;
	}
	for (i = 0; i < PAIR_MAX; i++) {
		uint64_t id;

		if (!pairs[i].used)
			continue;
		id = pairs[i].catalog_id;
		stop_processes(&pairs[i]);
		stop_ready_row(id);
		free_pair(&pairs[i]);
	}
	/* Plane hosts this process spawned. Another host's agents stay. */
	stop_all_planes();
	/* A ready or failed row with no slot is the same case startup
	 * recovers. Opcode is left as it stands. An agent-only master
	 * does not sweep game state. */
	if (role_core_daemons == ROLE_YES)
		reconcile_ready();
	if (catalog_db != NULL) {
		mysql_close(catalog_db);
		catalog_db = NULL;
	}
	if (pid_fd >= 0) {
		unlink(pid_path);
		close(pid_fd);
		pid_fd = -1;
	}
}

static void control_loop(void)
{
	for (;;) {
		struct pollfd pf[2];
		struct timespec ts;
		int timeout = next_timeout();
		struct request req;
		uint64_t woke;

		pf[0].fd = signal_fd;
		pf[0].events = POLLIN;
		pf[1].fd = wake_fd;
		pf[1].events = POLLIN;
		ts.tv_sec = timeout / 1000;
		ts.tv_nsec = (long)(timeout % 1000) * 1000000L;
		ppoll(pf, 2, timeout < 0 ? NULL : &ts, NULL);
		if (pf[0].revents & POLLIN)
			drain_signals(0);
		if (atomic_load(&shutting_down)) {
			shutdown_master();
			break;
		}
		if (pf[1].revents & POLLIN) {
			while (read(wake_fd, &woke, sizeof woke) > 0)
				;
			while (dequeue(&req))
				handle_request(&req);
		}
		run_respawns();
		if (hup_pending) {
			hup_pending = 0;
			reload_pairs();
		}
	}
}

/* Four characters of a PROTO_FOURCC, in wire order. */
static void note_magic(const char *name, uint32_t magic)
{
	char text[5];

	text[0] = (char)(magic & 0xffu);
	text[1] = (char)((magic >> 8) & 0xffu);
	text[2] = (char)((magic >> 16) & 0xffu);
	text[3] = (char)((magic >> 24) & 0xffu);
	text[4] = '\0';
	note("%s %s\n", name, text);
}

/* Layout magics this process includes. It does not link a ruleset. */
static void note_protocols(void)
{
	note("PROTO_LAYOUT_VERSION %u\n", PROTO_LAYOUT_VERSION);
	note_magic("PROTO_CONTROL_MAGIC", PROTO_CONTROL_MAGIC);
	note_magic("PROTO_QUEUE_MAGIC", PROTO_QUEUE_MAGIC);
	note_magic("PROTO_CONTROL_REGION_MAGIC", PROTO_CONTROL_REGION_MAGIC);
}

static void banner(void)
{
	char line[128];

	format_supervise(line, sizeof line);
	note("%s", line);
	if (!daemon_mode) {
		note("foreground\n");
		if (role_core_daemons == ROLE_YES) {
			note("simulation:     %s\n", sim_path);
			note("communication:  %s\n", comm_path);
			note("message:        %s\n", msg_path);
		}
		if (role_agent == ROLE_YES) {
			note("plane host:     %s\n", plane_path);
			note("agent worker:   %s\n", agent_worker_path);
		}
	}
	note("listen:         %s:%d\n", control_host, control_port_live);
	note_protocols();
	if (!daemon_mode)
		note("ready\n");
}

static void sweep_departing(MYSQL *db)
{
	char query[256];
	int n;

	n = snprintf(query, sizeof query,
		"UPDATE core.catalog SET state = 'stopped' "
		"WHERE state IN ('ready', 'failed') AND host_id = '%s'",
		topo.host_id);
	if (n > 0 && (size_t)n < sizeof query && mysql_query(db, query) != 0)
		note("catalog: %s\n", mysql_error(db));
	n = snprintf(query, sizeof query,
		"UPDATE core.catalog SET agent_state = 'stopped' "
		"WHERE agent_host_id = '%s'",
		topo.host_id);
	if (n > 0 && (size_t)n < sizeof query && mysql_query(db, query) != 0)
		note("catalog: %s\n", mysql_error(db));
}

/* Printed before detach. No listener and no host refresh. A failed
 * connect exits 1 so the next start can write the audit row. */
static int leave_unsupervised(const char *outcome)
{
	MYSQL *db;
	struct audit_row row;
	char line[128];
	const char *actor = topo.host_id[0] != '\0' ? topo.host_id : "gamed";

	format_supervise(line, sizeof line);
	note("%s", line);
	if (topo.credential_file[0] == '\0') {
		note("database: no credential file\n");
		return 1;
	}
	if (mysql_library_init(0, NULL, NULL) != 0) {
		note("mysql init failed\n");
		return 1;
	}
	db = connect_db();
	if (db == NULL) {
		mysql_library_end();
		return 1;
	}
	memset(&row, 0, sizeof row);
	copy_str(row.actor, sizeof row.actor, actor);
	copy_str(row.target, sizeof row.target, "gamed.conf");
	copy_str(row.action, sizeof row.action, "supervise");
	copy_str(row.outcome, sizeof row.outcome, outcome);
	insert_audit(db, &row);
	if (ident_ok(topo.host_id))
		sweep_departing(db);
	mysql_close(db);
	mysql_library_end();
	return 2;
}

static void write_supervise_audit(void)
{
	struct audit_row row;
	const char *actor = topo.host_id[0] != '\0' ? topo.host_id : "gamed";

	memset(&row, 0, sizeof row);
	copy_str(row.actor, sizeof row.actor, actor);
	copy_str(row.target, sizeof row.target, "gamed.conf");
	copy_str(row.action, sizeof row.action, "supervise");
	copy_str(row.outcome, sizeof row.outcome, role_outcome());
	insert_audit(catalog_db, &row);
}

int main(int argc, char **argv)
{
	sigset_t block;
	pthread_condattr_t attr;
	int topo_rc;

	setvbuf(stderr, NULL, _IOLBF, 0);
	parse_args(argc, argv);
	if (resolve_cluster() != 0) {
		usage();
		return 2;
	}
	if (load_settings() != 0)
		return 1;
	topo_rc = load_topology(&topo, 1);
	if (topo_rc == 2)
		return leave_unsupervised(role_outcome());
	if (topo_rc != 0)
		return 1;
	if (load_key() != 0)
		return 1;
	if (binaries_ready() != 0)
		return 1;
	init_child_env();
	if (role_agent == ROLE_YES)
		init_plane_env();
	become_daemon();
	umask(027);
	raise_nofile();
	if (drop_user() != 0)
		die("cannot drop user");
	take_master_log();
	sigemptyset(&block);
	sigaddset(&block, SIGHUP);
	sigaddset(&block, SIGTERM);
	sigaddset(&block, SIGINT);
	sigaddset(&block, SIGCHLD);
	if (pthread_sigmask(SIG_BLOCK, &block, NULL) != 0)
		die("cannot block signals");
	signal(SIGPIPE, SIG_IGN);
	if (take_pidfile() != 0)
		return 1;
	if (mysql_library_init(0, NULL, NULL) != 0)
		die("mysql init failed");
	catalog_db = connect_db();
	if (catalog_db == NULL)
		return 1;
	write_supervise_audit();
	if (role_core_daemons == ROLE_YES &&
	    (reconcile_ready() != 0 || release_opcodes() != 0))
		return 1;
	if (role_agent == ROLE_YES &&
	    (reconcile_agents() != 0 || release_agent_opcodes() != 0))
		return 1;
	if (open_control() != 0)
		return 1;
	pthread_condattr_init(&attr);
	pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
	pthread_cond_init(&beat_cv, &attr);
	pthread_condattr_destroy(&attr);
	signal_fd = signalfd(-1, &block, SFD_NONBLOCK | SFD_CLOEXEC);
	wake_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
	if (signal_fd < 0 || wake_fd < 0)
		die("cannot open signal fd");
	if (pthread_create(&accept_thread, NULL, accept_main, NULL) != 0)
		die("accept thread failed");
	if (pthread_create(&logging_thread, NULL, logging_main, NULL) != 0)
		die("logging thread failed");
	threads_up = 1;
	banner();
	control_loop();
	mysql_library_end();
	return 0;
}

static uint16_t opcode_of(const char *text)
{
	if (strcmp(text, "create") == 0)
		return PROTO_CONTROL_CREATE;
	if (strcmp(text, "start") == 0)
		return PROTO_CONTROL_START;
	if (strcmp(text, "stop") == 0)
		return PROTO_CONTROL_STOP;
	if (strcmp(text, "restart") == 0)
		return PROTO_CONTROL_RESTART;
	if (strcmp(text, "delete") == 0)
		return PROTO_CONTROL_DELETE;
	if (strcmp(text, "create-agent") == 0)
		return PROTO_CONTROL_CREATE_AGENT;
	if (strcmp(text, "delete-agent") == 0)
		return PROTO_CONTROL_DELETE_AGENT;
	if (strcmp(text, "start-agent") == 0)
		return PROTO_CONTROL_START_AGENT;
	if (strcmp(text, "stop-agent") == 0)
		return PROTO_CONTROL_STOP_AGENT;
	if (strcmp(text, "restart-agent") == 0)
		return PROTO_CONTROL_RESTART_AGENT;
	return 0;
}

static int host_ok(const struct row *row, const struct request *req)
{
	if (!row->host_null && strcmp(row->host_id, topo.host_id) != 0)
		return 0;
	if (req->host_id_len > 0 && !name_eq(req->host_id, req->host_id_len, topo.host_id))
		return 0;
	return 1;
}

static int names_ok(const struct row *row, const struct request *req)
{
	if (!name_eq(req->game_name, req->game_name_len, row->game_name))
		return 0;
	if (!name_eq(req->database_name, req->database_name_len, row->database_name))
		return 0;
	if (!name_eq(req->config_name, req->config_name_len, row->config_name))
		return 0;
	return 1;
}

static void fail_pair(struct pair *g, uint64_t id)
{
	if (g != NULL) {
		stop_processes(g);
		free_pair(g);
	}
	mark_failed(id);
}
