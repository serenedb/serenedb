////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "pg_serenedb.h"
#ifdef __linux__
#include <sys/prctl.h>
#endif

#include "access/xact.h"
#include "commands/dbcommands.h"
#include "common/username.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "postmaster/postmaster.h"
#include "replication/slot.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/lmgr.h"
#include "storage/lock.h"
#include "storage/lwlock.h"
#include "storage/pmsignal.h"
#include "tcop/tcopprot.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/varlena.h"

enum {
  kPort = 7890,
  kPollMs = 1000,
  kRetryMs = 10000,
  kRepairs = 60,
};

typedef enum Role {
  kSupervisor = 1,
  kWorker,
  kRunning,
  kStarter,
  kRepair,
} Role;

typedef struct Local {
  char name[NAMEDATALEN];
  char database[NAMEDATALEN];
  char publisher[2 * MAXPGPATH];
  int port;
} Local;

static char* program;
static char* data_directory;
static int memory_limit = 1024;
static int max_wal_keep_size = 10240;

static bool preloaded;
static pid_t child;

static bool Register(const char* function, Oid database, TransactionId creator,
                     int restart_seconds) {
  BackgroundWorker worker = {
    .bgw_name = "pg_serenedb",
    .bgw_type = "pg_serenedb",
    .bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION,
    .bgw_start_time = BgWorkerStart_RecoveryFinished,
    .bgw_restart_time = restart_seconds,
    .bgw_library_name = "pg_serenedb",
    .bgw_main_arg = ObjectIdGetDatum(database),
  };

  strlcpy(worker.bgw_function_name, function, sizeof(worker.bgw_function_name));
  memcpy(worker.bgw_extra, &creator, sizeof(creator));
  if (process_shared_preload_libraries_in_progress) {
    RegisterBackgroundWorker(&worker);
    return true;
  }
  return RegisterDynamicBackgroundWorker(&worker, NULL);
}

static bool Supervise(void) {
  return Register("pg_serenedb_supervise", InvalidOid, InvalidTransactionId,
                  kRetryMs / 1000);
}

static bool RunFor(Oid database, TransactionId creator) {
  return Register("pg_serenedb_run", database, creator, BGW_NEVER_RESTART);
}

void StartRepair(void) {
  static TimestampTz next;
  const TimestampTz now = GetCurrentTimestamp();

  if (now >= next) {
    Register("pg_serenedb_repair", MyDatabaseId, GetUserId(),
             BGW_NEVER_RESTART);
    next = TimestampTzPlusMilliseconds(now, kRetryMs);
  }
}

static LOCKTAG LockOf(Role role, Oid database) {
  LOCKTAG tag;

  SET_LOCKTAG_ADVISORY(tag, database, role, 0, kPort);
  return tag;
}

static bool Lock(Role role, Oid database, bool wait) {
  const LOCKTAG tag = LockOf(role, database);

  return LockAcquire(&tag, ExclusiveLock, true, !wait) != LOCKACQUIRE_NOT_AVAIL;
}

static void Unlock(Role role, Oid database) {
  const LOCKTAG tag = LockOf(role, database);

  LockRelease(&tag, ExclusiveLock, true);
}

static bool IsRead(const char* name) {
  ReplicationSlot* slot;
  bool active = false;

  LWLockAcquire(ReplicationSlotControlLock, LW_SHARED);
  slot = SearchNamedReplicationSlot(name, false);
  if (slot) {
    SpinLockAcquire(&slot->mutex);
#if PG_VERSION_NUM >= 190000
    active = slot->active_proc != INVALID_PROC_NUMBER;
#else
    active = slot->active_pid != 0;
#endif
    SpinLockRelease(&slot->mutex);
  }
  LWLockRelease(ReplicationSlotControlLock);
  return active;
}

static bool HasWorker(Oid database) {
  if (!Lock(kRunning, database, false)) {
    return true;
  }
  Unlock(kRunning, database);
  return false;
}

void StartLocal(void) {
  static TimestampTz next;
  const TimestampTz now = GetCurrentTimestamp();

  if (now >= next && !HasWorker(MyDatabaseId)) {
    RunFor(MyDatabaseId, InvalidTransactionId);
    next = TimestampTzPlusMilliseconds(now, kRetryMs);
  }
}

static const char* OsUser(void) {
  static char name[NAMEDATALEN];
  char* error;
  const char* user = *name ? NULL : get_user_name(&error);

  if (user) {
    strlcpy(name, user, sizeof(name));
  }
  return name;
}

static char* FindProgram(void) {
  const char* path = getenv("PATH");
  char* directory;

  if (first_dir_separator(program)) {
    return access(program, X_OK) == 0 ? pstrdup(program) : NULL;
  }
  for (directory = strtok(pstrdup(path ? path : ""), ":"); directory;
       directory = strtok(NULL, ":")) {
    char* file = psprintf("%s/%s", directory, program);

    if (access(file, X_OK) == 0) {
      return file;
    }
  }
  return NULL;
}

static bool IsUsed(int port, char** sockets) {
  PGconn* pg = PQconnectStart(psprintf("port=%d", port));
  const bool used = PQstatus(pg) != CONNECTION_BAD;

  *sockets = pstrdup(PQhost(pg));
  PQfinish(pg);
  return used;
}

static int FreePort(void) {
  int port = kPort;
  char* sockets;

  while (IsUsed(port, &sockets)) {
    ++port;
  }
  return port;
}

static const char* FindProblem(void) {
  char* sockets;

  if (!FindProgram()) {
    return psprintf("can't find the program %s (pg_serenedb.serened)", program);
  }
  if (pg_mkdir_p(pstrdup(data_directory), S_IRWXU) != 0) {
    return psprintf(
      "can't create the directory %s (pg_serenedb.data_directory): %m",
      data_directory);
  }
  (void)IsUsed(kPort, &sockets);
  if (*sockets != '/') {
    return psprintf("the environment variable PGHOST is %s", sockets);
  }
  return NULL;
}

static void Execute(const char* sql) {
  SPI_connect();
  SPI_execute(sql, false, 0);
  SPI_finish();
}

static void Complete(const ForeignServer* server) {
  const char* why = FindProblem();

  if (why) {
    ereport(ERROR, errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("Postgres can't start SereneDB: %s", why),
            errhint("To use a SereneDB that already runs, give the server its "
                    "host."));
  }
  Execute(psprintf(
    "ALTER SERVER " NAME " OPTIONS (%sADD dbname %s, ADD requirepeer %s)",
    OptionOf(server->options, "port") ? ""
                                      : psprintf("ADD port '%d', ", FreePort()),
    quote_literal_cstr(get_database_name(MyDatabaseId)),
    quote_literal_cstr(OsUser())));
  Execute("CREATE USER MAPPING IF NOT EXISTS FOR PUBLIC SERVER " NAME
          " OPTIONS (user 'postgres', password_required 'false')");
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(pg_serenedb_start);

Datum pg_serenedb_start(PG_FUNCTION_ARGS) {
  const ForeignServer* server = CreatedLocal(fcinfo);

  if (!server || IsBinaryUpgrade) {
    PG_RETURN_NULL();
  }
  if (!superuser()) {
    ereport(ERROR, errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
            errmsg("only a superuser can have Postgres start SereneDB"),
            errhint("Give the server the host of a running SereneDB."));
  }
  if (!preloaded) {
    ereport(ERROR, errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("pg_serenedb isn't in shared_preload_libraries"),
            errhint("Add it there and restart Postgres."));
  }
  if (!OptionOf(server->options, "dbname")) {
    Complete(server);
  }
  if (!RunFor(MyDatabaseId, GetTopTransactionId())) {
    ereport(ERROR, errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
            errmsg("Postgres can't start SereneDB: no background worker is "
                   "free"),
            errhint("Raise max_worker_processes."));
  }
  PG_RETURN_NULL();
}

static Local Look(void) {
  Local local = {0};
  const ForeignServer* server;
  const char *port, *database;

  StartTransactionCommand();
  server = GetForeignServerByName(NAME, true);
  if (server && IsLocal(server) && superuser_arg(server->owner) &&
      (port = OptionOf(server->options, "port")) &&
      (database = OptionOf(server->options, "dbname")) &&
      SearchSysCacheExists1(EVENTTRIGGERNAME, CStringGetDatum(SYNC))) {
    const Oid role = get_role_oid(OsUser(), true);
    List* directories = NIL;
    StringInfoData info;

    initStringInfo(&info);
    SplitDirectoriesString(pstrdup(Unix_socket_directories), ',', &directories);
    AddOption(&info, "host", directories ? linitial(directories) : "localhost");
    AddOption(&info, "port", psprintf("%d", PostPortNumber));
    AddOption(&info, "dbname", get_database_name(MyDatabaseId));
    AddOption(&info, "user",
              OidIsValid(role) && superuser_arg(role)
                ? OsUser()
                : GetUserNameFromId(server->owner, false));
    strlcpy(local.name, LocalName(server), sizeof(local.name));
    strlcpy(local.database, database, sizeof(local.database));
    strlcpy(local.publisher, info.data, sizeof(local.publisher));
    local.port = atoi(port);
  }
  CommitTransactionCommand();
  return local;
}

static List* Names(void) {
  List* names = NIL;
  DIR* directory = AllocateDir(data_directory);
  const struct dirent* entry;

  while (directory && (entry = ReadDir(directory, data_directory))) {
    names = lappend(names, pstrdup(entry->d_name));
  }
  if (directory) {
    FreeDir(directory);
  }
  LWLockAcquire(ReplicationSlotControlLock, LW_SHARED);
  for (int i = 0; i < max_replication_slots; ++i) {
    const ReplicationSlot* slot = &ReplicationSlotCtl->replication_slots[i];

    if (slot->in_use) {
      names = lappend(names, pstrdup(NameStr(slot->data.name)));
    }
  }
  LWLockRelease(ReplicationSlotControlLock);
  return names;
}

static Oid DatabaseOf(const char* name) {
  Oid database, server;
  int length = 0;

  return sscanf(name, NAME "_%u_%u%n", &database, &server, &length) == 2 &&
             !name[length]
           ? database
           : InvalidOid;
}

static void Remove(const char* name) {
  char* directory = psprintf("%s/%s", data_directory, name);

  if (access(directory, F_OK) == 0) {
    rmtree(directory, true);
    ereport(LOG, errmsg("removed SereneDB's data in %s", directory));
  }
  if (SearchNamedReplicationSlot(name, true)) {
    ReplicationSlotDrop(name, false);
  }
}

static void RemoveOthers(const char* name) {
  ListCell* lc;

  foreach (lc, Names()) {
    if (DatabaseOf(lfirst(lc)) == MyDatabaseId &&
        strcmp(lfirst(lc), name) != 0) {
      Remove(lfirst(lc));
    }
  }
}

static bool IsRunning(const char** why) {
  int status;

  if (child && waitpid(child, &status, WNOHANG) == child) {
    *why = wait_result_to_str(status);
    child = 0;
  }
  return child != 0;
}

static void Stop(void) {
  const TimestampTz give_up =
    TimestampTzPlusMilliseconds(GetCurrentTimestamp(), kRetryMs);
  const char* why;

  while (IsRunning(&why)) {
    kill(child, GetCurrentTimestamp() < give_up ? SIGTERM : SIGKILL);
    if (!PostmasterIsAlive()) {
      return;
    }
    pg_usleep(20000);
  }
}

static void StopAtExit(int code, Datum arg) { Stop(); }

static void Become(const char* file, char* const* arguments, pid_t parent) {
  sigset_t none;

  sigemptyset(&none);
  sigprocmask(SIG_SETMASK, &none, NULL);
#ifdef __linux__
  if (write(open("/proc/self/oom_score_adj", O_WRONLY), "500", 3) < 0) {
    perror("/proc/self/oom_score_adj");
  }
  prctl(PR_SET_PDEATHSIG, SIGTERM);
#endif
  umask(0077);
  if (getppid() == parent && chdir("/") == 0 &&
      dup2(STDERR_FILENO, STDOUT_FILENO) >= 0) {
    for (int fd = STDERR_FILENO + 1; fd < 1024; ++fd) {
      close(fd);
    }
    execv(file, arguments);
    perror(file);
  }
  _exit(127);
}

static const char* Launch(Local* local) {
  char* directory = psprintf("%s/%s", data_directory, local->name);
  const char* why = FindProblem();
  const pid_t parent = getpid();
  char* sockets;

  if (why) {
    return why;
  }
  Lock(kStarter, InvalidOid, true);
  if (IsUsed(local->port, &sockets) && access(directory, F_OK) != 0) {
    local->port = FreePort();
    StartTransactionCommand();
    PushActiveSnapshot(GetTransactionSnapshot());
    Execute(
      psprintf("ALTER SERVER " NAME " OPTIONS (SET port '%d')", local->port));
    PopActiveSnapshot();
    CommitTransactionCommand();
  }
  if (IsUsed(local->port, &sockets)) {
    why = psprintf("another server uses port %d in %s", local->port, sockets);
  } else {
    char* arguments[] = {
      "serened",
      directory,
      psprintf("--listen=postgres://%s?port=%d", sockets, local->port),
      "--log_level=warning",
      NULL,
    };
    const char* file = FindProgram();
    const TimestampTz give_up =
      TimestampTzPlusMilliseconds(GetCurrentTimestamp(), kRetryMs);

    fflush(NULL);
    child = fork();
    if (child == 0) {
      Become(file, arguments, parent);
    }
    if (child < 0) {
      why = psprintf("could not fork: %m");
      child = 0;
    }
    while (IsRunning(&why) && !IsUsed(local->port, &sockets) &&
           GetCurrentTimestamp() < give_up) {
      Pause(20);
    }
  }
  Unlock(kStarter, InvalidOid);
  if (child) {
    Supervise();
    ereport(LOG, errmsg("started SereneDB with PID %d on port %d in %s",
                        (int)child, local->port, directory));
  }
  return why;
}

static const char* RunLocal(const Local* local, const char* database,
                            const char* sql, int* code) {
  const TimestampTz deadline =
    TimestampTzPlusMilliseconds(GetCurrentTimestamp(), kRetryMs);
  const char* why;
  StringInfoData info;
  PGconn* pg;
  PGresult* result;

  *code = ERRCODE_CONNECTION_FAILURE;
  initStringInfo(&info);
  appendStringInfo(&info, "port=%d user=postgres ", local->port);
  AddOption(&info, "dbname", database);
  AddOption(&info, "fallback_application_name", "pg_serenedb");
  AddOption(&info, "options", "-c client_min_messages=warning");
  pg = PQconnectStart(info.data);
  if (FinishConnecting(pg, deadline) && PQsendQuery(pg, sql)) {
    while ((result = Receive(pg))) {
      const char* state = PQresultErrorField(result, PG_DIAG_SQLSTATE);

      if (PQresultStatus(result) == PGRES_COMMAND_OK) {
        *code = 0;
      } else if (state) {
        *code = MAKE_SQLSTATE(state[0], state[1], state[2], state[3], state[4]);
      }
      PQclear(result);
    }
  }
  why = *code ? pchomp(PQerrorMessage(pg)) : NULL;
  PQfinish(pg);
  return why;
}

static const char* Prepare(const Local* local) {
  int code;
  const char* why = RunLocal(
    local, "postgres",
    psprintf("SET GLOBAL memory_limit = '%dMiB'", memory_limit), &code);

  if (!why) {
    why = RunLocal(local, "postgres", "CREATE ROLE " READER, &code);
  }
  if (!why || code == ERRCODE_DUPLICATE_OBJECT) {
    why = RunLocal(
      local, "postgres",
      psprintf("CREATE DATABASE %s", quote_identifier(local->database)), &code);
  }
  return code == ERRCODE_DUPLICATE_DATABASE ? NULL : why;
}

static void Report(const char* why) {
  static char last[1024];

  if (why && strncmp(last, why, sizeof(last) - 1) != 0) {
    ereport(WARNING, errmsg("Postgres can't use its SereneDB: %s", why));
  }
  strlcpy(last, why ? why : "", sizeof(last));
}

static void InTransaction(void (*work)(void)) {
  StartTransactionCommand();
  PushActiveSnapshot(GetTransactionSnapshot());
  work();
  PopActiveSnapshot();
  CommitTransactionCommand();
}

static bool Attempt(void (*work)(void)) {
  const MemoryContext context = CurrentMemoryContext;
  volatile bool done = false;

  PG_TRY();
  {
    InTransaction(work);
    done = true;
  }
  PG_CATCH();
  {
    HOLD_INTERRUPTS();
    MemoryContextSwitchTo(context);
    EmitErrorReport();
    AbortCurrentTransaction();
    FlushErrorState();
    RESUME_INTERRUPTS();
  }
  PG_END_TRY();
  MemoryContextSwitchTo(context);
  return done;
}

static bool needs_slot, repaired;

static void CheckSlot(void) { needs_slot = NeedsSlot(); }

static void RepairCopies(void) {
  const int level = NewGUCNestLevel();

  (void)set_config_option("lock_timeout", "100ms", PGC_USERSET, PGC_S_SESSION,
                          GUC_ACTION_SAVE, true, 0, false);
  repaired = Repair();
  AtEOXact_GUC(true, level);
}

static bool RepairAll(void) {
  return Attempt(CheckSlot) &&
         (!needs_slot || (Attempt(ForgetCopies) && Attempt(RenewSlot))) &&
         Attempt(RepairCopies);
}

static void LimitLog(const char* name) {
  const XLogRecPtr end = GetXLogWriteRecPtr();
  ReplicationSlot* slot;
  XLogRecPtr kept = end;

  LWLockAcquire(ReplicationSlotControlLock, LW_SHARED);
  slot = SearchNamedReplicationSlot(name, false);
  if (slot) {
    SpinLockAcquire(&slot->mutex);
    if (XLogRecPtrIsValid(slot->data.restart_lsn)) {
      kept = slot->data.restart_lsn;
    }
    SpinLockRelease(&slot->mutex);
  }
  LWLockRelease(ReplicationSlotControlLock);
  if (max_wal_keep_size >= 0 && kept < end &&
      (end - kept) / (1024 * 1024) >= max_wal_keep_size && !IsRead(name)) {
    ReplicationSlotDrop(name, true);
    ereport(WARNING,
            errmsg("SereneDB copies its tables again, because Postgres kept "
                   "more than %d MB of its log for it",
                   max_wal_keep_size));
  }
}

static void CreatePublication(void) {
  const char* name =
    psprintf("pg_%s", LocalName(GetForeignServerByName(NAME, false)));

  if (!SearchSysCacheExists1(PUBLICATIONNAME, CStringGetDatum(name))) {
    Execute(psprintf("CREATE PUBLICATION %s", name));
  }
}

static void CreateSlot(void) {
  Execute(
    psprintf("SELECT pg_catalog.pg_create_logical_replication_slot('%s', "
             "'pgoutput')",
             LocalName(GetForeignServerByName(NAME, false))));
}

static const char* Subscribe(const Local* local) {
  const char* publisher = quote_literal_cstr(local->publisher);
  int code;
  const char* why = RunLocal(
    local, local->database,
    psprintf("ALTER SUBSCRIPTION " NAME " CONNECTION %s", publisher), &code);

  if (code != ERRCODE_UNDEFINED_OBJECT) {
    return why;
  }
  if (SearchNamedReplicationSlot(local->name, true)) {
    ReplicationSlotDrop(local->name, false);
  }
  InTransaction(CreateSlot);
  return RunLocal(
    local, local->database,
    psprintf("CREATE SUBSCRIPTION " NAME " CONNECTION %s PUBLICATION pg_%s"
             " WITH (slot_name = '%s', create_slot = false)",
             publisher, local->name, local->name),
    &code);
}

PGDLLEXPORT void pg_serenedb_repair(Datum database);

void pg_serenedb_repair(Datum database) {
  Oid user;

  memcpy(&user, MyBgworkerEntry->bgw_extra, sizeof(user));
  BackgroundWorkerUnblockSignals();
  BackgroundWorkerInitializeConnectionByOid(DatumGetObjectId(database), user,
                                            0);
  if (Lock(kRepair, MyDatabaseId, false)) {
    quote_all_identifiers = true;
    SetConfigOption("deadlock_timeout", "10ms", PGC_SUSET, PGC_S_OVERRIDE);
    for (int i = 0; i < kRepairs; ++i) {
      if (RepairAll() && repaired && IsRead(slot_name)) {
        break;
      }
      Pause(kPollMs);
    }
  }
}

PGDLLEXPORT void pg_serenedb_run(Datum database);

void pg_serenedb_run(Datum database) {
  Local running = {.port = -1};
  bool ready = false, subscribed = false;
  TimestampTz next = 0;
  TransactionId creator;
  MemoryContext round;

  pqsignal(SIGHUP, SignalHandlerForConfigReload);
  pqsignal(SIGTERM, die);
  BackgroundWorkerUnblockSignals();
  BackgroundWorkerInitializeConnectionByOid(DatumGetObjectId(database),
                                            InvalidOid, 0);
  memcpy(&creator, MyBgworkerEntry->bgw_extra, sizeof(creator));
  if (TransactionIdIsValid(creator)) {
    StartTransactionCommand();
    XactLockTableWait(creator, NULL, NULL, XLTW_None);
    CommitTransactionCommand();
  }
  if (!Lock(kWorker, MyDatabaseId, false)) {
    proc_exit(0);
  }
  Lock(kRunning, MyDatabaseId, true);
  before_shmem_exit(StopAtExit, 0);
  quote_all_identifiers = true;
  SetConfigOption("deadlock_timeout", "10ms", PGC_SUSET, PGC_S_OVERRIDE);
  round = AllocSetContextCreate(TopMemoryContext, "pg_serenedb",
                                ALLOCSET_DEFAULT_SIZES);
  for (;;) {
    const Local local = Look();
    const char* why = NULL;

    MemoryContextReset(round);
    MemoryContextSwitchTo(round);
    if (strcmp(local.name, running.name) != 0 || local.port != running.port) {
      Stop();
      RemoveOthers(local.name);
      running = local;
      continue;
    }
    if (!*local.name) {
      proc_exit(0);
    }
    if (ConfigReloadPending) {
      ConfigReloadPending = false;
      ProcessConfigFile(PGC_SIGHUP);
      ready = false;
    }
    if (!IsRunning(&why)) {
      ready = subscribed = false;
      why = why ? why : Launch(&running);
    }
    if (!why && !ready) {
      why = Prepare(&running);
      ready = !why;
    }
    if (!why && !subscribed) {
      InTransaction(CreatePublication);
      why = Subscribe(&running);
      subscribed = !why;
      next = 0;
    }
    if (subscribed && (GetCurrentTimestamp() >= next || !IsRead(local.name))) {
      if (RepairAll()) {
        next = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
                                           INT64CONST(1000) * kRepairSeconds);
      } else {
        why = "it can't be repaired yet";
        next = 0;
      }
    }
    LimitLog(local.name);
    Report(why);
    Pause(why ? kRetryMs : kPollMs);
  }
}

PGDLLEXPORT void pg_serenedb_supervise(Datum unused);

void pg_serenedb_supervise(Datum unused) {
  bool needed = true;
  ListCell* lc;

  BackgroundWorkerUnblockSignals();
  BackgroundWorkerInitializeConnection(NULL, NULL, 0);
  if (!Lock(kSupervisor, InvalidOid, false)) {
    proc_exit(0);
  }
  while (needed) {
    needed = false;
    StartTransactionCommand();
    foreach (lc, Names()) {
      const Oid database = DatabaseOf(lfirst(lc));

      if (!OidIsValid(database)) {
        continue;
      }
      needed = true;
      if (!SearchSysCacheExists1(DATABASEOID, ObjectIdGetDatum(database))) {
        Remove(lfirst(lc));
      } else if (!HasWorker(database)) {
        RunFor(database, InvalidTransactionId);
      }
    }
    CommitTransactionCommand();
    if (needed) {
      Pause(kRetryMs);
    }
  }
}

static bool CheckDirectory(char** value, void** extra, GucSource source) {
  if (!is_absolute_path(*value) || path_is_prefix_of_path(DataDir, *value)) {
    GUC_check_errdetail(
      "It must be an absolute path outside Postgres's data directory.");
    return false;
  }
  return true;
}

void InitLocal(void) {
  DefineCustomStringVariable(
    "pg_serenedb.serened",
    "Sets the program with which Postgres starts SereneDB.", NULL, &program,
    "serened", PGC_SIGHUP, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
  DefineCustomStringVariable(
    "pg_serenedb.data_directory",
    "Sets the directory for the data of the SereneDB that Postgres starts.",
    NULL, &data_directory,
    MemoryContextStrdup(TopMemoryContext, psprintf("%s_" NAME, DataDir)),
    PGC_SIGHUP, GUC_SUPERUSER_ONLY, CheckDirectory, NULL, NULL);
  DefineCustomIntVariable(
    "pg_serenedb.memory_limit",
    "Sets the memory limit of the SereneDB that Postgres starts.", NULL,
    &memory_limit, memory_limit, 64, INT_MAX / 1024, PGC_SIGHUP, GUC_UNIT_MB,
    NULL, NULL, NULL);
  DefineCustomIntVariable(
    "pg_serenedb.max_wal_keep_size",
    "Sets how much of its log Postgres keeps for the SereneDB that it starts.",
    NULL, &max_wal_keep_size, max_wal_keep_size, -1, INT_MAX / 1024, PGC_SIGHUP,
    GUC_UNIT_MB, NULL, NULL, NULL);
  preloaded = process_shared_preload_libraries_in_progress;
  if (preloaded && !IsBinaryUpgrade) {
    Supervise();
  }
}
