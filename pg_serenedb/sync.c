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

#include "postgres.h"

#include "access/genam.h"
#include "access/table.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/index.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_foreign_server.h"
#include "catalog/pg_publication.h"
#include "catalog/pg_type.h"
#include "commands/comment.h"
#include "commands/defrem.h"
#include "commands/event_trigger.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/parsenodes.h"
#include "parser/parse_type.h"
#include "pg_serenedb.h"
#include "replication/slot.h"
#include "storage/lmgr.h"
#include "utils/builtins.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/relcache.h"
#include "utils/resowner.h"
#include "utils/syscache.h"

enum {
  kFailures = 2,
  kPeekedChanges = 100000,
};

PGDLLEXPORT PG_FUNCTION_INFO_V1(pg_serenedb_tokenizer);

Datum pg_serenedb_tokenizer(PG_FUNCTION_ARGS) {
  List* options = (List*)PG_GETARG_POINTER(0);
  const DefElem* option = list_length(options) == 1 ? linitial(options) : NULL;

  if (!option || strcmp(option->defname, "tokenizer") != 0) {
    ereport(ERROR, errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("a text search dictionary with the template " NAME
                   " takes the option \"tokenizer\" and no other"));
  }
  PG_RETURN_POINTER(option);
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(pg_serenedb_lexize);

Datum pg_serenedb_lexize(PG_FUNCTION_ARGS) {
  ereport(ERROR, errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
          errmsg("a text search dictionary with the template " NAME
                 " only works in an inverted index"));
}

typedef struct Caller {
  Oid user;
  int context;
  int level;
} Caller;

static Caller BecomeSuperuser(void) {
  Caller caller = {.level = NewGUCNestLevel()};

  GetUserIdAndSecContext(&caller.user, &caller.context);
  SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID,
                         caller.context | SECURITY_LOCAL_USERID_CHANGE);
  (void)set_config_option("search_path", "pg_catalog, pg_temp", PGC_USERSET,
                          PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
  return caller;
}

static void BecomeCaller(const Caller* caller) {
  AtEOXact_GUC(true, caller->level);
  SetUserIdAndSecContext(caller->user, caller->context);
}

static void AddDictionary(const char* name) {
  static const char* const kStatements[] = {
    "CREATE OPERATOR CLASS pg_catalog.%s FOR TYPE pg_catalog.text USING "
    "inverted AS STORAGE pg_catalog.text",
    "ALTER EXTENSION pg_serenedb ADD OPERATOR CLASS pg_catalog.%s USING "
    "inverted",
    "ALTER EXTENSION pg_serenedb ADD OPERATOR FAMILY pg_catalog.%s USING "
    "inverted",
  };
  Caller caller;

  if (OidIsValid(get_opclass_oid(get_index_am_oid("inverted", false),
                                 list_make1(makeString(pstrdup(name))),
                                 true))) {
    return;
  }
  caller = BecomeSuperuser();
  SPI_connect();
  for (int i = 0; i != lengthof(kStatements); ++i) {
    SPI_execute(psprintf(kStatements[i], quote_identifier(name)), false, 0);
  }
  SPI_finish();
  BecomeCaller(&caller);
  CommandCounterIncrement();
}

static bool HasOurTemplate(const DefineStmt* stmt) {
  ListCell* lc;

  foreach (lc, stmt->definition) {
    DefElem* option = lfirst_node(DefElem, lc);

    if (strcmp(option->defname, "template") == 0) {
      return strcmp(strVal(llast(defGetQualifiedName(option))), NAME) == 0;
    }
  }
  return false;
}

static void IncludeInOneKey(IndexStmt* stmt) {
  const MemoryContext old = MemoryContextSwitchTo(GetMemoryChunkContext(stmt));
  IndexElem* key = makeNode(IndexElem);
  RowExpr* row = makeNode(RowExpr);
  ListCell* lc;

  row->row_format = COERCE_EXPLICIT_CALL;
  row->location = -1;
  foreach (lc, stmt->indexIncludingParams) {
    ColumnRef* column = makeNode(ColumnRef);

    column->fields = list_make1(makeString(lfirst_node(IndexElem, lc)->name));
    column->location = -1;
    row->args = lappend(row->args, column);
  }
  key->expr = (Node*)makeFuncCall(
    list_make2(makeString("pg_catalog"), makeString("pg_serenedb_include")),
    list_make1(row), COERCE_EXPLICIT_CALL, -1);
  key->indexcolname = "include";
  stmt->indexParams = lappend(stmt->indexParams, key);
  stmt->indexIncludingParams = NIL;
  MemoryContextSwitchTo(old);
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(pg_serenedb_add_dictionaries);

Datum pg_serenedb_add_dictionaries(PG_FUNCTION_ARGS) {
  const Node* node;
  IndexStmt* stmt;
  bool has_names = true;
  ListCell* lc;

  if (!CALLED_AS_EVENT_TRIGGER(fcinfo)) {
    ereport(ERROR, errcode(ERRCODE_E_R_I_E_EVENT_TRIGGER_PROTOCOL_VIOLATED),
            errmsg("pg_serenedb_add_dictionaries can only be called as an "
                   "event trigger"));
  }
  node = ((EventTriggerData*)fcinfo->context)->parsetree;
  if (!IsBinaryUpgrade && IsA(node, DefineStmt) &&
      HasOurTemplate((DefineStmt*)node)) {
    AddDictionary(strVal(llast(((DefineStmt*)node)->defnames)));
  }
  stmt = (IndexStmt*)node;
  if (IsBinaryUpgrade || !IsA(node, IndexStmt) ||
      strcmp(stmt->accessMethod, "inverted") != 0) {
    PG_RETURN_NULL();
  }
  if (!OidIsValid(get_foreign_server_oid(NAME, true))) {
    ereport(ERROR, errcode(ERRCODE_UNDEFINED_OBJECT),
            errmsg("an inverted index needs the server " NAME),
            errhint("Create it with CREATE SERVER " NAME
                    " FOREIGN DATA WRAPPER postgres_fdw."));
  }
  foreach (lc, stmt->indexParams) {
    const IndexElem* key = lfirst_node(IndexElem, lc);

    if (list_length(key->opclass) == 1) {
      AddDictionary(strVal(linitial(key->opclass)));
    }
  }
  foreach (lc, stmt->indexIncludingParams) {
    has_names &= lfirst_node(IndexElem, lc)->name != NULL;
  }
  if (has_names && stmt->indexIncludingParams &&
      list_length(stmt->indexParams) + list_length(stmt->indexIncludingParams) >
        INDEX_MAX_KEYS) {
    IncludeInOneKey(stmt);
  }
  PG_RETURN_NULL();
}

static struct Connection* remote;
static List* added;
static List* dropped;
static char* slot;
static bool local;

static void RunThere(const char* sql, bool is_one) {
  const char* why = NULL;

  if (!remote) {
    const ForeignServer* server = GetForeignServerByName(NAME, false);

    local = IsLocal(server);
    slot = MemoryContextStrdup(TopTransactionContext,
                               local ? LocalName(server) : slot_name);
    remote = Open();
    why = Run(remote, "BEGIN; SET LOCAL search_path = public", NULL);
  }
  if (!why) {
    why = is_one ? RunOne(remote, sql) : Run(remote, sql, NULL);
  }
  if (why) {
    ereport(ERROR, errcode(ERRCODE_FDW_ERROR),
            errmsg("SereneDB can't build the index: %s", why),
            errcontext("SQL in SereneDB: %s", sql));
  }
}

static void CreateDictionary(const char* sql, bool reads_files) {
  if (local && !reads_files) {
    RunThere("SET LOCAL ROLE " READER, false);
  }
  RunThere(sql, true);
  if (local && !reads_files) {
    RunThere("RESET ROLE", false);
  }
}

static void DropPublication(char* name) {
  ListCell* lc;

  foreach (lc, added) {
    if (strcmp(lfirst(lc), name) == 0) {
      added = foreach_delete_current(added, lc);
      return;
    }
  }
  dropped = lappend(dropped, name);
}

static void Take(char step, char* text) {
  const MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

  text = pstrdup(text);
  if (step == 'e') {
    ereport(ERROR, errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("%s needs a primary key for its inverted index", text),
            errhint("The primary key must also be the REPLICA IDENTITY of the "
                    "table, as it is by default."));
  } else if (step == 'a') {
    added = lappend(added, text);
  } else if (step == 'd') {
    DropPublication(text);
  }
  MemoryContextSwitchTo(old);
  if (step == 'a' || !OidIsValid(get_foreign_server_oid(NAME, true))) {
    return;
  }
  if (step == 'q' || step == 'r') {
    CreateDictionary(text, step == 'q');
  } else if (step == 's') {
    RunThere("SELECT 1", false);
    RunThere(psprintf("CREATE SCHEMA %s%s", text,
                      local ? " AUTHORIZATION " READER : ""),
             false);
  } else {
    RunThere(step == 'd' ? "SELECT 1" : text, false);
  }
}

static bool waits;

PGDLLEXPORT PG_FUNCTION_INFO_V1(pg_serenedb_definition);

Datum pg_serenedb_definition(PG_FUNCTION_ARGS) {
  const Oid table = IndexGetRelation(PG_GETARG_OID(0), true);
  Datum definition = 0;
  bool exists;

  if (!OidIsValid(table)) {
    PG_RETURN_NULL();
  }
  if (waits) {
    LockRelationOid(table, AccessShareLock);
  } else if (!ConditionalLockRelationOid(table, AccessShareLock)) {
    PG_RETURN_NULL();
  }
  exists = SearchSysCacheExists1(INDEXRELID, PG_GETARG_DATUM(0));
  if (exists) {
    definition = DirectFunctionCall1(pg_get_indexdef, PG_GETARG_DATUM(0));
  }
  UnlockRelationOid(table, AccessShareLock);
  if (!exists) {
    PG_RETURN_NULL();
  }
  PG_RETURN_DATUM(definition);
}

static void FindSteps(Oid renamed, const char* copies) {
  SPI_execute(
    psprintf(
      "SELECT * FROM pg_catalog.pg_serenedb_steps(%u, %s)", renamed,
      copies ? psprintf("string_to_array(%s, ',')", quote_literal_cstr(copies))
             : "NULL"),
    false, 0);
}

static char* Ask(const char* question) {
  char* answer = NULL;
  const char* why;

  RunThere("SELECT 1", false);
  why = Run(remote, question, &answer);
  if (why) {
    ereport(ERROR, errcode(ERRCODE_FDW_ERROR),
            errmsg("SereneDB can't list its copies: %s", why));
  }
  return answer;
}

static void SyncExcept(Oid renamed, bool repairs, const char* broken) {
  char* copies = NULL;
  SPITupleTable* steps;
  uint64 count;
  Caller caller;

  waits = repairs;
  if (repairs) {
    copies = Ask(psprintf(
      "SELECT string_agg(CASE WHEN description LIKE 'failed %%' THEN "
      "split_part(description, ' ', 3) ELSE description END, ',') FROM "
      "pg_catalog.pg_description WHERE objsubid = 0 AND (description LIKE "
      "'serenedb\\_%%' OR description LIKE 'failed %%' AND "
      "split_part(description, ' ', 2)::bigint > extract(epoch FROM "
      "pg_catalog.now()) - %d) AND description <> ALL (string_to_array(%s, "
      "','))",
      kRepairSeconds, quote_literal_cstr(broken)));
  }
  caller = BecomeSuperuser();
  SPI_connect();
  FindSteps(renamed, copies);
  if (SPI_processed && IsSubTransaction()) {
    ereport(ERROR, errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("an inverted index can't change after a savepoint"));
  }
  steps = SPI_tuptable;
  count = SPI_processed;
  for (uint64 i = 0; i != count; ++i) {
    const char step = *SPI_getvalue(steps->vals[i], steps->tupdesc, 1);
    char* text = SPI_getvalue(steps->vals[i], steps->tupdesc, 2);

    if (step == 'h') {
      SPI_execute(text, false, 0);
      continue;
    }
    BecomeCaller(&caller);
    Take(step, text);
    caller = BecomeSuperuser();
  }
  SPI_finish();
  BecomeCaller(&caller);
}

void Sync(Oid renamed, bool repairs) { SyncExcept(renamed, repairs, ""); }

bool AlwaysFits(Oid type) {
  switch (getBaseType(type)) {
    case BOOLOID:
    case INT2OID:
    case INT4OID:
    case INT8OID:
    case FLOAT4OID:
    case FLOAT8OID:
    case TEXTOID:
    case VARCHAROID:
    case BYTEAOID:
    case DATEOID:
    case TIMEOID:
    case UUIDOID:
      return true;
    default:
      return false;
  }
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(pg_serenedb_always_fits);

Datum pg_serenedb_always_fits(PG_FUNCTION_ARGS) {
  PG_RETURN_BOOL(AlwaysFits(PG_GETARG_OID(0)));
}

bool IsCopiedAsText(const char* publication) {
  const Oid oid = get_publication_oid(publication, true);
  const char* script =
    OidIsValid(oid) ? GetComment(oid, PublicationRelationId, 0) : NULL;
  const char* end = script ? strrchr(script, '\n') : NULL;

  if (!end || strncmp(end, "\n-- ", 4) != 0) {
    return false;
  }
  end += 4;
  return strncmp(end + strspn(end, "0123456789"), " as text", 8) == 0;
}

static char* ReadHere(const char* sql) {
  const MemoryContext context = CurrentMemoryContext;
  char* value = NULL;

  SPI_connect();
  SPI_execute(sql, false, 0);
  if (SPI_processed) {
    value = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
    value = value ? MemoryContextStrdup(context, value) : NULL;
  }
  SPI_finish();
  return value;
}

static char* ReadAsSuperuser(const char* sql) {
  char* value;
  Caller caller;

  caller = BecomeSuperuser();
  value = ReadHere(sql);
  BecomeCaller(&caller);
  return value;
}

static bool CopyAsText(const char* publication) {
  if (!OidIsValid(get_publication_oid(publication, true)) ||
      IsCopiedAsText(publication)) {
    return false;
  }
  ReadAsSuperuser(ReadAsSuperuser(psprintf(
    "SELECT pg_catalog.format('COMMENT ON PUBLICATION %%I IS %%L', pubname, "
    "pg_catalog.regexp_replace(pg_catalog.obj_description(oid, "
    "'pg_publication'), E'\\n-- ([0-9]+)([^\\n]*)$', E'\\n-- \\\\1 as "
    "text\\\\2')) FROM pg_catalog.pg_publication WHERE pubname = %s",
    quote_literal_cstr(publication))));
  CommandCounterIncrement();
  return true;
}

static char* SlotName(void) {
  const ForeignServer* server = GetForeignServerByName(NAME, false);

  return IsLocal(server)
           ? LocalName(server)
           : Ask(
               "SELECT subslotname FROM pg_catalog.pg_subscription WHERE "
               "subname = '" NAME "'");
}

static char* ChangedCopies(void) {
  const char* read = Ask(
    "SELECT string_agg(quote_ident(name), ',') FROM (SELECT "
    "unnest(subpublications) AS name FROM pg_catalog.pg_subscription WHERE "
    "subname = '" NAME "') s");

  return ReadAsSuperuser(psprintf(
    "SELECT string_agg(DISTINCT p.pubname, ',') FROM "
    "pg_catalog.pg_logical_slot_peek_binary_changes(%s, NULL, %d, "
    "'proto_version', '1', 'publication_names', %s) c JOIN "
    "pg_catalog.pg_publication p ON p.pubname ~ ('^serenedb_' || ('x' || "
    "encode(substring(c.data FROM 2 FOR 4), 'hex'))::bit(32)::bigint || "
    "'_[0-9]+$') WHERE get_byte(c.data, 0) = ascii('R')",
    quote_literal_cstr(SlotName()), kPeekedChanges, quote_literal_cstr(read)));
}

static void SetAside(const char* publications) {
  const char* names = psprintf("ANY (string_to_array(%s, ','))",
                               quote_literal_cstr(publications));
  const MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);
  char* list = pstrdup(publications);

  for (char* name = strtok(list, ","); name; name = strtok(NULL, ",")) {
    dropped = lappend(dropped, name);
  }
  MemoryContextSwitchTo(old);
  RunThere(
    Ask(psprintf(
      "SELECT string_agg(pg_catalog.format('COMMENT ON TABLE %%s IS %%L', "
      "objoid::pg_catalog.regclass, 'failed ' || extract(epoch FROM "
      "pg_catalog.now())::bigint || ' ' || description), '; ') FROM "
      "pg_catalog.pg_description WHERE objsubid = 0 AND description = %s",
      names)),
    false);
}

static void CopyOtherwise(char* publications) {
  StringInfoData as_text;
  char* list = pstrdup(publications);

  initStringInfo(&as_text);
  for (char* name = strtok(list, ","); name; name = strtok(NULL, ",")) {
    if (CopyAsText(name)) {
      appendStringInfo(&as_text, "%s%s", as_text.len ? "," : "", name);
    }
  }
  if (as_text.len) {
    SyncExcept(InvalidOid, true, as_text.data);
  } else {
    SetAside(publications);
  }
}

bool Repair(void) {
  static int64 changes_failed = -1, copies_failed;
  static int failures;
  const char* counts = Ask(
    "SELECT apply_error_count || ' ' || sync_error_count FROM "
    "pg_catalog.pg_stat_subscription_stats WHERE subname = '" NAME "'");
  const bool is_first = changes_failed < 0;
  long long changes, copies;
  char* unfilled;
  char* broken = NULL;

  if (!counts || sscanf(counts, "%lld %lld", &changes, &copies) != 2) {
    return true;
  }
  unfilled = Ask(
    "SELECT string_agg(d.description, ',') FROM "
    "pg_catalog.pg_subscription_rel r JOIN pg_catalog.pg_description d ON "
    "d.objoid = r.srrelid AND d.objsubid = 0 AND d.description LIKE "
    "'serenedb\\_%' WHERE r.srsubstate = 'i'");
  if (!unfilled) {
    failures = 0;
  } else if (!is_first && copies > copies_failed) {
    ++failures;
  }
  if (!is_first && changes > changes_failed) {
    broken = ChangedCopies();
  }
  if (!broken && failures >= kFailures) {
    CopyOtherwise(unfilled);
    failures = 0;
  } else {
    SyncExcept(InvalidOid, true, broken ? broken : "");
  }
  changes_failed = changes;
  copies_failed = copies;
  return !unfilled;
}

bool NeedsSlot(void) {
  const bool is_local = IsLocal(GetForeignServerByName(NAME, false));
  const char* name = SlotName();
  char* status;

  if (!name) {
    return false;
  }
  if (!is_local) {
    SetConfigOption("pg_serenedb.slot_name", name, PGC_USERSET, PGC_S_OVERRIDE);
  }
  status = ReadHere(
    psprintf("SELECT COALESCE(wal_status, 'lost') FROM "
             "pg_catalog.pg_replication_slots WHERE slot_name = %s AND "
             "database = pg_catalog.current_database()",
             quote_literal_cstr(name)));
  return status ? strcmp(status, "lost") == 0 : is_local;
}

void ForgetCopies(void) {
  char* forget = Ask(
    "SELECT string_agg(pg_catalog.format('COMMENT ON TABLE %s IS NULL', "
    "objoid::pg_catalog.regclass), '; ') FROM pg_catalog.pg_description WHERE "
    "description LIKE 'serenedb\\_%' AND objsubid = 0");

  if (forget) {
    RunThere(forget, false);
  }
}

void RenewSlot(void) {
  const char* name = SlotName();

  if (SearchNamedReplicationSlot(name, true)) {
    ReplicationSlotDrop(name, true);
  }
  ReadAsSuperuser(
    psprintf("SELECT pg_catalog.pg_create_logical_replication_slot(%s, "
             "'pgoutput')",
             quote_literal_cstr(name)));
}

static bool IsStarting(void) {
  const ForeignServer* server = GetForeignServerByName(NAME, true);
  HeapTuple tuple;
  bool starting;

  if (!server || !IsLocal(server)) {
    return false;
  }
  tuple = SearchSysCache1(FOREIGNSERVEROID, ObjectIdGetDatum(server->serverid));
  starting =
    TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tuple->t_data));
  ReleaseSysCache(tuple);
  return starting;
}

static bool HasInvertedIndex(const RangeVar* name) {
  const Oid method = get_index_am_oid("inverted", false);
  Relation table = table_openrv(name, AccessShareLock);
  bool found = false;
  ListCell* lc;

  foreach (lc, RelationGetIndexList(table)) {
    Relation index = index_open(lfirst_oid(lc), AccessShareLock);

    found |= index->rd_rel->relam == method;
    index_close(index, AccessShareLock);
  }
  table_close(table, AccessShareLock);
  return found;
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(pg_serenedb_sync);

Datum pg_serenedb_sync(PG_FUNCTION_ARGS) {
  if (!CALLED_AS_EVENT_TRIGGER(fcinfo)) {
    ereport(ERROR, errcode(ERRCODE_E_R_I_E_EVENT_TRIGGER_PROTOCOL_VIOLATED),
            errmsg("pg_serenedb_sync can only be called as an event trigger"));
  }
  if (!IsBinaryUpgrade && !IsStarting()) {
    const Node* stmt = ((EventTriggerData*)fcinfo->context)->parsetree;

    if (IsA(stmt, CreateStmt) &&
        !HasInvertedIndex(((CreateStmt*)stmt)->relation)) {
      PG_RETURN_NULL();
    }
    Sync(IsA(stmt, AlterEnumStmt) && ((AlterEnumStmt*)stmt)->oldVal
           ? typenameTypeId(
               NULL, makeTypeNameFromNameList(((AlterEnumStmt*)stmt)->typeName))
           : InvalidOid,
         false);
  }
  PG_RETURN_NULL();
}

static void Disconnect(void) {
  Close(remote);
  remote = NULL;
  added = dropped = NIL;
}

static const char* Subscribe(const char* name, bool committed) {
  const TimestampTz deadline =
    TimestampTzPlusMilliseconds(GetCurrentTimestamp(), kStartSeconds * 1000);
  const char* literal = quote_literal_cstr(name);
  const char* why = NULL;
  char* change;

  for (;;) {
    const char* error = Run(
      remote,
      psprintf("SELECT CASE WHEN has_copy THEN 'ADD' ELSE 'DROP' END FROM "
               "(SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_description WHERE "
               "description = %s) AS has_copy, EXISTS (SELECT 1 FROM "
               "pg_catalog.pg_subscription WHERE subname = '" NAME
               "' AND %s = ANY (subpublications)) AS is_read) t WHERE "
               "has_copy <> is_read",
               literal, literal),
      &change);

    if (error || !change || GetCurrentTimestamp() >= deadline) {
      return error ? error : change ? why : NULL;
    }
    why = Run(remote,
              psprintf("ALTER SUBSCRIPTION " NAME " %s PUBLICATION %s%s",
                       change, quote_identifier(name),
                       committed ? "" : " WITH (refresh = false)"),
              NULL);
    if (why) {
      Pause(20);
    }
  }
}

static void Finish(XactEvent event, void* arg) {
  const char* why;
  ListCell* lc;

  if (event == XACT_EVENT_ABORT || (event == XACT_EVENT_COMMIT && !remote)) {
    added = dropped = NIL;
  }
  if (!remote) {
    return;
  }
  if (event == XACT_EVENT_PRE_PREPARE) {
    ereport(ERROR, errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("a transaction that changes an inverted index can't be "
                   "prepared"));
  } else if (event == XACT_EVENT_PRE_COMMIT) {
    why = Run(remote, "COMMIT", NULL);
    foreach (lc, dropped) {
      why = why ? why : Subscribe(lfirst(lc), false);
    }
    if (why) {
      ereport(ERROR, errcode(ERRCODE_FDW_ERROR),
              errmsg("SereneDB can't build the index: %s", why));
    }
  } else if (event == XACT_EVENT_ABORT) {
    Disconnect();
  }
}

static const char* RefreshSubscription(void) {
  const char* why;

  for (int i = 0; i != 50; ++i) {
    why = Run(remote, "ALTER SUBSCRIPTION " NAME " REFRESH PUBLICATION", NULL);
    if (!why) {
      break;
    }
    Pause(20);
  }
  return why;
}

static void FillIndexes(void) {
  const char* why = dropped ? RefreshSubscription() : NULL;
  ListCell* lc;

  if (!why && added) {
    why = WaitForSlot(slot, XactLastCommitEnd, local);
  }
  foreach (lc, added) {
    why = why ? why : Subscribe(lfirst(lc), true);
  }
  if (why && added) {
    ereport(WARNING, errmsg("SereneDB doesn't fill the index: %s", why),
            errhint("Then drop the index and create it again."));
  }
}

static void Refresh(ResourceReleasePhase phase, bool committed, bool top,
                    void* arg) {
  const MemoryContext context = CurrentMemoryContext;
  const ResourceOwner owner = CurrentResourceOwner;
  const uint32 holdoff = InterruptHoldoffCount;

  if (!remote || !committed || !top || phase != RESOURCE_RELEASE_AFTER_LOCKS) {
    return;
  }
  CurrentResourceOwner = NULL;
  PG_TRY();
  {
    FillIndexes();
  }
  PG_CATCH();
  {
    ErrorData* error;

    MemoryContextSwitchTo(context);
    error = CopyErrorData();
    FlushErrorState();
    InterruptHoldoffCount = holdoff;
    ereport(WARNING,
            errmsg("SereneDB doesn't fill the index: %s", error->message));
  }
  PG_END_TRY();
  CurrentResourceOwner = owner;
  Disconnect();
}

void InitSync(void) {
  RegisterXactCallback(Finish, NULL);
  RegisterResourceReleaseCallback(Refresh, NULL);
}
