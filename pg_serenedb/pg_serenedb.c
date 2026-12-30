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

#include "pg_serenedb.h"

#include <float.h>

#include "access/htup_details.h"
#include "access/sysattr.h"
#include "access/table.h"
#include "access/transam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "catalog/namespace.h"
#include "catalog/partition.h"
#include "catalog/pg_class.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_publication.h"
#include "catalog/pg_publication_rel.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/event_trigger.h"
#include "commands/explain.h"
#include "executor/executor.h"
#include "lib/ilist.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/cost.h"
#include "optimizer/optimizer.h"
#include "optimizer/planmain.h"
#include "optimizer/planner.h"
#include "optimizer/tlist.h"
#include "parser/analyze.h"
#include "parser/parse_coerce.h"
#include "parser/parse_func.h"
#include "parser/parser.h"
#include "parser/parsetree.h"
#include "pgtime.h"
#include "replication/slot.h"
#include "rewrite/rewriteManip.h"
#include "storage/fd.h"
#include "storage/latch.h"
#include "storage/lmgr.h"
#include "storage/proc.h"
#include "storage/spin.h"
#include "tcop/tcopprot.h"
#include "utils/array.h"
#include "utils/backend_status.h"
#include "utils/builtins.h"
#include "utils/bytea.h"
#include "utils/float.h"
#include "utils/fmgroids.h"
#include "utils/formatting.h"
#include "utils/guc.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/pg_lsn.h"
#include "utils/regproc.h"
#include "utils/resowner.h"
#include "utils/ruleutils.h"
#include "utils/syscache.h"
#include "utils/varlena.h"
#include "utils/wait_event.h"
#if PG_VERSION_NUM >= 160000
#include "parser/parse_relation.h"
#endif
#if PG_VERSION_NUM >= 180000
#include "commands/explain_format.h"
#endif

#include "inverted.h"
#include "same_functions.h"

PG_MODULE_MAGIC;

static bool enabled = true;
static double min_cost = 10000;
static int max_wait = 200;
char* slot_name;

static planner_hook_type next_planner;

static Node* CreateChoice(CustomScan* scan);
static Node* CreateRows(CustomScan* scan);

static const CustomScanMethods kChoiceMethods = {
  .CustomName = "SereneDB",
  .CreateCustomScanState = CreateChoice,
};
static const CustomScanMethods kRowsMethods = {
  .CustomName = "SereneDB Rows",
  .CreateCustomScanState = CreateRows,
};

enum {
  kFixedOffset = 1,
  kDefaultFormats = 2,
};

enum {
  kConnectSeconds = 2,
};

typedef struct Remote {
  Oid server;
  ParamListInfo params;
  Query* query;
  Searches found;
  bool own_tables;
  bool words;
  bool exact;
  bool sorted;
  bool needs_values;
  int needed;
  List* copies;
  List* columns;
  List* targets;
  List* values;
  List* sort;
  List* names;
  Node* offset;
  Node* count;
  char* text;
  const char* why;
} Remote;

typedef struct Connection {
  dlist_node node;
  PGconn* pg;
  char* info;
} Connection;

typedef struct Rows {
  CustomScanState css;
  MemoryContextCallback cleanup;
  Connection* connection;
  const char* slot;
  bool may_start;
  bool is_broken;
  PGresult* result;
  Oid* types;
  const char** values;
  FmgrInfo* input;
  Oid* input_type;
  bool* is_vector;
  bool done;
  const char* why;
  int sqlstate;
} Rows;

typedef struct Choice {
  CustomScanState css;
  PlanState* remote;
  Rows* rows;
  int eflags;
  bool started;
} Choice;

static dlist_head idle = DLIST_STATIC_INIT(idle);

static bool Stays(Remote* remote, const char* why) {
  remote->why = why;
  return true;
}

static bool IsRequired(const Remote* remote) {
  return remote->own_tables || remote->found.words;
}

static const char* Try(void (*step)(void*), void* arg) {
  MemoryContext context = CurrentMemoryContext;
  ResourceOwner owner = CurrentResourceOwner;
  const char* volatile why = NULL;

  BeginInternalSubTransaction(NULL);
  MemoryContextSwitchTo(context);
  PG_TRY();
  {
    step(arg);
    ReleaseCurrentSubTransaction();
  }
  PG_CATCH();
  {
    ErrorData* error;

    MemoryContextSwitchTo(context);
    error = CopyErrorData();
    FlushErrorState();
    RollbackAndReleaseCurrentSubTransaction();
    if (error->sqlerrcode == ERRCODE_QUERY_CANCELED) {
      ReThrowError(error);
    }
    why = error->message;
  }
  PG_END_TRY();
  MemoryContextSwitchTo(context);
  CurrentResourceOwner = owner;
  return why;
}

#if PG_VERSION_NUM >= 190000
#define GetRelationPublications GetRelationIncludedPublications
#endif

static char* PublicationOf(Oid relid) {
  const char* prefix = psprintf(NAME "_%u_", relid);
  ListCell* lc;

  foreach (lc, GetRelationPublications(relid)) {
    char* name = get_publication_name(lfirst_oid(lc), false);

    if (strncmp(name, prefix, strlen(prefix)) == 0) {
      return name;
    }
  }
  return NULL;
}

static const char* NotIndexed(Oid relid, Bitmapset* read, Oid parent) {
  const char* name = PublicationOf(relid);
  HeapTuple member;
  Bitmapset* columns;
  bool null, as_text;
  int i = -1;

  if (!name) {
    return psprintf("table %s has no inverted index", get_rel_name(relid));
  }
  member = SearchSysCache2(PUBLICATIONRELMAP, ObjectIdGetDatum(relid),
                           ObjectIdGetDatum(get_publication_oid(name, false)));
  columns = pub_collist_to_bitmapset(
    NULL,
    SysCacheGetAttr(PUBLICATIONRELMAP, member, Anum_pg_publication_rel_prattrs,
                    &null),
    NULL);
  ReleaseSysCache(member);
  as_text = IsCopiedAsText(name);
  while ((i = bms_next_member(read, i)) >= 0) {
    const AttrNumber column = i + FirstLowInvalidHeapAttributeNumber;
    const char* column_name;

    if (column <= 0) {
      if (column != TableOidAttributeNumber) {
        return "it reads whole rows or system columns";
      }
      continue;
    }
    column_name = get_attname(parent, column, false);
    if (!bms_is_member(get_attnum(relid, column_name), columns)) {
      return psprintf("column %s is in no inverted index of table %s",
                      column_name, get_rel_name(relid));
    }
    if (as_text && !AlwaysFits(get_atttype(parent, column))) {
      return psprintf(
        "column %s of table %s may hold values that SereneDB "
        "can't store",
        column_name, get_rel_name(relid));
    }
  }
  return NULL;
}

static Bitmapset* ColumnsRead(Query* query, RangeTblEntry* rte) {
#if PG_VERSION_NUM >= 160000
  return rte->perminfoindex
           ? getRTEPermissionInfo(query->rteperminfos, rte)->selectedCols
           : NULL;
#else
  return rte->selectedCols;
#endif
}

static bool NoteTables(Node* node, Remote* remote) {
  Query* query = (Query*)node;
  const char* why;
  ListCell* lc;
  ListCell* lc2;

  if (!node) {
    return false;
  }
  if (!IsA(node, Query)) {
    return expression_tree_walker(node, NoteTables, remote);
  }
  foreach (lc, query->rtable) {
    RangeTblEntry* rte = lfirst_node(RangeTblEntry, lc);

    if (rte->rtekind != RTE_RELATION || rte->relkind == RELKIND_VIEW) {
      continue;
    }
    if (rte->relkind == RELKIND_FOREIGN_TABLE &&
        GetForeignTable(rte->relid)->serverid == remote->server) {
      remote->own_tables = true;
    } else if (remote->why) {
      continue;
    } else if (!SearchSysCacheExists1(EVENTTRIGGERNAME,
                                      CStringGetDatum(SYNC))) {
      Stays(remote, "extension pg_serenedb isn't in this database");
    } else if (rte->relkind == RELKIND_RELATION &&
               (why = NotIndexed(rte->relid, ColumnsRead(query, rte),
                                 rte->relid))) {
      Stays(remote, why);
    } else if (rte->relkind != RELKIND_RELATION &&
               rte->relkind != RELKIND_PARTITIONED_TABLE) {
      Stays(remote,
            psprintf("SereneDB can't have %s", get_rel_name(rte->relid)));
    } else if (rte->relkind == RELKIND_RELATION
                 ? rte->inh && has_subclass(rte->relid)
                 : !rte->inh) {
      Stays(remote,
            psprintf("table %s has child tables", get_rel_name(rte->relid)));
    } else if (rte->relkind == RELKIND_RELATION) {
      remote->copies = list_append_unique_oid(remote->copies, rte->relid);
    } else {
      foreach (lc2, find_all_inheritors(rte->relid, AccessShareLock, NULL)) {
        if (get_rel_relkind(lfirst_oid(lc2)) != RELKIND_PARTITIONED_TABLE) {
          remote->copies =
            list_append_unique_oid(remote->copies, lfirst_oid(lc2));
        }
      }
    }
  }
  return query_tree_walker(query, NoteTables, remote, QTW_IGNORE_JOINALIASES);
}

static bool IsKeptAsText(Oid type) {
  const Oid element = get_element_type(type);

  return type == BPCHAROID || element == BPCHAROID || type_is_enum(type) ||
         (OidIsValid(element) && type_is_enum(element));
}

const char* OptionOf(List* options, const char* name) {
  ListCell* lc;

  foreach (lc, options) {
    DefElem* option = lfirst_node(DefElem, lc);

    if (strcmp(option->defname, name) == 0) {
      return defGetString(option);
    }
  }
  return NULL;
}

static const char* FileOf(List* options) {
  const char* table = OptionOf(options, "table_name");

  return table && strchr(table, '/') && !OptionOf(options, "schema_name")
           ? table
           : NULL;
}

static void CastColumns(List* targets) {
  ListCell* lc;

  foreach (lc, targets) {
    TargetEntry* target = lfirst_node(TargetEntry, lc);
    int32 typmod = exprTypmod((Node*)target->expr);
    const Oid type =
      getBaseTypeAndTypmod(exprType((Node*)target->expr), &typmod);

    if (IsA(target->expr, Var) && (type != NUMERICOID || typmod >= 0)) {
      const bool is_text = IsKeptAsText(type) || type == VARCHAROID;
      const bool is_array = OidIsValid(get_element_type(type));

      target->expr = (Expr*)makeRelabelType(target->expr,
                                            !is_text   ? type
                                            : is_array ? TEXTARRAYOID
                                                       : TEXTOID,
                                            is_text ? -1 : typmod,
                                            exprCollation((Node*)target->expr),
                                            COERCE_EXPLICIT_CAST);
    }
  }
}

typedef struct Scores {
  int varno;
  int level;
  AttrNumber column;
  Oid type;
} Scores;

static bool ReadFromColumn(Node* node, void* context) {
  Scores* scores = context;

  if (!node) {
    return false;
  }
  if (IsA(node, Query)) {
    ++scores->level;
    query_tree_walker((Query*)node, ReadFromColumn, scores, 0);
    --scores->level;
    return false;
  }
  if (IsScore(node)) {
    Var* var = linitial(((FuncExpr*)node)->args);

    if (var->varno == scores->varno && var->varlevelsup == scores->level &&
        var->varattno == TableOidAttributeNumber) {
      var->varattno = var->varattnosyn = scores->column;
      var->vartype = scores->type;
    }
  }
  return expression_tree_walker(node, ReadFromColumn, scores);
}

static void AddTableOid(Query* query, int varno, Oid type) {
  Alias* names = rt_fetch(varno, query->rtable)->eref;
  Scores scores = {
    .varno = varno, .column = list_length(names->colnames) + 1, .type = type};

  names->colnames = lappend(names->colnames, makeString("tableoid"));
  query_tree_walker(query, ReadFromColumn, &scores, 0);
}

static bool SelectByName(Query* query, int varno, Remote* remote) {
  RangeTblEntry* rte = rt_fetch(varno, query->rtable);
  Relation table = table_open(rte->relid, NoLock);
  TupleDesc desc = RelationGetDescr(table);
  Bitmapset* read = ColumnsRead(query, rte);
  const bool renames = rte->alias && rte->alias->colnames;
  bool same = rte->relkind == RELKIND_RELATION && !renames;
  StringInfoData columns, sql;
  ListCell* lc;

  initStringInfo(&columns);
  initStringInfo(&sql);
  for (int i = 0; i < desc->natts; ++i) {
    Form_pg_attribute column = TupleDescAttr(desc, i);
    const char* name = quote_identifier(NameStr(column->attname));

    if (column->attisdropped) {
      same = false;
      lfirst(list_nth_cell(rte->eref->colnames, i)) =
        makeString(pstrdup(NameStr(column->attname)));
    }
    appendStringInfo(
      &columns, "%s%s AS %s", i ? ", " : "",
      bms_is_member(i + 1 - FirstLowInvalidHeapAttributeNumber, read) ? name
                                                                      : "NULL",
      name);
  }
  table_close(table, NoLock);
  if (same) {
    return false;
  }
  if (bms_is_member(
        TableOidAttributeNumber - FirstLowInvalidHeapAttributeNumber, read)) {
    const bool is_score = rte->relkind == RELKIND_PARTITIONED_TABLE;

    appendStringInfo(&columns, ", %s AS tableoid",
                     is_score ? "pg_catalog.bm25(tableoid)" : "tableoid");
    AddTableOid(query, varno, is_score ? FLOAT4OID : OIDOID);
  }
  if (renames) {
    rte->alias->colnames = rte->eref->colnames;
  }
  foreach (lc, find_all_inheritors(rte->relid, AccessShareLock, NULL)) {
    const Oid relid = lfirst_oid(lc);
    const char relkind = get_rel_relkind(relid);
    char* name = quote_qualified_identifier(
      get_namespace_name(get_rel_namespace(relid)), get_rel_name(relid));

    if (relkind == RELKIND_PARTITIONED_TABLE) {
      continue;
    }
    if (rte->relkind != RELKIND_FOREIGN_TABLE) {
      const char* why = NotIndexed(relid, read, rte->relid);

      if (why) {
        return Stays(remote, why);
      }
      remote->copies = list_append_unique_oid(remote->copies, relid);
    }
    appendStringInfo(&sql, "%sSELECT %s FROM %s", sql.len ? " UNION ALL " : "",
                     columns.data, name);
  }
  if (!sql.len) {
    return Stays(
      remote, psprintf("table %s has no partitions", get_rel_name(rte->relid)));
  }
  rte->rtekind = RTE_SUBQUERY;
  rte->subquery = parse_analyze_fixedparams(
    linitial_node(RawStmt, raw_parser(sql.data, RAW_PARSE_DEFAULT)), sql.data,
    NULL, 0, NULL);
  if (rte->relkind == RELKIND_FOREIGN_TABLE &&
      FileOf(GetForeignTable(rte->relid)->options)) {
    CastColumns(rte->subquery->targetList);
  }
  rte->relid = InvalidOid;
  rte->relkind = '\0';
  rte->rellockmode = NoLock;
  rte->inh = false;
#if PG_VERSION_NUM >= 160000
  rte->perminfoindex = 0;
#endif
  return false;
}

static bool SelectsByName(Node* node, Remote* remote) {
  Query* query = (Query*)node;
  ListCell* lc;

  if (!node) {
    return false;
  }
  if (!IsA(node, Query)) {
    return expression_tree_walker(node, SelectsByName, remote);
  }
  if (query_tree_walker(query, SelectsByName, remote, QTW_IGNORE_JOINALIASES)) {
    return true;
  }
  foreach (lc, query->rtable) {
    RangeTblEntry* rte = lfirst_node(RangeTblEntry, lc);

    if (rte->rtekind == RTE_RELATION && rte->relkind != RELKIND_VIEW &&
        SelectByName(query, foreach_current_index(lc) + 1, remote)) {
      return true;
    }
  }
  return false;
}

static bool IsKnownType(Oid type, int32 typmod) {
  Oid inner;

  switch (type) {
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
    case TIMESTAMPOID:
    case TIMESTAMPTZOID:
    case INTERVALOID:
    case UUIDOID:
    case JSONOID:
    case JSONBOID:
      return true;
    case NUMERICOID: {
      const int precision = ((typmod - VARHDRSZ) >> 16) & 0xffff;
      const int scale = (((typmod - VARHDRSZ) & 0x7ff) ^ 1024) - 1024;

      return typmod >= VARHDRSZ &&
             Max(precision - scale, 0) + Max(scale, 0) <= 38;
    }
    default:
      break;
  }
  inner = get_element_type(type);
  if (OidIsValid(inner)) {
    return IsKnownType(inner, typmod);
  }
  inner = getBaseTypeAndTypmod(type, &typmod);
  return inner != type ? IsKnownType(inner, typmod) : type_is_enum(type);
}

static bool SortsByBytes(Oid collation) {
  static const char* const kSorted[] = {
    " ", "!", "-", "0",        "A-C",      "AB",           "B",
    "_", "a", "z", "\xc3\xa9", "\xce\xa9", "\xe4\xb8\xad", "\xf0\x9f\x99\x82"};

  for (int i = 1; i < lengthof(kSorted); ++i) {
    if (varstr_cmp(kSorted[i - 1], strlen(kSorted[i - 1]), kSorted[i],
                   strlen(kSorted[i]), collation) >= 0) {
      return false;
    }
  }
  return true;
}

static bool SortsAlike(Oid type, Oid collation) {
  switch (type) {
    case BOOLOID:
    case INT2OID:
    case INT4OID:
    case INT8OID:
    case FLOAT4OID:
    case FLOAT8OID:
    case NUMERICOID:
    case BYTEAOID:
    case DATEOID:
    case TIMEOID:
    case TIMESTAMPOID:
    case TIMESTAMPTZOID:
    case INTERVALOID:
    case UUIDOID:
      return true;
    case TEXTOID:
    case VARCHAROID:
    case BPCHAROID:
      return SortsByBytes(collation);
    default:
      return false;
  }
}

static bool SortDiffers(List* clauses, List* targets, Remote* remote) {
  ListCell* lc;

  foreach (lc, clauses) {
    Node* key =
      get_sortgroupclause_expr(lfirst_node(SortGroupClause, lc), targets);

    if (remote->exact && !SortsAlike(exprType(key), exprCollation(key))) {
      return Stays(remote, psprintf("type %s sorts differently",
                                    format_type_be(exprType(key))));
    }
  }
  return false;
}

static bool LowersAlike(Oid collation) {
  static const char kLetters[] = "I \xc4\xb0 \xc3\x89 \xce\x9f\xce\xa3 A";

  return strcmp(str_tolower(kLetters, strlen(kLetters), collation),
                "i i \xc3\xa9 \xce\xbf\xcf\x83 a") == 0 ||
         strcmp(str_tolower(kLetters, strlen(kLetters), collation),
                "i \xc4\xb0 \xc3\xa9 \xce\xbf\xcf\x83 a") == 0;
}

static bool IsExpression(Node* node) {
  switch (nodeTag(node)) {
    case T_Var:
    case T_Const:
    case T_Param:
    case T_Aggref:
    case T_GroupingFunc:
    case T_WindowFunc:
    case T_FuncExpr:
    case T_OpExpr:
    case T_DistinctExpr:
    case T_NullIfExpr:
    case T_ScalarArrayOpExpr:
    case T_BoolExpr:
    case T_SubLink:
    case T_RelabelType:
    case T_CoerceViaIO:
    case T_ArrayCoerceExpr:
    case T_CaseExpr:
    case T_CoalesceExpr:
    case T_MinMaxExpr:
    case T_SQLValueFunction:
    case T_NullTest:
    case T_BooleanTest:
    case T_CoerceToDomain:
      return true;
    default:
      return false;
  }
}

static bool ReadsRows(Node* node, void* context) {
  if (!node) {
    return false;
  }
  switch (nodeTag(node)) {
    case T_Var:
    case T_Aggref:
    case T_GroupingFunc:
    case T_WindowFunc:
    case T_SubLink:
    case T_CaseTestExpr:
    case T_CoerceToDomainValue:
      return true;
    case T_Param:
      return ((Param*)node)->paramkind != PARAM_EXTERN;
    case T_FuncExpr:
      if (((FuncExpr*)node)->funcretset) {
        return true;
      }
      break;
    case T_ArrayCoerceExpr:
      return ReadsRows((Node*)((ArrayCoerceExpr*)node)->arg, context);
    default:
      break;
  }
  return expression_tree_walker(node, ReadsRows, context);
}

static bool IsValue(Node* node) {
  return IsExpression(node) && !ReadsRows(node, NULL);
}

static const Const* ConstantAt(List* args, int n) {
  const Const* value = list_nth(args, n);

  return IsA(value, Const) && !value->constisnull ? value : NULL;
}

static bool HasUnit(List* args, const char* const* units) {
  const Const* unit = ConstantAt(args, 0);

  for (; unit && *units; ++units) {
    if (pg_strcasecmp(TextDatumGetCString(unit->constvalue), *units) == 0) {
      return true;
    }
  }
  return false;
}

static bool HasPattern(List* args, const char* const* patterns) {
  const Const* format = ConstantAt(args, 1);
  char* upper;

  if (!format) {
    return true;
  }
  upper = TextDatumGetCString(format->constvalue);
  upper = asc_toupper(upper, strlen(upper));
  for (; *patterns; ++patterns) {
    if (strstr(upper, *patterns)) {
      return true;
    }
  }
  return false;
}

static bool HasRegion(List* args, int n) {
  const Const* value = ConstantAt(args, n);
  const char* zone = value ? TextDatumGetCString(value->constvalue) : "";

  return strchr(zone, '/') || pg_strcasecmp(zone, "UTC") == 0 ||
         pg_strcasecmp(zone, "GMT") == 0;
}

static int SessionSettings(void) {
  int settings = 0;
  long offset;

  if (pg_get_timezone_offset(session_timezone, &offset)) {
    settings |= kFixedOffset;
  }
  if (DateStyle == USE_ISO_DATES && IntervalStyle == INTSTYLE_POSTGRES &&
      bytea_output == BYTEA_OUTPUT_HEX && extra_float_digits > 0) {
    settings |= kDefaultFormats;
  }
  return settings;
}

static bool Lacks(int setting, Remote* remote) {
  if (setting & ~SessionSettings()) {
    return true;
  }
  remote->needed |= setting;
  return false;
}

static bool StepDiffers(List* args, int n, Remote* remote) {
  const Const* value = ConstantAt(args, n);
  const Interval* step = value ? DatumGetIntervalP(value->constvalue) : NULL;

  return !step || !!step->month + !!step->day + !!step->time > 1 ||
         ((step->month || step->day) && Lacks(kFixedOffset, remote));
}

static bool CastDiffers(Oid from, Oid to, Remote* remote) {
  switch (to) {
    case TEXTOID:
    case VARCHAROID:
      switch (from) {
        case TEXTOID:
        case VARCHAROID:
          return false;
        case NUMERICOID:
        case JSONBOID:
        case BPCHAROID:
          return true;
        case FLOAT4OID:
        case FLOAT8OID:
        case BYTEAOID:
        case DATEOID:
        case TIMESTAMPOID:
        case TIMESTAMPTZOID:
        case INTERVALOID:
          return Lacks(kDefaultFormats, remote);
        default:
          return OidIsValid(get_element_type(from)) || !IsKnownType(from, -1);
      }
    case INT2OID:
    case INT4OID:
    case INT8OID:
    case FLOAT8OID:
    case UUIDOID:
      return from != TEXTOID && from != VARCHAROID;
    default:
      return true;
  }
}

static bool FunctionDiffers(Oid function, Node* call, List* args,
                            Remote* remote) {
  static const char* const kTruncated[] = {
    "microseconds", "milliseconds", "second",  "minute", "hour", "day",
    "week",         "month",        "quarter", "year",   NULL};
  static const char* const kExtracted[] = {
    "epoch", "minute", "hour",    "day",  "dow",     "isodow", "doy",
    "week",  "month",  "quarter", "year", "isoyear", NULL};
  static const char* const kIntervals[] = {"epoch", "minute", "hour", "day",
                                           "month", "year",   NULL};
  static const char* const kLocalTimes[] = {"TM", "TZ", NULL};
  static const char* const kLocalNumbers[] = {"D", "G", "L", "S", NULL};
  const Oid collation = exprInputCollation(call);
  ListCell* lc;

  if (!bsearch(&function, same_functions, lengthof(same_functions), sizeof(Oid),
               oid_cmp)) {
    return true;
  }
  if (OidIsValid(collation) && !get_collation_isdeterministic(collation)) {
    return true;
  }
  switch (function) {
    case F_TEXT_LT:
    case F_TEXT_LE:
    case F_TEXT_GT:
    case F_TEXT_GE:
    case F_MIN_TEXT:
    case F_MAX_TEXT:
      return !SortsByBytes(collation);
    case F_LOWER_TEXT:
    case F_TEXTICLIKE:
    case F_TEXTICNLIKE:
      return !LowersAlike(collation);
    case F_ARRAY_AGG_ANYNONARRAY:
    case F_STRING_AGG_TEXT_TEXT:
      return !IsA(call, Aggref) || !((Aggref*)call)->aggorder ||
             IsVector(get_element_type(((Aggref*)call)->aggtype));
    case F_DATE_TRUNC_TEXT_TIMESTAMPTZ_TEXT:
      return !HasUnit(args, kTruncated) || !HasRegion(args, 2);
    case F_DATE_TRUNC_TEXT_TIMESTAMPTZ:
    case F_DATE_TRUNC_TEXT_TIMESTAMP:
      return !HasUnit(args, kTruncated);
    case F_TIMESTAMPTZ_MI:
      return Lacks(kFixedOffset, remote);
    case F_TIMESTAMPTZ_MI_INTERVAL:
    case F_TIMESTAMPTZ_PL_INTERVAL:
      return StepDiffers(args, 1, remote);
    case F_INTERVAL_PL_TIMESTAMPTZ:
      return StepDiffers(args, 0, remote);
    case F_TIMEZONE_TEXT_TIMESTAMP:
    case F_TIMEZONE_TEXT_TIMESTAMPTZ:
      return !HasRegion(args, 0);
    case F_EXTRACT_TEXT_DATE:
    case F_EXTRACT_TEXT_TIMESTAMP:
    case F_EXTRACT_TEXT_TIMESTAMPTZ:
    case F_DATE_PART_TEXT_DATE:
    case F_DATE_PART_TEXT_TIMESTAMP:
    case F_DATE_PART_TEXT_TIMESTAMPTZ:
      return !HasUnit(args, kExtracted);
    case F_EXTRACT_TEXT_INTERVAL:
    case F_DATE_PART_TEXT_INTERVAL:
      return !HasUnit(args, kIntervals);
    case F_SUBSTR_TEXT_INT4:
    case F_SUBSTR_TEXT_INT4_INT4:
    case F_SUBSTRING_TEXT_INT4:
    case F_SUBSTRING_TEXT_INT4_INT4: {
      const Const* start = ConstantAt(args, 1);

      return !start || DatumGetInt32(start->constvalue) < 1;
    }
    case F_TO_CHAR_TIMESTAMP_TEXT:
    case F_TO_CHAR_TIMESTAMPTZ_TEXT:
    case F_TO_CHAR_INTERVAL_TEXT:
      return HasPattern(args, kLocalTimes);
    case F_TO_CHAR_INT4_TEXT:
    case F_TO_CHAR_INT8_TEXT:
    case F_TO_CHAR_FLOAT8_TEXT:
    case F_TO_CHAR_NUMERIC_TEXT:
      return HasPattern(args, kLocalNumbers);
    case F_TEXTANYCAT:
    case F_ANYTEXTCAT:
    case F_CONCAT:
    case F_CONCAT_WS:
      foreach (lc, args) {
        const Oid type = exprType(lfirst(lc));

        if (type != TEXTOID && type != VARCHAROID && type != INT4OID &&
            type != INT8OID &&
            (type != DATEOID || Lacks(kDefaultFormats, remote))) {
          return true;
        }
      }
      return false;
    default:
      return false;
  }
}

static bool IsSearch(Node* node, Oid function, Remote* remote) {
  switch (function) {
    case F_TSQUERY_AND:
    case F_TSQUERY_NOT:
    case F_TSQUERY_OR:
    case F_PHRASETO_TSQUERY_TEXT:
    case F_PLAINTO_TSQUERY_TEXT:
    case F_TO_TSQUERY_TEXT:
    case F_WEBSEARCH_TO_TSQUERY_TEXT:
      return remote->words;
    default:
      return IsA(node, OpExpr) && IsDistance((OpExpr*)node);
  }
}

static bool IsSentValue(Node* node, Remote* remote) {
  return IsValue(node) && !(remote->words && exprType(node) == TSQUERYOID);
}

static bool Differs(Node* node, Remote* remote);

static bool ColumnsDiffer(Query* query, RangeTblEntry* rte, Remote* remote) {
  Bitmapset* columns = ColumnsRead(query, rte);
  int i = -1;

  while ((i = bms_next_member(columns, i)) >= 0) {
    const AttrNumber column = i + FirstLowInvalidHeapAttributeNumber;
    Oid type, collation;
    int32 typmod;

    if (column == TableOidAttributeNumber) {
      continue;
    }
    if (column <= 0) {
      return Stays(remote, "it reads whole rows or system columns");
    }
    get_atttypetypmodcoll(rte->relid, column, &type, &typmod, &collation);
    if (!IsKnownType(type, typmod) && !IsVector(type)) {
      return Stays(remote, psprintf("column %s has type %s",
                                    get_attname(rte->relid, column, false),
                                    format_type_with_typemod(type, typmod)));
    }
    if (OidIsValid(collation) && !get_collation_isdeterministic(collation)) {
      return Stays(remote,
                   psprintf("column %s has a nondeterministic collation",
                            get_attname(rte->relid, column, false)));
    }
  }
  return false;
}

static bool QueryDiffers(Query* query, Remote* remote) {
  ListCell* lc;

  if (query->commandType != CMD_SELECT || query->rowMarks ||
      query->hasModifyingCTE) {
    return Stays(remote, "it changes or locks rows");
  }
  foreach (lc, query->rtable) {
    RangeTblEntry* rte = lfirst_node(RangeTblEntry, lc);

    if (rte->security_barrier || rte->securityQuals) {
      return Stays(remote,
                   "row-level security or a security_barrier view hides rows");
    }
    if (rte->tablesample || rte->rtekind == RTE_TABLEFUNC ||
        rte->rtekind == RTE_NAMEDTUPLESTORE) {
      return Stays(remote, "it reads a sample or a table function");
    }
    if (remote->exact && rte->rtekind == RTE_RELATION &&
        rte->relkind != RELKIND_VIEW && ColumnsDiffer(query, rte, remote)) {
      return true;
    }
  }
  if ((query->limitCount || query->limitOffset || query->hasDistinctOn) &&
      SortDiffers(query->sortClause, query->targetList, remote)) {
    return true;
  }
  foreach (lc, query->windowClause) {
    if (SortDiffers(lfirst_node(WindowClause, lc)->orderClause,
                    query->targetList, remote)) {
      return true;
    }
  }
  return query_tree_walker(query, Differs, remote,
                           QTW_IGNORE_JOINALIASES | QTW_EXAMINE_SORTGROUP);
}

static bool Differs(Node* node, Remote* remote) {
  Oid function = InvalidOid;
  List* args = NIL;

  if (!node) {
    return false;
  }
  if (IsSentValue(node, remote)) {
    const Oid type = exprType(node);

    return remote->exact && type != NUMERICOID && !IsKnownType(type, -1) &&
           !IsVector(type) &&
           Stays(remote, psprintf("a value has type %s", format_type_be(type)));
  }
  switch (nodeTag(node)) {
    case T_Query:
      return QueryDiffers((Query*)node, remote);
    case T_Var:
      return false;
    case T_FuncExpr: {
      FuncExpr* call = (FuncExpr*)node;

      if (call->funcid == F_NUMERIC_NUMERIC_INT4 &&
          IsA(linitial(call->args), CoerceViaIO)) {
        return Differs((Node*)((CoerceViaIO*)linitial(call->args))->arg,
                       remote);
      }
      if (IsScore(node)) {
        return Differs((Node*)list_copy_tail(call->args, 1), remote);
      }
      function = call->funcid;
      args = call->args;
      break;
    }
    case T_OpExpr:
    case T_DistinctExpr:
    case T_NullIfExpr:
      set_opfuncid((OpExpr*)node);
      function = ((OpExpr*)node)->opfuncid;
      args = ((OpExpr*)node)->args;
      if (remote->words && IsA(node, OpExpr) && IsTextSearch((OpExpr*)node)) {
        return Differs(lsecond(args), remote);
      }
      break;
    case T_ScalarArrayOpExpr:
      set_sa_opfuncid((ScalarArrayOpExpr*)node);
      function = ((ScalarArrayOpExpr*)node)->opfuncid;
      if (remote->exact &&
          ReadsRows(lsecond(((ScalarArrayOpExpr*)node)->args), NULL)) {
        return Stays(remote, "it compares with an array from a table");
      }
      break;
    case T_SortGroupClause:
      function = get_opcode(((SortGroupClause*)node)->eqop);
      break;
    case T_RelabelType:
      if (remote->exact && !IsKnownType(((RelabelType*)node)->resulttype, -1) &&
          ((RelabelType*)node)->resulttype != NUMERICOID) {
        return Stays(
          remote, psprintf("a cast to %s",
                           format_type_be(((RelabelType*)node)->resulttype)));
      }
      break;
    case T_SetOperationStmt: {
      ListCell* lc;

      foreach (lc, ((SetOperationStmt*)node)->groupClauses) {
        if (Differs(lfirst(lc), remote)) {
          return true;
        }
      }
      break;
    }
    case T_Aggref:
      function = ((Aggref*)node)->aggfnoid;
      if (SortDiffers(((Aggref*)node)->aggorder, ((Aggref*)node)->args,
                      remote)) {
        return true;
      }
      break;
    case T_WindowFunc:
      function = ((WindowFunc*)node)->winfnoid;
      break;
    case T_MinMaxExpr:
      if (remote->exact && !SortsAlike(((MinMaxExpr*)node)->minmaxtype,
                                       ((MinMaxExpr*)node)->inputcollid)) {
        return Stays(remote,
                     "GREATEST or LEAST of a type that sorts "
                     "differently");
      }
      break;
    case T_CoerceViaIO:
      if (remote->exact &&
          CastDiffers(getBaseType(exprType((Node*)((CoerceViaIO*)node)->arg)),
                      ((CoerceViaIO*)node)->resulttype, remote)) {
        return Stays(
          remote,
          psprintf("a cast from %s to %s",
                   format_type_be(exprType((Node*)((CoerceViaIO*)node)->arg)),
                   format_type_be(((CoerceViaIO*)node)->resulttype)));
      }
      break;
    case T_Const:
    case T_Param:
      if (exprType(node) == TSQUERYOID) {
        return Stays(remote,
                     "a search takes the words from websearch_to_tsquery(), "
                     "plainto_tsquery(), phraseto_tsquery() or to_tsquery()");
      }
      break;
    case T_GroupingFunc:
    case T_BoolExpr:
    case T_SubLink:
    case T_ArrayCoerceExpr:
    case T_ArrayExpr:
    case T_CaseExpr:
    case T_CaseWhen:
    case T_CaseTestExpr:
    case T_CoalesceExpr:
    case T_NullTest:
    case T_BooleanTest:
    case T_List:
    case T_TargetEntry:
    case T_FromExpr:
    case T_JoinExpr:
    case T_RangeTblRef:
    case T_RangeTblFunction:
    case T_CommonTableExpr:
    case T_WindowClause:
    case T_GroupingSet:
      break;
    default:
      return Stays(remote, "it has an expression that SereneDB lacks");
  }
  if (OidIsValid(function) && !IsSearch(node, function, remote) &&
      (remote->exact ? FunctionDiffers(function, node, args, remote)
                     : function >= FirstGenbkiObjectId)) {
    return Stays(remote, psprintf("it calls %s", format_procedure(function)));
  }
  return expression_tree_walker(node, Differs, remote);
}

static Node* Column(Node* expr, Remote* remote) {
  ListCell* lc;
  int n = 0;

  foreach (lc, remote->columns) {
    ++n;
    if (equal(lfirst(lc), expr)) {
      break;
    }
  }
  if (!lc) {
    remote->columns = lappend(remote->columns, copyObject(expr));
    n = list_length(remote->columns);
  }
  return (Node*)makeVar(INDEX_VAR, n, exprType(expr), exprTypmod(expr),
                        exprCollation(expr), 0);
}

static bool SumOf(Oid avg, Oid* sum, Oid* type) {
  switch (avg) {
    case F_AVG_INT8:
      *sum = F_SUM_INT8;
      *type = NUMERICOID;
      return true;
    case F_AVG_INT4:
      *sum = F_SUM_INT4;
      *type = INT8OID;
      return true;
    case F_AVG_INT2:
      *sum = F_SUM_INT2;
      *type = INT8OID;
      return true;
    case F_AVG_NUMERIC:
      *sum = F_SUM_NUMERIC;
      *type = NUMERICOID;
      return true;
    default:
      return false;
  }
}

static Node* AsNumeric(Node* expr) {
  return exprType(expr) == NUMERICOID
           ? expr
           : (Node*)makeFuncExpr(F_NUMERIC_INT8, NUMERICOID, list_make1(expr),
                                 InvalidOid, InvalidOid, COERCE_IMPLICIT_CAST);
}

static Node* Swap(Node* node, Oid function, Oid type) {
  node = copyObject(node);
  if (IsA(node, Aggref)) {
    ((Aggref*)node)->aggfnoid = function;
    ((Aggref*)node)->aggtype = type;
  } else {
    ((WindowFunc*)node)->winfnoid = function;
    ((WindowFunc*)node)->wintype = type;
  }
  return node;
}

static Node* Split(Node* node, Remote* remote) {
  Oid sum, type;

  if (!node) {
    return NULL;
  }
  if (IsValue(node)) {
    return copyObject(node);
  }
  if (SumOf(IsA(node, Aggref)       ? ((Aggref*)node)->aggfnoid
            : IsA(node, WindowFunc) ? ((WindowFunc*)node)->winfnoid
                                    : InvalidOid,
            &sum, &type)) {
    Node* total = Column(Swap(node, sum, type), remote);
    Node* count = Column(Swap(node, F_COUNT_ANY, INT8OID), remote);

    return (Node*)makeFuncExpr(F_NUMERIC_DIV, NUMERICOID,
                               list_make2(AsNumeric(total), AsNumeric(count)),
                               InvalidOid, InvalidOid, COERCE_EXPLICIT_CALL);
  }
  if (IsA(node, Var) || IsA(node, Aggref) || IsA(node, WindowFunc) ||
      IsA(node, SubLink) || IsA(node, GroupingFunc)) {
    return Column(node, remote);
  }
  if (IsExpression(node) && !Differs(node, remote)) {
    return Column(node, remote);
  }
  remote->why = NULL;
  return expression_tree_mutator(node, Split, remote);
}

static Node* Sized(Node* expr, int precision, int scale) {
  const int32 typmod = ((precision << 16) | scale) + VARHDRSZ;

  return (Node*)makeFuncExpr(
    F_NUMERIC_NUMERIC_INT4, NUMERICOID,
    list_make2(expr, makeConst(INT4OID, -1, InvalidOid, sizeof(int32),
                               Int32GetDatum(typmod), false, true)),
    InvalidOid, InvalidOid, COERCE_EXPLICIT_CAST);
}

static Node* AsText(Const* value) {
  const Oid element = get_element_type(value->consttype);
  const Oid type = OidIsValid(element) ? TEXTARRAYOID : TEXTOID;
  Oid output, input, input_type;
  bool varlena;
  char* text;

  if (value->constisnull) {
    return (Node*)makeNullConst(type, -1, DEFAULT_COLLATION_OID);
  }
  getTypeOutputInfo(value->consttype, &output, &varlena);
  text = OidOutputFunctionCall(output, value->constvalue);
  if (value->consttype == BPCHAROID) {
    text[bpchartruelen(text, strlen(text))] = '\0';
  }
  getTypeInputInfo(type, &input, &input_type);
  return (Node*)makeConst(type, -1, DEFAULT_COLLATION_OID, -1,
                          OidInputFunctionCall(input, text, input_type, -1),
                          false, false);
}

static Node* Constant(Const* value, Remote* remote) {
  const char* digits;
  int whole, scale;

  if (IsKeptAsText(value->consttype)) {
    return AsText(value);
  }
  if (OidIsValid(get_element_type(value->consttype)) && remote->exact &&
      (value->constisnull ||
       get_element_type(value->consttype) == NUMERICOID)) {
    Stays(remote, "an array that is null or has type numeric");
  }
  if (value->consttype != NUMERICOID) {
    value = copyObject(value);
    value->consttypmod = -1;
    return (Node*)value;
  }
  if (value->consttypmod >= 0 || value->constisnull) {
    return (Node*)value;
  }
  digits = DatumGetCString(DirectFunctionCall1(numeric_out, value->constvalue));
  digits += *digits == '-';
  whole = strspn(digits, "0123456789");
  scale = digits[whole] == '.' ? strlen(digits + whole + 1) : 0;
  if (whole == 0 || whole + scale > 38) {
    Stays(remote, psprintf("the number %s", digits));
  }
  value = copyObject(value);
  value->consttypmod = (((whole + scale) << 16) | scale) + VARHDRSZ;
  return (Node*)value;
}

static Node* Value(Node* node, Remote* remote) {
  Param* param = makeNode(Param);
  const bool is_vector = IsVector(exprType(node));
  ListCell* lc;
  int n = 0;

  if (is_vector) {
    node = eval_const_expressions(
      NULL,
      coerce_to_target_type(NULL, node, exprType(node), FLOAT4ARRAYOID, -1,
                            COERCION_EXPLICIT, COERCE_EXPLICIT_CAST, -1));
  }
  if (IsA(node, Const)) {
    return Constant((Const*)node, remote);
  }
  if (exprType(node) == NUMERICOID || IsKeptAsText(exprType(node)) ||
      (remote->exact && !is_vector &&
       OidIsValid(get_element_type(exprType(node))))) {
    Stays(remote,
          psprintf("a parameter of type %s", format_type_be(exprType(node))));
  }
  foreach (lc, remote->values) {
    ++n;
    if (equal(lfirst(lc), node)) {
      break;
    }
  }
  if (!lc) {
    remote->values = lappend(remote->values, node);
    n = list_length(remote->values);
  }
  param->paramkind = PARAM_EXTERN;
  param->paramid = n;
  param->paramtype = exprType(node);
  param->paramtypmod = exprTypmod(node);
  param->paramcollid = exprCollation(node);
  param->location = -1;
  return (Node*)param;
}

static void UseRemoteNames(Query* query, int varno, Remote* remote) {
  RangeTblEntry* rte = rt_fetch(varno, query->rtable);
  List* options = GetForeignTable(rte->relid)->options;
  const char* file = FileOf(options);
  const char* schema = OptionOf(options, "schema_name");
  const char* table = OptionOf(options, "table_name");
  ListCell* lc;

  foreach (lc, rte->eref->colnames) {
    const char* column = OptionOf(
      GetForeignColumnOptions(rte->relid, foreach_current_index(lc) + 1),
      "column_name");

    if (column) {
      lfirst(lc) = makeString(pstrdup(column));
    }
  }
  AddTableOid(query, varno, OIDOID);
  rte->rtekind = RTE_CTE;
  rte->ctename = psprintf("pg_serenedb_%u_", rte->relid);
  remote->names = lappend(
    lappend(remote->names, rte->ctename),
    file
      ? quote_literal_cstr(file)
      : quote_qualified_identifier(
          schema ? schema : get_namespace_name(get_rel_namespace(rte->relid)),
          table ? table : get_rel_name(rte->relid)));
}

static void CompareAsText(Oid* comparison, Oid* function) {
  switch (*function) {
    case F_ENUM_EQ:
    case F_BPCHAREQ:
      *comparison = TextEqualOperator;
      *function = F_TEXTEQ;
      break;
    case F_ENUM_NE:
    case F_BPCHARNE:
      *comparison = get_negator(TextEqualOperator);
      *function = F_TEXTNE;
      break;
    default:
      break;
  }
}

static void UseRemoteOperator(Oid distance, Remote* remote) {
  char* name = format_operator_qualified(distance);

  *strchr(name, '(') = '\0';
  remote->names =
    lappend(lappend(remote->names, psprintf("OPERATOR(%s)", name)),
            get_opname(distance));
}

static bool HasDefaults(List* args) {
  const Const* k1 = ConstantAt(args, 1);
  const Const* b = ConstantAt(args, 2);

  return k1 && b && DatumGetFloat4(k1->constvalue) == 1.2f &&
         DatumGetFloat4(b->constvalue) == 0.75f;
}

static Node* Translate(Node* node, Remote* remote) {
  if (!node) {
    return NULL;
  }
  if (IsA(node, Query)) {
    Query* query = query_tree_mutator((Query*)node, Translate, remote,
                                      QTW_IGNORE_JOINALIASES);
    ListCell* lc;

    foreach (lc, query->rtable) {
      RangeTblEntry* rte = lfirst_node(RangeTblEntry, lc);

      if (rte->rtekind == RTE_RELATION &&
          rte->relkind == RELKIND_FOREIGN_TABLE) {
        UseRemoteNames(query, foreach_current_index(lc) + 1, remote);
      }
    }
    return (Node*)query;
  }
  if (IsSentValue(node, remote)) {
    return Value(node, remote);
  }
  if (IsA(node, OpExpr) && IsDistance((OpExpr*)node)) {
    UseRemoteOperator(((OpExpr*)node)->opno, remote);
  }
  node = expression_tree_mutator(node, Translate, remote);
  switch (nodeTag(node)) {
    case T_OpExpr:
    case T_DistinctExpr:
    case T_NullIfExpr:
      CompareAsText(&((OpExpr*)node)->opno, &((OpExpr*)node)->opfuncid);
      break;
    case T_ScalarArrayOpExpr:
      CompareAsText(&((ScalarArrayOpExpr*)node)->opno,
                    &((ScalarArrayOpExpr*)node)->opfuncid);
      break;
    case T_RelabelType:
      if (((RelabelType*)node)->resulttype == NUMERICOID &&
          ((RelabelType*)node)->resulttypmod < 0) {
        return (Node*)((RelabelType*)node)->arg;
      }
      break;
    case T_FuncExpr: {
      static const char* const kEpoch[] = {"epoch", NULL};
      FuncExpr* call = (FuncExpr*)node;

      if (IsScore(node) && exprType(linitial(call->args)) == FLOAT4OID) {
        if (!HasDefaults(call->args)) {
          Stays(remote, "bm25() of a partitioned table has other parameters");
        }
        return linitial(call->args);
      }
      switch (call->funcid) {
        case F_NUMERIC_INT2:
        case F_NUMERIC_INT4:
        case F_NUMERIC_INT8:
          call->funcformat = COERCE_IMPLICIT_CAST;
          return Sized(node,
                       call->funcid == F_NUMERIC_INT2   ? 5
                       : call->funcid == F_NUMERIC_INT4 ? 10
                                                        : 19,
                       0);
        case F_EXTRACT_TEXT_TIMESTAMP:
        case F_EXTRACT_TEXT_TIMESTAMPTZ:
        case F_EXTRACT_TEXT_INTERVAL:
          return HasUnit(call->args, kEpoch) ? Sized(node, 20, 6) : node;
        case F_BTRIM_TEXT:
        case F_LTRIM_TEXT:
        case F_RTRIM_TEXT:
          call->funcid = call->funcid == F_BTRIM_TEXT   ? F_BTRIM_TEXT_TEXT
                         : call->funcid == F_LTRIM_TEXT ? F_LTRIM_TEXT_TEXT
                                                        : F_RTRIM_TEXT_TEXT;
          call->args = lappend(
            call->args, makeConst(TEXTOID, -1, DEFAULT_COLLATION_OID, -1,
                                  CStringGetTextDatum(" "), false, false));
          return node;
        default:
          if (call->funcformat == COERCE_IMPLICIT_CAST) {
            call->funcformat = COERCE_EXPLICIT_CAST;
          }
          break;
      }
      break;
    }
    default:
      break;
  }
  return node;
}

static int UseRemoteFormats(void) {
  static const char* const kSettings[][2] = {
    {"search_path", "pg_catalog"}, {"datestyle", "ISO"},
    {"intervalstyle", "postgres"}, {"extra_float_digits", "3"},
    {"bytea_output", "hex"},       {"standard_conforming_strings", "on"}};
  const int level = NewGUCNestLevel();

  for (int i = 0; i < lengthof(kSettings); ++i) {
    (void)set_config_option(kSettings[i][0], kSettings[i][1], PGC_USERSET,
                            PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
  }
  return level;
}

static char* Print(Query* query, List* names) {
  const int level = UseRemoteFormats();
  Datum sql = CStringGetTextDatum(pg_get_querydef(query, false));
  ListCell* lc;

  AtEOXact_GUC(true, level);
  for (lc = list_head(names); lc; lc = lnext(names, lnext(names, lc))) {
    sql = DirectFunctionCall3Coll(
      replace_text, C_COLLATION_OID, sql, CStringGetTextDatum(lfirst(lc)),
      CStringGetTextDatum(lfirst(lnext(names, lc))));
  }
  return TextDatumGetCString(sql);
}

static bool IsUsed(Query* query, Index ref) {
  ListCell *lc, *key;

  foreach (lc, query->windowClause) {
    WindowClause* window = lfirst_node(WindowClause, lc);

    foreach (key, window->partitionClause) {
      if (lfirst_node(SortGroupClause, key)->tleSortGroupRef == ref) {
        return true;
      }
    }
    foreach (key, window->orderClause) {
      if (lfirst_node(SortGroupClause, key)->tleSortGroupRef == ref) {
        return true;
      }
    }
  }
  return get_sortgroupref_clause_noerr(ref, query->groupClause) ||
         get_sortgroupref_clause_noerr(ref, query->distinctClause) ||
         get_sortgroupref_clause_noerr(ref, query->sortClause);
}

static bool SortsHere(Query* query, Remote* remote) {
  ListCell* lc;
  bool differs = SortDiffers(query->sortClause, query->targetList, remote);

  foreach (lc, query->sortClause) {
    differs =
      differs || Differs(get_sortgroupclause_expr(
                           lfirst_node(SortGroupClause, lc), query->targetList),
                         remote);
  }
  remote->why = NULL;
  return differs && !query->hasDistinctOn &&
         query->limitOption != LIMIT_OPTION_WITH_TIES &&
         !contain_subplans(query->limitOffset) &&
         !contain_subplans(query->limitCount);
}

static bool UseDictionary(Node* node, void* context) {
  if (!node) {
    return false;
  }
  if (IsA(node, FuncExpr)) {
    FuncExpr* call = (FuncExpr*)node;
    Oid function = InvalidOid;

    switch (call->funcid) {
      case F_PHRASETO_TSQUERY_REGCONFIG_TEXT:
        function = F_PHRASETO_TSQUERY_TEXT;
        break;
      case F_PLAINTO_TSQUERY_REGCONFIG_TEXT:
        function = F_PLAINTO_TSQUERY_TEXT;
        break;
      case F_TO_TSQUERY_REGCONFIG_TEXT:
        function = F_TO_TSQUERY_TEXT;
        break;
      case F_WEBSEARCH_TO_TSQUERY_REGCONFIG_TEXT:
        function = F_WEBSEARCH_TO_TSQUERY_TEXT;
        break;
      default:
        break;
    }
    if (OidIsValid(function)) {
      call->funcid = function;
      call->args = list_make1(lsecond(call->args));
    }
    if (call->funcid == F_TO_TSQUERY_TEXT && IsValue(linitial(call->args))) {
      const Oid type = TEXTOID;

      function = LookupFuncName(
        list_make2(makeString("pg_catalog"), makeString("pg_serenedb_search")),
        1, &type, false);
      call->args =
        list_make1(makeFuncExpr(function, TEXTOID, call->args, InvalidOid,
                                InvalidOid, COERCE_EXPLICIT_CALL));
      return false;
    }
  }
  return expression_tree_walker(node, UseDictionary, context);
}

static Node* AsSearch(OpExpr* call) {
  if (call->opfuncid == F_TS_MATCH_TT) {
    call->opno =
      OpernameGetOprid(list_make2(makeString("pg_catalog"), makeString("@@")),
                       TEXTOID, TSQUERYOID);
    call->opfuncid = F_TS_MATCH_TQ;
    lsecond(call->args) = makeFuncExpr(
      F_PLAINTO_TSQUERY_TEXT, TSQUERYOID, list_make1(lsecond(call->args)),
      InvalidOid, InvalidOid, COERCE_EXPLICIT_CALL);
  }
  UseDictionary(lsecond(call->args), NULL);
  return (Node*)call;
}

static Node* Simplify(Node* node, Remote* remote);

static Node* FillIn(Node* node, Remote* remote) {
  ListCell* lc;

  if (!node) {
    return NULL;
  }
  if (IsA(node, Query)) {
    Query* query = query_tree_mutator((Query*)node, Simplify, remote,
                                      QTW_IGNORE_JOINALIASES);

    if (query->hasAggs && !query->groupClause && !query->groupingSets &&
        !query->havingQual &&
        !contain_aggs_of_level((Node*)query->targetList, 0)) {
      query->havingQual = makeBoolConst(true, false);
    }
    return (Node*)query;
  }
  if (IsA(node, Var) && ((Var*)node)->varattno <= 0) {
    Stays(remote, "it reads whole rows or system columns");
    return node;
  }
  if (IsScore(node)) {
    FuncExpr* call = copyObject((FuncExpr*)node);

    for_each_from(lc, call->args, 1) {
      lfirst(lc) = FillIn(lfirst(lc), remote);
    }
    return (Node*)call;
  }
  if (IsA(node, Param) && ((Param*)node)->paramkind == PARAM_EXTERN) {
    PlannerInfo* root = makeNode(PlannerInfo);

    root->glob = makeNode(PlannerGlobal);
    root->glob->boundParams = remote->params;
    node = eval_const_expressions(root, node);
    remote->needs_values |= IsA(node, Param);
    return node;
  }
  node = expression_tree_mutator(node, FillIn, remote);
  return remote->words && node && IsA(node, OpExpr) &&
             IsTextSearch((OpExpr*)node)
           ? AsSearch((OpExpr*)node)
           : node;
}

static Node* Simplify(Node* node, Remote* remote) {
  return eval_const_expressions(NULL, FillIn(node, remote));
}

static void Rewrite(void* arg) {
  Remote* remote = arg;
  Query* query = (Query*)FillIn((Node*)remote->query, remote);
  const bool whole =
    query->setOperations || query->distinctClause || query->hasTargetSRFs;
  List* targets = NIL;
  ListCell* lc;

  if (contain_volatile_functions((Node*)query)) {
    Stays(remote, "it calls a volatile function");
  }
  if (remote->why || SelectsByName((Node*)query, remote)) {
    return;
  }
  remote->exact = true;
  remote->sorted = SortsHere(query, remote);
  remote->exact = !remote->own_tables;
  foreach (lc, query->targetList) {
    TargetEntry* target = flatCopyTargetEntry(lfirst_node(TargetEntry, lc));
    Node* expr = whole ? Column((Node*)target->expr, remote)
                       : Split((Node*)target->expr, remote);

    target->expr = expression_planner((Expr*)expr);
    remote->targets = lappend(remote->targets, target);
  }
  if (!remote->columns) {
    Column(makeBoolConst(true, false), remote);
  }
  if (remote->sorted) {
    remote->sort = query->sortClause;
    remote->offset = query->limitOffset;
    remote->count = query->limitCount;
    query->sortClause = NIL;
    query->limitOffset = query->limitCount = NULL;
  }
  if (!query->setOperations) {
    foreach (lc, remote->columns) {
      const int n = list_length(targets) + 1;

      targets = lappend(
        targets, makeTargetEntry(lfirst(lc), n, psprintf("c%d", n), false));
    }
    foreach (lc, query->targetList) {
      TargetEntry* target = lfirst_node(TargetEntry, lc);

      if (target->ressortgroupref && IsUsed(query, target->ressortgroupref)) {
        target = flatCopyTargetEntry(target);
        target->resno = list_length(targets) + 1;
        target->resjunk = true;
        targets = lappend(targets, target);
      }
    }
    query->targetList = targets;
  }
  if (Differs((Node*)query, remote)) {
    return;
  }
  query = (Query*)Translate((Node*)query, remote);
  if (!remote->why) {
    remote->text = Print(query, remote->names);
  }
}

static TargetEntry* PassOn(TargetEntry* target, int varno) {
  TargetEntry* passed = flatCopyTargetEntry(target);

  passed->expr = (Expr*)makeVar(
    varno, target->resno, exprType((Node*)target->expr),
    exprTypmod((Node*)target->expr), exprCollation((Node*)target->expr), 0);
  return passed;
}

static List* PassAllOn(List* targets, int varno) {
  List* passed = NIL;
  ListCell* lc;

  foreach (lc, targets) {
    passed = lappend(passed, PassOn(lfirst_node(TargetEntry, lc), varno));
  }
  return passed;
}

static CustomScan* MakeScan(const CustomScanMethods* methods, List* columns,
                            List* targets, Plan* local) {
  CustomScan* scan = makeNode(CustomScan);
  ListCell* lc;

  foreach (lc, columns) {
    Node* column = lfirst(lc);

    scan->custom_scan_tlist = lappend(
      scan->custom_scan_tlist,
      makeTargetEntry((Expr*)makeNullConst(exprType(column), exprTypmod(column),
                                           exprCollation(column)),
                      foreach_current_index(lc) + 1, NULL, false));
  }
  scan->scan.plan.targetlist = targets;
  scan->scan.plan.startup_cost = local->startup_cost;
  scan->scan.plan.total_cost = local->total_cost;
  scan->scan.plan.plan_rows = local->plan_rows;
  scan->scan.plan.plan_width = local->plan_width;
  scan->methods = methods;
  return scan;
}

static Plan* Above(Plan* plan, Plan* rows) {
  plan->targetlist = PassAllOn(rows->targetlist, OUTER_VAR);
  plan->plan_rows = rows->plan_rows;
  plan->plan_width = rows->plan_width;
  return plan;
}

static Plan* MakeSort(Plan* rows, Remote* remote) {
  Plan* sort =
    Above(&make_sort_from_sortclauses(remote->sort, rows)->plan, rows);

  if (!remote->offset && !remote->count) {
    return sort;
  }
  return Above(
    &make_limit(sort, (Node*)expression_planner((Expr*)remote->offset),
                (Node*)expression_planner((Expr*)remote->count),
                LIMIT_OPTION_COUNT, 0, NULL, NULL, NULL)
       ->plan,
    rows);
}

static Plan* MakeChoice(Plan* local, Remote* remote) {
  CustomScan* rows =
    MakeScan(&kRowsMethods, remote->columns, remote->targets, local);
  CustomScan* choice;
  List* columns = NIL;
  ListCell* lc;

  rows->custom_exprs = (List*)expression_planner((Expr*)remote->values);
  rows->custom_private =
    list_make4(makeString(remote->text), remote->copies,
               makeBoolean(IsRequired(remote)), makeInteger(remote->needed));
  foreach (lc, local->targetlist) {
    columns = lappend(columns, lfirst_node(TargetEntry, lc)->expr);
  }
  choice = MakeScan(&kChoiceMethods, columns,
                    PassAllOn(local->targetlist, INDEX_VAR), local);
  choice->custom_plans =
    list_make2(local, remote->sorted ? MakeSort(&rows->scan.plan, remote)
                                     : &rows->scan.plan);
  return &choice->scan.plan;
}

static bool PaysOff(Plan* local, Remote* remote) {
  Plan* rows = remote->sorted && IsA(local, Limit) ? outerPlan(local) : local;

  if (min_cost > 0 &&
      local->total_cost < min_cost + rows->plan_rows * parallel_tuple_cost) {
    Stays(remote, "it returns too many rows");
    return false;
  }
  return true;
}

#if PG_VERSION_NUM >= 190000
#define EXPLAIN_PARAM , ExplainState* es
#define EXPLAIN_ARG , es
#else
#define EXPLAIN_PARAM
#define EXPLAIN_ARG
#endif

static PlannedStmt* PlanHere(Query* parse, const char* query_string,
                             int options, ParamListInfo params EXPLAIN_PARAM) {
  return next_planner
           ? next_planner(parse, query_string, options, params EXPLAIN_ARG)
           : standard_planner(parse, query_string, options, params EXPLAIN_ARG);
}

static RangeTblEntry* SourceOf(Query* insert) {
  Node* from = insert->commandType == CMD_INSERT && !insert->cteList &&
                   list_length(insert->jointree->fromlist) == 1
                 ? linitial(insert->jointree->fromlist)
                 : NULL;
  RangeTblEntry* source =
    from && IsA(from, RangeTblRef)
      ? rt_fetch(((RangeTblRef*)from)->rtindex, insert->rtable)
      : NULL;

  return source && source->rtekind == RTE_SUBQUERY ? source : NULL;
}

static Query* ReadFromCte(Query* insert) {
  RangeTblEntry* source = SourceOf(insert);
  CommonTableExpr* cte = makeNode(CommonTableExpr);
  ListCell* lc;

  cte->ctename = source->ctename = NAME;
  cte->ctematerialized = CTEMaterializeAlways;
  cte->ctequery = (Node*)source->subquery;
  cte->cterefcount = 1;
  foreach (lc, source->subquery->targetList) {
    TargetEntry* target = lfirst_node(TargetEntry, lc);
    Node* expr = (Node*)target->expr;

    if (!target->resjunk) {
      source->coltypes = lappend_oid(source->coltypes, exprType(expr));
      source->coltypmods = lappend_int(source->coltypmods, exprTypmod(expr));
      source->colcollations =
        lappend_oid(source->colcollations, exprCollation(expr));
    }
  }
  source->rtekind = RTE_CTE;
  source->subquery = NULL;
  insert->cteList = list_make1(cte);
  return insert;
}

static Plan** PlanOfCte(PlannedStmt* stmt) {
  ListCell* lc;

  foreach (lc, stmt->planTree->initPlan) {
    const SubPlan* plan = lfirst_node(SubPlan, lc);

    if (plan->subLinkType == CTE_SUBLINK) {
      return (Plan**)&lfirst(list_nth_cell(stmt->subplans, plan->plan_id - 1));
    }
  }
  elog(ERROR, "the plan has no CTE");
}

static PlannedStmt* PlanQuery(Query* parse, const char* query_string,
                              int options, ParamListInfo params EXPLAIN_PARAM) {
  Remote remote = {.params = params};
  Query* insert = NULL;
  PlannedStmt* stmt;

  if (enabled && (parse->rtable || parse->hasSubLinks) && !parse->utilityStmt) {
    remote.server = get_foreign_server_oid(NAME, true);
  }
  if (OidIsValid(remote.server)) {
    const RangeTblEntry* source = SourceOf(parse);
    Query* query = source                             ? source->subquery
                   : parse->commandType == CMD_SELECT ? parse
                                                      : NULL;

    if (!query) {
      Stays(&remote, "it changes or locks rows");
    } else if (options & CURSOR_OPT_SCROLL) {
      Stays(&remote, "it's a scroll cursor");
    } else if (IsInParallelMode()) {
      Stays(&remote, "a parallel query calls it");
    } else if (RecoveryInProgress()) {
      Stays(&remote, "the server is a standby");
    } else if (GetDatabaseEncoding() != PG_UTF8) {
      Stays(&remote, "the database's encoding isn't UTF8");
    }
    NoteTables((Node*)(query ? query : parse), &remote);
    FindSearches(query ? query : parse, &remote.found);
    remote.words = remote.own_tables || remote.found.words;
    if (!remote.why && !remote.own_tables) {
      remote.why =
        remote.words ? remote.found.no_words : remote.found.no_vectors;
    }
    if (!remote.why && (remote.copies || remote.own_tables)) {
      remote.query = copyObject(query);
      insert = source ? copyObject(parse) : NULL;
    }
  }
  stmt = PlanHere(parse, query_string, options, params EXPLAIN_ARG);
  if (remote.query) {
    if (!IsRequired(&remote) && stmt->planTree->total_cost < min_cost) {
      Stays(&remote, "its estimated cost is below pg_serenedb.min_cost");
    } else {
      const char* error = Try(Rewrite, &remote);

      if (error) {
        Stays(&remote, error);
      }
    }
  }
  if (remote.query && !remote.why) {
    PlannedStmt* planned = insert ? PlanHere(ReadFromCte(insert), query_string,
                                             options, params EXPLAIN_ARG)
                                  : stmt;
    Plan** plan = insert ? PlanOfCte(planned) : &planned->planTree;

    if (IsRequired(&remote) || PaysOff(*plan, &remote)) {
      *plan = MakeChoice(*plan, &remote);
      stmt = planned;
    }
  }
  if (remote.why && remote.found.words) {
    ereport(ERROR, errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("the search can't run in SereneDB: %s", remote.why));
  }
  if (remote.why) {
    ereport(remote.own_tables ? NOTICE : DEBUG1,
            errmsg("the query runs in Postgres: %s", remote.why));
  }
  if (remote.needs_values && !params) {
    stmt->planTree->total_cost += disable_cost;
  }
  return stmt;
}

void Close(Connection* connection) {
  PQfinish(connection->pg);
  ReleaseExternalFD();
  pfree(connection->info);
  pfree(connection);
}

static void Release(void* arg) {
  Rows* rows = arg;
  Connection* connection = rows->connection;

  PQclear(rows->result);
  rows->result = NULL;
  rows->connection = NULL;
  if (!connection) {
    return;
  }
  if (PQtransactionStatus(connection->pg) == PQTRANS_IDLE ||
      (PQtransactionStatus(connection->pg) == PQTRANS_INTRANS &&
       PQsendQuery(connection->pg, "ROLLBACK"))) {
    dlist_push_head(&idle, &connection->node);
  } else {
    Close(connection);
  }
}

static bool WaitFor(PGconn* pg, int event, TimestampTz deadline) {
  for (;;) {
    const int ready = WaitLatchOrSocket(
      MyLatch,
      event | WL_LATCH_SET | WL_EXIT_ON_PM_DEATH | (deadline ? WL_TIMEOUT : 0),
      PQsocket(pg),
      deadline
        ? TimestampDifferenceMilliseconds(GetCurrentTimestamp(), deadline)
        : -1,
      PG_WAIT_EXTENSION);

    if (ready & WL_LATCH_SET) {
      ResetLatch(MyLatch);
      CHECK_FOR_INTERRUPTS();
    }
    if (ready & (event | WL_TIMEOUT)) {
      return ready & event;
    }
  }
}

bool AddOption(StringInfo info, const char* name, const char* value) {
  static PQconninfoOption* known;

  if (!known) {
    known = PQconndefaults();
  }
  for (PQconninfoOption* option = known; option && option->keyword; ++option) {
    if (strcmp(option->keyword, name) == 0) {
      appendStringInfo(info, "%s='", name);
      for (; *value; ++value) {
        if (*value == '\'' || *value == '\\') {
          appendStringInfoChar(info, '\\');
        }
        appendStringInfoChar(info, *value);
      }
      appendStringInfoString(info, "' ");
      return true;
    }
  }
  return false;
}

void Pause(long milliseconds) {
  if (WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                milliseconds, PG_WAIT_EXTENSION) &
      WL_LATCH_SET) {
    ResetLatch(MyLatch);
    CHECK_FOR_INTERRUPTS();
  }
}

bool FinishConnecting(PGconn* pg, TimestampTz deadline) {
  PostgresPollingStatusType state = PGRES_POLLING_WRITING;

  while (PQstatus(pg) != CONNECTION_BAD && state != PGRES_POLLING_OK &&
         state != PGRES_POLLING_FAILED) {
    if (!WaitFor(pg,
                 state == PGRES_POLLING_READING ? WL_SOCKET_READABLE
                                                : WL_SOCKET_WRITEABLE,
                 deadline)) {
      return false;
    }
    state = PQconnectPoll(pg);
  }
  return PQstatus(pg) == CONNECTION_OK;
}

static bool IsIdle(PGconn* pg) {
  PGresult* result;

  while ((result = Receive(pg))) {
    PQclear(result);
  }
  return PQtransactionStatus(pg) == PQTRANS_IDLE;
}

static const char* Connect(Rows* rows, TimestampTz deadline) {
  ForeignServer* server = GetForeignServerByName(NAME, false);
  const char* zone = pg_get_timezone_name(session_timezone);
  UserMapping* user;
  StringInfoData info, options;
  ListCell* lc;
  bool trusted, password = false;
  int timeout = 0;
  Connection* connection;
  dlist_mutable_iter it;

  if (!strchr(zone, '/') && strpbrk(zone, "+-0123456789")) {
    return psprintf("SereneDB may read time zone %s differently", zone);
  }
  if (!SearchSysCacheExists2(USERMAPPINGUSERSERVER,
                             ObjectIdGetDatum(GetUserId()),
                             ObjectIdGetDatum(server->serverid)) &&
      !SearchSysCacheExists2(USERMAPPINGUSERSERVER,
                             ObjectIdGetDatum(InvalidOid),
                             ObjectIdGetDatum(server->serverid))) {
    return "the user has no user mapping for server " NAME;
  }
  user = GetUserMapping(GetUserId(), server->serverid);
  trusted = superuser_arg(user->userid);
  initStringInfo(&info);
  initStringInfo(&options);
  appendStringInfoString(
    &info, "keepalives_idle=5 keepalives_interval=5 tcp_user_timeout=10000 ");
  foreach (lc, list_concat_copy(server->options, user->options)) {
    DefElem* option = lfirst_node(DefElem, lc);

    if (strcmp(option->defname, "password_required") == 0) {
      trusted |= !defGetBoolean(option);
    } else if (strcmp(option->defname, "connect_timeout") == 0) {
      timeout = atoi(defGetString(option));
    } else if (strcmp(option->defname, "options") == 0) {
      appendStringInfo(&options, "%s ", defGetString(option));
    } else {
      password |= strcmp(option->defname, "password") == 0;
      AddOption(&info, option->defname, defGetString(option));
    }
  }
  if (!trusted && !password) {
    return "the user mapping has no password";
  }
  appendStringInfo(&options,
                   "-c client_min_messages=error -c TimeZone=%s -c "
                   "DateStyle=ISO -c IntervalStyle=postgres "
                   "-c bytea_output=hex -c extra_float_digits=1 "
                   "-c Calendar=gregorian -c search_path=pg_catalog "
                   "-c default_collation= -c default_order=ascending "
                   "-c default_null_order=nulls_last_on_asc_first_on_desc "
                   "-c integer_division=on -c integer_overflow=error",
                   zone);
  AddOption(&info, "options", options.data);
  AddOption(&info, "client_encoding", "UTF8");
  AddOption(&info, "fallback_application_name", "pg_serenedb");
  dlist_foreach_modify(it, &idle) {
    connection = dlist_container(Connection, node, it.cur);
    if (strcmp(connection->info, info.data) == 0) {
      dlist_delete(it.cur);
      if (PQconsumeInput(connection->pg) && IsIdle(connection->pg)) {
        rows->connection = connection;
        return NULL;
      }
      Close(connection);
    }
  }
  if (!AcquireExternalFD()) {
    return "too many files are open";
  }
  if (!deadline) {
    deadline = TimestampTzPlusMilliseconds(
      GetCurrentTimestamp(),
      INT64CONST(1000) * (timeout > 0       ? timeout
                          : rows->may_start ? kStartSeconds
                                            : kConnectSeconds));
  }
  connection = MemoryContextAllocZero(TopMemoryContext, sizeof(*connection));
  connection->info = MemoryContextStrdup(TopMemoryContext, info.data);
  connection->pg = PQconnectStart(info.data);
  rows->connection = connection;
  if (!FinishConnecting(connection->pg, deadline)) {
    if (PQstatus(connection->pg) != CONNECTION_BAD) {
      return "SereneDB didn't answer in time";
    }
    if (!rows->may_start || GetCurrentTimestamp() >= deadline) {
      return pchomp(PQerrorMessage(connection->pg));
    }
    rows->connection = NULL;
    Close(connection);
    Pause(100);
    AcceptInvalidationMessages();
    return Connect(rows, deadline);
  }
  if (!trusted && !PQconnectionUsedPassword(connection->pg)) {
    rows->connection = NULL;
    Close(connection);
    return "SereneDB didn't ask for the password";
  }
  return NULL;
}

Connection* Open(void) {
  Rows rows = {.may_start = true};
  const char* why = Connect(&rows, 0);

  if (why) {
    if (rows.connection) {
      Close(rows.connection);
    }
    ereport(ERROR, errcode(ERRCODE_CONNECTION_FAILURE),
            errmsg("SereneDB can't be reached: %s", why));
  }
  return rows.connection;
}

static const char* ReadResults(Connection* connection, bool sent,
                               char** value) {
  const char* why = NULL;
  bool empty = false;
  PGresult* result;

  if (!sent) {
    return pchomp(PQerrorMessage(connection->pg));
  }
  while ((result = Receive(connection->pg))) {
    empty |= PQresultStatus(result) == PGRES_TUPLES_OK && !PQntuples(result);
    if (value) {
      *value =
        !empty && PQntuples(result) ? pstrdup(PQgetvalue(result, 0, 0)) : NULL;
    }
    if (!why && PQresultStatus(result) != PGRES_COMMAND_OK &&
        PQresultStatus(result) != PGRES_TUPLES_OK) {
      why = PQresultErrorField(result, PG_DIAG_MESSAGE_PRIMARY);
      why = pstrdup(why ? why : PQresultErrorMessage(result));
    }
    PQclear(result);
  }
  return why;
}

const char* Run(Connection* connection, const char* sql, char** value) {
  return ReadResults(connection, PQsendQuery(connection->pg, sql), value);
}

const char* RunOne(Connection* connection, const char* statement) {
  return ReadResults(
    connection,
    PQsendQueryParams(connection->pg, statement, 0, NULL, NULL, NULL, NULL, 0),
    NULL);
}

const char* WaitForSlot(const char* name, XLogRecPtr target, bool starts) {
  const TimestampTz deadline =
    TimestampTzPlusMilliseconds(GetCurrentTimestamp(), kStartSeconds * 1000);

  do {
    ReplicationSlot* slot = SearchNamedReplicationSlot(name, true);
    XLogRecPtr read = 0;

    if (slot) {
      SpinLockAcquire(&slot->mutex);
      read = slot->data.confirmed_flush;
      SpinLockRelease(&slot->mutex);
    } else if (!starts) {
      return psprintf("there is no replication slot %s", name);
    }
    if (read >= target) {
      return NULL;
    }
    Pause(1);
  } while (GetCurrentTimestamp() < deadline);
  return psprintf("it doesn't read replication slot %s", name);
}

static XLogRecPtr EndOfLog(void) {
#if PG_VERSION_NUM >= 190000
  return GetXLogInsertEndRecPtr();
#else
  const XLogRecPtr end = GetXLogInsertRecPtr();

  if (XLogSegmentOffset(end, wal_segment_size) == SizeOfXLogLongPHD) {
    return end - SizeOfXLogLongPHD;
  }
  return end % XLOG_BLCKSZ == SizeOfXLogShortPHD ? end - SizeOfXLogShortPHD
                                                 : end;
#endif
}

static const char* NotReady(const Rows* rows, const char* why) {
  return rows->slot == slot_name
           ? psprintf("%s %s", why, rows->slot)
           : "SereneDB isn't ready; if this lasts, Postgres's log says why";
}

static const char* CatchUp(Rows* rows, XLogRecPtr target,
                           TimestampTz deadline) {
  static bool gone;
  const TimestampTz give_up =
    deadline ? deadline
             : TimestampTzPlusMilliseconds(
                 GetCurrentTimestamp(),
                 rows->may_start ? kStartSeconds * 1000 : max_wait);

  for (;;) {
    ReplicationSlot* slot = SearchNamedReplicationSlot(rows->slot, true);
    XLogRecPtr confirmed;
    int walsender;
    bool active;

    if (!slot) {
      if (rows->may_start && GetCurrentTimestamp() < give_up) {
        Pause(1);
        continue;
      }
      rows->is_broken = true;
      return NotReady(rows, "there is no replication slot");
    }
    SpinLockAcquire(&slot->mutex);
#if PG_VERSION_NUM >= 190000
    walsender = slot->active_proc == INVALID_PROC_NUMBER
                  ? 0
                  : GetPGProcByNumber(slot->active_proc)->pid;
#else
    walsender = slot->active_pid;
#endif
    active = walsender != 0 && slot->data.database == MyDatabaseId;
    confirmed = slot->data.confirmed_flush;
    SpinLockRelease(&slot->mutex);
    gone &= !active;
    if (active && confirmed >= target) {
      const char* command =
        pgstat_get_backend_current_activity(walsender, false);

      if (!strstr(command, "origin 'none'") &&
          !strstr(command, "CREATE_REPLICATION_SLOT")) {
        return NULL;
      }
      if (!strstr(command, "CREATE_REPLICATION_SLOT")) {
        return psprintf(
          "the subscription on replication slot %s has origin = "
          "none",
          rows->slot);
      }
    }
    if ((gone && deadline) ||
        ((deadline || !active) && GetCurrentTimestamp() >= give_up)) {
      gone = rows->is_broken = !active;
      return active ? "the copy is behind"
                    : NotReady(rows, "SereneDB doesn't read replication slot");
    }
    Pause(1);
  }
}

static const char* ChangedHere(List* tables) {
  ListCell* lc;

  foreach (lc, tables) {
    if (CheckRelationOidLockedByMe(lfirst_oid(lc), RowExclusiveLock, true)) {
      return psprintf("this transaction changed table %s",
                      get_rel_name(lfirst_oid(lc)));
    }
  }
  return NULL;
}

static void Evaluate(void* arg) {
  Rows* rows = arg;
  ExprContext* context = rows->css.ss.ps.ps_ExprContext;
  const int level = UseRemoteFormats();
  ListCell* lc;

  foreach (lc, ((CustomScan*)rows->css.ss.ps.plan)->custom_exprs) {
    const int i = foreach_current_index(lc);
    ExprState* expr =
      ExecInitExprWithParams(lfirst(lc), context->ecxt_param_list_info);
    bool null, varlena;
    const Datum value = ExecEvalExprSwitchContext(expr, context, &null);
    Oid output;

    rows->types[i] = exprType(lfirst(lc));
    getTypeOutputInfo(rows->types[i], &output, &varlena);
    rows->values[i] = null ? NULL : OidOutputFunctionCall(output, value);
  }
  AtEOXact_GUC(true, level);
}

static const char* Send(Rows* rows) {
  CustomScan* plan = (CustomScan*)rows->css.ss.ps.plan;
  PGconn* pg = rows->connection->pg;
  const int n = list_length(plan->custom_exprs);
  const char* why;

  if (n) {
    rows->types = palloc(sizeof(Oid) * n);
    rows->values = palloc(sizeof(char*) * n);
    if ((why = Try(Evaluate, rows))) {
      return why;
    }
  }
  return PQsendQueryParams(pg, strVal(linitial(plan->custom_private)), n,
                           rows->types, rows->values, NULL, NULL, 0) &&
             PQsetSingleRowMode(pg)
           ? NULL
           : pchomp(PQerrorMessage(pg));
}

PGresult* Receive(PGconn* pg) {
  while (PQisBusy(pg)) {
    WaitFor(pg, WL_SOCKET_READABLE, 0);
    if (!PQconsumeInput(pg)) {
      break;
    }
  }
  return PQgetResult(pg);
}

static PGresult* NextResult(Rows* rows) {
  PQclear(rows->result);
  rows->result = NULL;
  return rows->result = Receive(rows->connection->pg);
}

static const char* NotFilled(Rows* rows, List* copies, TimestampTz deadline) {
  StringInfoData publications, tables;
  const char* question;
  ListCell* lc;

  initStringInfo(&publications);
  initStringInfo(&tables);
  foreach (lc, copies) {
    const Oid relid = lfirst_oid(lc);
    const char* publication = PublicationOf(relid);

    if (!publication) {
      return psprintf("table %s has no inverted index", get_rel_name(relid));
    }
    appendStringInfo(&publications, "%s'%s'",
                     foreach_current_index(lc) ? ", " : "", publication);
    appendStringInfo(
      &tables, "%spg_catalog.to_regclass(%s)::oid",
      foreach_current_index(lc) ? ", " : "",
      quote_literal_cstr(quote_qualified_identifier(
        get_namespace_name(get_rel_namespace(relid)), get_rel_name(relid))));
  }
  question = psprintf(
    "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; "
    "SELECT 1 FROM pg_catalog.pg_subscription WHERE subslotname = %s AND "
    "subpublications @> ARRAY[%s]; "
    "SELECT 1 FROM pg_catalog.pg_description WHERE objsubid = 0 AND "
    "description IN (%s) HAVING count(*) = %d; "
    "SELECT 1 FROM pg_catalog.pg_subscription_rel WHERE srsubstate = 'r' AND "
    "srrelid IN (%s) HAVING count(*) = %d",
    quote_literal_cstr(rows->slot), publications.data, publications.data,
    list_length(copies), tables.data, list_length(copies));
  for (;;) {
    char* ready = NULL;
    const char* why = Run(rows->connection, question, &ready);

    if (why) {
      return why;
    }
    if (ready) {
      return NULL;
    }
    if ((why = Run(rows->connection, "ROLLBACK", NULL))) {
      return why;
    }
    why = Run(rows->connection,
              psprintf("SELECT 1 FROM pg_catalog.pg_subscription WHERE "
                       "subslotname = %s",
                       quote_literal_cstr(rows->slot)),
              &ready);
    if (why || (!ready && !rows->may_start)) {
      return why ? why
                 : psprintf(
                     "the role in SereneDB sees no subscription on "
                     "replication slot %s in database %s",
                     rows->slot, PQdb(rows->connection->pg));
    }
    why = Run(
      rows->connection,
      psprintf("SELECT description FROM pg_catalog.pg_description WHERE "
               "objsubid = 0 AND description LIKE 'failed %%' AND objoid IN "
               "(%s)",
               tables.data),
      &ready);
    if (why) {
      return why;
    }
    if (ready) {
      rows->is_broken =
        time(NULL) >=
        strtoll(ready + strlen("failed "), NULL, 10) + kRepairSeconds;
      return "SereneDB couldn't copy the table; its log says why";
    }
    if (GetCurrentTimestamp() >= deadline) {
      rows->is_broken = true;
      return "SereneDB is still filling the index";
    }
    Pause(5);
  }
}

bool IsLocal(const ForeignServer* server) {
  return !OptionOf(server->options, "host") &&
         !OptionOf(server->options, "hostaddr") &&
         !OptionOf(server->options, "service");
}

char* LocalName(const ForeignServer* server) {
  return psprintf(NAME "_%u_%u", MyDatabaseId, server->serverid);
}

const ForeignServer* CreatedLocal(FunctionCallInfo fcinfo) {
  const ForeignServer* server;

  if (!CALLED_AS_EVENT_TRIGGER(fcinfo)) {
    ereport(ERROR, errcode(ERRCODE_E_R_I_E_EVENT_TRIGGER_PROTOCOL_VIOLATED),
            errmsg("pg_serenedb_start can only be called as an event trigger"));
  }
  if (strcmp(castNode(CreateForeignServerStmt,
                      ((EventTriggerData*)fcinfo->context)->parsetree)
               ->servername,
             NAME) != 0) {
    return NULL;
  }
  server = GetForeignServerByName(NAME, false);
  return IsLocal(server) ? server : NULL;
}

static const char* StartOnce(Rows* rows) {
  CustomScan* plan = (CustomScan*)rows->css.ss.ps.plan;
  List* copies = lsecond(plan->custom_private);
  const bool required = boolVal(lthird(plan->custom_private));
  const TimestampTz deadline =
    required ? 0 : TimestampTzPlusMilliseconds(GetCurrentTimestamp(), max_wait);
  const ForeignServer* server;
  const char* why;

  if (!enabled) {
    return "pg_serenedb.enabled is off";
  }
  if (IsInParallelMode()) {
    return "a parallel query calls it";
  }
  if (IsolationUsesXactSnapshot()) {
    return "the transaction is REPEATABLE READ or SERIALIZABLE";
  }
  if (intVal(lfourth(plan->custom_private)) & ~SessionSettings()) {
    return "the time zone or an output format has changed since the query was "
           "planned";
  }
  if ((why = ChangedHere(copies))) {
    return why;
  }
  server = GetForeignServerByName(NAME, false);
  rows->slot = slot_name;
  if (IsLocal(server)) {
    rows->slot = LocalName(server);
    rows->may_start = required;
    StartLocal();
  }
  if (copies) {
    const XLogRecPtr end = EndOfLog();

    XLogFlush(end);
    if ((why = CatchUp(rows, end, deadline))) {
      return why;
    }
  }
  if ((why = Connect(rows, 0)) ||
      (copies && ((why = NotFilled(rows, copies,
                                   TimestampTzPlusMilliseconds(
                                     GetCurrentTimestamp(), max_wait)))))) {
    return why;
  }
  return Send(rows);
}

static const char* Start(Rows* rows) {
  const char* why = StartOnce(rows);

  if (rows->is_broken && !IsLocal(GetForeignServerByName(NAME, false))) {
    StartRepair();
  }
  return why;
}

static void Store(Rows* rows, TupleTableSlot* slot) {
  TupleDesc desc = slot->tts_tupleDescriptor;
  MemoryContext old = MemoryContextSwitchTo(
    rows->css.ss.ps.ps_ExprContext->ecxt_per_tuple_memory);

  if (PQnfields(rows->result) != desc->natts) {
    ereport(ERROR, errcode(ERRCODE_FDW_ERROR),
            errmsg("SereneDB returned %d columns instead of %d",
                   PQnfields(rows->result), desc->natts));
  }
  for (int i = 0; i < desc->natts; ++i) {
    Form_pg_attribute column = TupleDescAttr(desc, i);
    char* value = PQgetvalue(rows->result, 0, i);

    if (column->atttypid == DATEOID && *value == '-' &&
        isdigit((unsigned char)value[1])) {
      const int year = 1 + strtol(value + 1, &value, 10);

      value = psprintf("%04d%s BC", year, value);
    }
    if (rows->is_vector[i] && *value) {
      value[0] = '[';
      value[strlen(value) - 1] = ']';
    }
    slot->tts_isnull[i] = PQgetisnull(rows->result, 0, i);
    slot->tts_values[i] =
      InputFunctionCall(&rows->input[i], slot->tts_isnull[i] ? NULL : value,
                        rows->input_type[i], column->atttypmod);
  }
  MemoryContextSwitchTo(old);
  ExecStoreVirtualTuple(slot);
}

static TupleTableSlot* NextRow(ScanState* node) {
  Rows* rows = (Rows*)node;
  TupleTableSlot* slot = ExecClearTuple(node->ss_ScanTupleSlot);
  ExecStatusType status;

  if (rows->done) {
    return slot;
  }
  status = PQresultStatus(NextResult(rows));
  if (status == PGRES_SINGLE_TUPLE) {
    Store(rows, slot);
    return slot;
  }
  rows->done = true;
  if (status != PGRES_TUPLES_OK) {
    const char* message =
      PQresultErrorField(rows->result, PG_DIAG_MESSAGE_PRIMARY);
    const char* state = PQresultErrorField(rows->result, PG_DIAG_SQLSTATE);

    rows->why = MemoryContextStrdup(
      node->ps.state->es_query_cxt,
      message ? message : pchomp(PQerrorMessage(rows->connection->pg)));
    rows->sqlstate =
      state ? MAKE_SQLSTATE(state[0], state[1], state[2], state[3], state[4])
            : ERRCODE_CONNECTION_FAILURE;
  }
  while (NextResult(rows)) {
  }
  Release(rows);
  return slot;
}

static bool KeepRow(ScanState* node, TupleTableSlot* slot) { return true; }

static TupleTableSlot* ExecRows(CustomScanState* css) {
  return ExecScan(&css->ss, NextRow, KeepRow);
}

static void BeginRows(CustomScanState* css, EState* estate, int eflags) {
  Rows* rows = (Rows*)css;
  TupleDesc desc = css->ss.ss_ScanTupleSlot->tts_tupleDescriptor;

  rows->input = palloc(sizeof(FmgrInfo) * desc->natts);
  rows->input_type = palloc(sizeof(Oid) * desc->natts);
  rows->is_vector = palloc(sizeof(bool) * desc->natts);
  for (int i = 0; i < desc->natts; ++i) {
    Oid input;

    getTypeInputInfo(TupleDescAttr(desc, i)->atttypid, &input,
                     &rows->input_type[i]);
    fmgr_info(input, &rows->input[i]);
    rows->is_vector[i] = IsVector(TupleDescAttr(desc, i)->atttypid);
  }
  rows->cleanup.func = Release;
  rows->cleanup.arg = rows;
  MemoryContextRegisterResetCallback(estate->es_query_cxt, &rows->cleanup);
}

static void EndRows(CustomScanState* css) { Release(css); }

static void RunHere(Choice* choice) {
  CustomScanState* css = &choice->css;
  CustomScan* plan = (CustomScan*)css->ss.ps.plan;
  CustomScan* rows = (CustomScan*)choice->rows->css.ss.ps.plan;
  EState* estate = css->ss.ps.state;
  const bool must_fail =
    choice->started || boolVal(lthird(rows->custom_private));
  MemoryContext old = MemoryContextSwitchTo(estate->es_query_cxt);

  ereport(must_fail ? ERROR : DEBUG1,
          errcode(choice->rows->sqlstate ? choice->rows->sqlstate
                                         : ERRCODE_FDW_ERROR),
          errmsg("the query can't run in SereneDB: %s", choice->rows->why));
  ExecEndNode(choice->remote);
  choice->remote = NULL;
  css->custom_ps = list_make1(
    ExecInitNode(linitial(plan->custom_plans), estate, choice->eflags));
  MemoryContextSwitchTo(old);
}

static void BeginChoice(CustomScanState* css, EState* estate, int eflags) {
  Choice* choice = (Choice*)css;
  CustomScan* plan = (CustomScan*)css->ss.ps.plan;
  const int jit_flags = estate->es_jit_flags;
  PlanState* node;

  css->custom_ps = NIL;
  choice->eflags = eflags;
  choice->started = false;
  estate->es_jit_flags = 0;
  choice->remote = ExecInitNode(lsecond(plan->custom_plans), estate, eflags);
  estate->es_jit_flags = jit_flags;
  for (node = choice->remote; outerPlanState(node);) {
    node = outerPlanState(node);
  }
  choice->rows = (Rows*)node;
  if (!(eflags & EXEC_FLAG_EXPLAIN_ONLY) &&
      (choice->rows->why = Start(choice->rows))) {
    RunHere(choice);
  }
}

static TupleTableSlot* ExecChoice(CustomScanState* css) {
  Choice* choice = (Choice*)css;

  if (choice->remote) {
    TupleTableSlot* row = ExecProcNode(choice->remote);

    if (!choice->rows->why) {
      choice->started = true;
      return row;
    }
    RunHere(choice);
  }
  return ExecProcNode(linitial(css->custom_ps));
}

static void EndChoice(CustomScanState* css) {
  Choice* choice = (Choice*)css;

  if (choice->remote) {
    ExecEndNode(choice->remote);
  }
  if (css->custom_ps) {
    ExecEndNode(linitial(css->custom_ps));
  }
}

static void RescanChoice(CustomScanState* css) {
  EndChoice(css);
  BeginChoice(css, css->ss.ps.state, ((Choice*)css)->eflags);
}

static void ExplainChoice(CustomScanState* css, List* ancestors,
                          ExplainState* es) {
  Rows* rows = ((Choice*)css)->rows;
  CustomScan* plan = (CustomScan*)rows->css.ss.ps.plan;

  ExplainPropertyText("Remote SQL", strVal(linitial(plan->custom_private)), es);
  if (lsecond(((CustomScan*)css->ss.ps.plan)->custom_plans) != plan) {
    ExplainPropertyText("Sorted in", "Postgres", es);
  }
  if (es->analyze) {
    ExplainPropertyText(
      "Ran in", rows->why ? psprintf("Postgres (%s)", rows->why) : "SereneDB",
      es);
  }
}

static Node* CreateState(Size size, const CustomExecMethods* methods) {
  CustomScanState* css = palloc0(size);

  NodeSetTag(css, T_CustomScanState);
  css->methods = methods;
  return (Node*)css;
}

static const CustomExecMethods kChoiceExecMethods = {
  .CustomName = "SereneDB",
  .BeginCustomScan = BeginChoice,
  .ExecCustomScan = ExecChoice,
  .EndCustomScan = EndChoice,
  .ReScanCustomScan = RescanChoice,
  .ExplainCustomScan = ExplainChoice,
};

static const CustomExecMethods kRowsExecMethods = {
  .CustomName = "SereneDB Rows",
  .BeginCustomScan = BeginRows,
  .ExecCustomScan = ExecRows,
  .EndCustomScan = EndRows,
};

static Node* CreateChoice(CustomScan* scan) {
  return CreateState(sizeof(Choice), &kChoiceExecMethods);
}

static Node* CreateRows(CustomScan* scan) {
  return CreateState(sizeof(Rows), &kRowsExecMethods);
}

PGDLLEXPORT void _PG_init(void);

void _PG_init(void) {
  DefineCustomBoolVariable(
    "pg_serenedb.enabled", "Lets queries on copied tables run in SereneDB.",
    NULL, &enabled, true, PGC_USERSET, 0, NULL, NULL, NULL);
  DefineCustomRealVariable(
    "pg_serenedb.min_cost",
    "Sets the estimated cost from which a query runs in SereneDB.", NULL,
    &min_cost, min_cost, 0, DBL_MAX, PGC_USERSET, 0, NULL, NULL, NULL);
  DefineCustomIntVariable("pg_serenedb.max_wait",
                          "Sets how long a query waits for SereneDB to have "
                          "everything committed before it.",
                          NULL, &max_wait, max_wait, 0, INT_MAX, PGC_USERSET,
                          GUC_UNIT_MS, NULL, NULL, NULL);
  DefineCustomStringVariable(
    "pg_serenedb.slot_name",
    "Sets the replication slot that SereneDB's subscription reads.", NULL,
    &slot_name, NAME, PGC_USERSET, 0, NULL, NULL, NULL);
  InitLocal();
  InitSync();
  MarkGUCPrefixReserved("pg_serenedb");
  qsort(same_functions, lengthof(same_functions), sizeof(Oid), oid_cmp);
  RegisterCustomScanMethods(&kChoiceMethods);
  RegisterCustomScanMethods(&kRowsMethods);
  next_planner = planner_hook;
  planner_hook = PlanQuery;
}
