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

#include "inverted.h"

#include <ctype.h>

#include "access/amapi.h"
#include "access/reloptions.h"
#include "access/table.h"
#include "access/transam.h"
#include "catalog/dependency.h"
#include "catalog/index.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_type.h"
#include "commands/extension.h"
#include "commands/vacuum.h"
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/cost.h"
#include "optimizer/optimizer.h"
#include "parser/parse_coerce.h"
#include "parser/parsetree.h"
#include "rewrite/rewriteManip.h"
#include "tsearch/ts_type.h"
#include "tsearch/ts_utils.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/relcache.h"
#include "utils/ruleutils.h"

enum {
  kWords = 1,
  kValues = 2,
  kVectors = 4,
};

typedef struct Level {
  Query* query;
  const struct Level* above;
  Searches* found;
} Level;

typedef struct VectorOptions {
  int32 size;
  int metric;
  int others[8];
} VectorOptions;

static bool IsOfVector(Oid catalog, Oid object) {
  const Oid extension = object < FirstNormalObjectId
                          ? InvalidOid
                          : getExtensionOfObject(catalog, object);

  return OidIsValid(extension) &&
         extension == get_extension_oid("vector", true);
}

bool IsVector(Oid type) {
  Oid cast;

  return IsOfVector(TypeRelationId, type) &&
         find_coercion_pathway(FLOAT4ARRAYOID, type, COERCION_EXPLICIT,
                               &cast) == COERCION_PATH_FUNC;
}

bool IsDistance(const OpExpr* call) {
  return call->opresulttype == FLOAT8OID &&
         IsOfVector(OperatorRelationId, call->opno) &&
         IsVector(exprType(linitial(call->args)));
}

bool IsTextSearch(const OpExpr* call) {
  return call->opfuncid == F_TS_MATCH_TQ || call->opfuncid == F_TS_MATCH_TT;
}

static bool IsBm25(const Node* node) {
  const Oid function =
    IsA(node, FuncExpr) ? ((const FuncExpr*)node)->funcid : InvalidOid;

  return function >= FirstNormalObjectId &&
         get_func_namespace(function) == PG_CATALOG_NAMESPACE &&
         strcmp(get_func_name(function), "bm25") == 0;
}

bool IsScore(const Node* node) {
  return IsBm25(node) && IsA(linitial(((const FuncExpr*)node)->args), Var);
}

static void PrintSearch(const QueryItem* item, const char* words,
                        bool in_quotes, StringInfo text) {
  const QueryOperand* word = &item->qoperand;
  const bool is_word = item->type == QI_VAL;
  const bool is_phrase = is_word || item->qoperator.oper == OP_PHRASE;

  check_stack_depth();
  if ((in_quotes && !is_phrase) || (is_word && word->weight)) {
    ereport(ERROR, errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("SereneDB searches for words without weights, and <-> "
                   "joins only words"));
  }
  if (!in_quotes) {
    appendStringInfoChar(text, is_phrase ? '"' : '(');
  }
  if (is_word) {
    for (int i = 0; i < word->length; ++i) {
      const char c = words[word->distance + i];

      if (!IS_HIGHBIT_SET(c) && !isalnum((unsigned char)c) && c != ' ') {
        appendStringInfoChar(text, '\\');
      }
      appendStringInfoChar(text, c);
    }
    if (word->prefix) {
      appendStringInfoChar(text, '*');
    }
  } else {
    if (item->qoperator.oper != OP_NOT) {
      PrintSearch(item + item->qoperator.left, words, is_phrase, text);
    }
    switch (item->qoperator.oper) {
      case OP_NOT:
        appendStringInfoChar(text, '!');
        break;
      case OP_AND:
        appendStringInfoString(text, " && ");
        break;
      case OP_OR:
        appendStringInfoString(text, " || ");
        break;
      default:
        appendStringInfo(text, " %d-%d ", item->qoperator.distance,
                         item->qoperator.distance);
    }
    PrintSearch(item + 1, words, is_phrase, text);
  }
  if (!in_quotes) {
    appendStringInfoChar(text, is_phrase ? '"' : ')');
  }
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(pg_serenedb_search);

Datum pg_serenedb_search(PG_FUNCTION_ARGS) {
  const TSQuery query = DatumGetTSQuery(DirectFunctionCall1(
    tsqueryin, CStringGetDatum(text_to_cstring(PG_GETARG_TEXT_PP(0)))));
  StringInfoData text;

  if (query->size == 0) {
    PG_RETURN_NULL();
  }
  initStringInfo(&text);
  PrintSearch(GETQUERY(query), GETOPERAND(query), false, &text);
  PG_RETURN_TEXT_P(cstring_to_text_with_len(text.data, text.len));
}

static void CheckMetric(const char* value) {
  static const char* const kMetrics[] = {"l2", "cosine", "ip", "l1"};

  for (int i = 0; value && i < lengthof(kMetrics); ++i) {
    if (strcmp(value, kMetrics[i]) == 0) {
      return;
    }
  }
  if (value) {
    ereport(ERROR, errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("unknown metric \"%s\"", value),
            errdetail("The metrics are l2, cosine, ip and l1."));
  }
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(pg_serenedb_vector_options);

Datum pg_serenedb_vector_options(PG_FUNCTION_ARGS) {
  static const char* const kOptions[] = {
    "m",           "ef_construction", "quant",      "pq_m",
    "rabitq_bits", "nb_bits",         "query_bits", "compression"};
  local_relopts* options = (local_relopts*)PG_GETARG_POINTER(0);

  init_local_reloptions(options, sizeof(VectorOptions));
  add_local_string_reloption(options, "metric", "Distance between vectors",
                             NULL, CheckMetric, NULL,
                             offsetof(VectorOptions, metric));
  for (int i = 0; i < lengthof(kOptions); ++i) {
    add_local_string_reloption(
      options, kOptions[i], "Option of SereneDB's vector index", NULL, NULL,
      NULL, offsetof(VectorOptions, others) + sizeof(int) * i);
  }
  PG_RETURN_VOID();
}

static IndexBuildResult* Build(Relation table, Relation index,
                               IndexInfo* info) {
  IndexBuildResult* result = palloc0(sizeof(*result));

  for (int i = 0; i < info->ii_NumIndexKeyAttrs; ++i) {
    const Form_pg_attribute key = TupleDescAttr(RelationGetDescr(index), i);

    if (!OidIsValid(index_getprocid(index, i + 1, 1))) {
      continue;
    }
    if (!IsVector(key->atttypid) || key->atttypmod < 1) {
      ereport(ERROR, errcode(ERRCODE_DATATYPE_MISMATCH),
              errmsg("a vector index needs a column of type vector(n) or "
                     "halfvec(n), and \"%s\" has type %s",
                     NameStr(key->attname),
                     format_type_with_typemod(key->atttypid, key->atttypmod)));
    }
    if (!((VectorOptions*)RelationGetIndexAttOptions(index, false)[i])
           ->metric) {
      ereport(ERROR, errcode(ERRCODE_INVALID_PARAMETER_VALUE),
              errmsg("the vector index on \"%s\" has no metric",
                     NameStr(key->attname)),
              errhint("Add one, as in hnsw (metric = 'cosine')."));
    }
  }
  if (!IsCopied(RelationGetRelid(table), table->rd_rel->relkind)) {
    ereport(NOTICE,
            errmsg("SereneDB doesn't copy table \"%s\", so queries don't use "
                   "this index",
                   RelationGetRelationName(table)),
            errhint("Add the table to publication " NAME "."));
  }
  result->heap_tuples = -1;
  return result;
}

static void BuildEmpty(Relation index) {}

static bool Insert(Relation index, Datum* values, bool* nulls, ItemPointer row,
                   Relation table, IndexUniqueCheck check, bool unchanged,
                   IndexInfo* info) {
  return false;
}

static IndexBulkDeleteResult* BulkDelete(IndexVacuumInfo* info,
                                         IndexBulkDeleteResult* result,
                                         IndexBulkDeleteCallback callback,
                                         void* state) {
  return NULL;
}

static IndexBulkDeleteResult* CleanUp(IndexVacuumInfo* info,
                                      IndexBulkDeleteResult* result) {
  return NULL;
}

static void EstimateCost(PlannerInfo* root, IndexPath* path, double loops,
                         Cost* startup, Cost* total, Selectivity* selectivity,
                         double* correlation, double* pages) {
  *startup = *total = disable_cost;
  *selectivity = 1;
  *correlation = *pages = 0;
}

static bytea* ReadOptions(Datum options, bool validate) {
  if (validate) {
    ereport(ERROR, errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("an inverted index has no storage parameters"));
  }
  return NULL;
}

static bool Validate(Oid opclass) { return true; }

static IndexScanDesc BeginScan(Relation index, int keys, int orders) {
  elog(ERROR, "index %s can't be scanned in Postgres",
       RelationGetRelationName(index));
}

static void Rescan(IndexScanDesc scan, ScanKey keys, int n_keys, ScanKey orders,
                   int n_orders) {}

static void EndScan(IndexScanDesc scan) {}

static const IndexAmRoutine kInverted = {
  .type = T_IndexAmRoutine,
  .amsupport = 1,
  .amoptsprocnum = 1,
  .amcanmulticol = true,
#if PG_VERSION_NUM >= 160000
  .amsummarizing = true,
#endif
  .ambuild = Build,
  .ambuildempty = BuildEmpty,
  .aminsert = Insert,
  .ambulkdelete = BulkDelete,
  .amvacuumcleanup = CleanUp,
  .amcostestimate = EstimateCost,
  .amoptions = ReadOptions,
  .amvalidate = Validate,
  .ambeginscan = BeginScan,
  .amrescan = Rescan,
  .amendscan = EndScan,
};

PGDLLEXPORT PG_FUNCTION_INFO_V1(pg_serenedb_inverted);

Datum pg_serenedb_inverted(PG_FUNCTION_ARGS) {
#if PG_VERSION_NUM >= 190000
  PG_RETURN_POINTER(&kInverted);
#else
  IndexAmRoutine* method = palloc(sizeof(*method));

  *method = kInverted;
  PG_RETURN_POINTER(method);
#endif
}

static int KindOf(Relation index, int key) {
  if (OidIsValid(index_getprocid(index, key, 1))) {
    return kVectors;
  }
  return index->rd_opcintype[key - 1] == TEXTOID &&
             strcmp(generate_opclass_name(
                      get_index_column_opclass(RelationGetRelid(index), key)),
                    "trigrams") != 0
           ? kWords
           : kValues;
}

static int KindsOfKey(Oid relid, Node* expr) {
  Relation table = table_open(relid, NoLock);
  int kinds = 0;
  ListCell* lc;

  foreach (lc, RelationGetIndexList(table)) {
    Relation index = index_open(lfirst_oid(lc), AccessShareLock);

    if (index->rd_indam->ambuild == Build && index->rd_index->indisvalid) {
      List* expressions = RelationGetIndexExpressions(index);
      int n = 0;

      for (int i = 0; i < index->rd_index->indnkeyatts; ++i) {
        const AttrNumber column = index->rd_index->indkey.values[i];

        if (column ? IsA(expr, Var) && ((Var*)expr)->varattno == column
                   : equal(expr, list_nth(expressions, n++))) {
          kinds |= KindOf(index, i + 1);
        }
      }
    }
    index_close(index, AccessShareLock);
  }
  table_close(table, NoLock);
  return kinds;
}

static Node* OutputOf(Query* query, AttrNumber column, const Level** level) {
  Level* below = palloc(sizeof(*below));
  const TargetEntry* target = get_tle_by_resno(query->targetList, column);

  below->query = query;
  below->above = *level;
  *level = below;
  return target && query->commandType == CMD_SELECT ? (Node*)target->expr
                                                    : NULL;
}

static Node* OriginOf(Node* node, const Level** level) {
  while (node) {
    const Var* var = (const Var*)node;
    const RangeTblEntry* rte;
    List* exprs = NIL;
    ListCell* lc;

    if (IsA(node, RelabelType)) {
      node = (Node*)((RelabelType*)node)->arg;
      continue;
    }
    if (!IsA(node, Var)) {
      return node;
    }
    for (Index n = var->varlevelsup; n; --n) {
      *level = (*level)->above;
    }
    rte = rt_fetch(var->varno, (*level)->query->rtable);
    node = NULL;
    switch (rte->rtekind) {
      case RTE_RELATION:
        return (Node*)var;
      case RTE_SUBQUERY:
        node = OutputOf(rte->subquery, var->varattno, level);
        break;
      case RTE_CTE:
        for (Index n = rte->ctelevelsup; n; --n) {
          *level = (*level)->above;
        }
        foreach (lc, (*level)->query->cteList) {
          CommonTableExpr* cte = lfirst_node(CommonTableExpr, lc);

          if (strcmp(cte->ctename, rte->ctename) == 0) {
            node = OutputOf((Query*)cte->ctequery, var->varattno, level);
            break;
          }
        }
        break;
      case RTE_JOIN:
        exprs = rte->joinaliasvars;
        break;
#if PG_VERSION_NUM >= 180000
      case RTE_GROUP:
        exprs = rte->groupexprs;
        break;
#endif
      default:
        break;
    }
    if (exprs && var->varattno > 0) {
      node = list_nth(exprs, var->varattno - 1);
    }
  }
  return NULL;
}

static int KindsOf(Node* node, const Level* level, const char** name) {
  Node* expr = OriginOf(node, &level);
  const RangeTblEntry* rte;
  int varno;

  if (!bms_get_singleton_member(pull_varnos(NULL, expr), &varno)) {
    return 0;
  }
  rte = rt_fetch(varno, level->query->rtable);
  if (rte->rtekind != RTE_RELATION) {
    return 0;
  }
  if (IsA(expr, Var)) {
    *name = psprintf(
      "column %s",
      get_rte_attribute_name((RangeTblEntry*)rte, ((Var*)expr)->varattno));
  } else {
    expr = copyObject(expr);
    ChangeVarNodes(expr, varno, 1, 0);
    expr = eval_const_expressions(NULL, expr);
  }
  return KindsOfKey(rte->relid, expr);
}

static bool VisitSearches(Node* node, void* context) {
  const Level* level = context;
  Searches* found = level->found;

  if (!node) {
    return false;
  }
  if (IsA(node, Query)) {
    Level below = {(Query*)node, level, found};

    return query_tree_walker((Query*)node, VisitSearches, &below,
                             QTW_IGNORE_JOINALIASES);
  }
  if (IsBm25(node)) {
    found->words = true;
  } else if (IsA(node, OpExpr)) {
    OpExpr* call = (OpExpr*)node;
    const char* name = "an expression";

    if (IsTextSearch(call)) {
      const int kinds = KindsOf(linitial(call->args), level, &name);

      if (!(kinds & kWords)) {
        found->no_words = psprintf(
          "%s has no inverted index with an operator class like english", name);
      } else if (kinds != kWords) {
        found->no_words = psprintf(
          "%s is in another inverted index, which doesn't split it into words",
          name);
      }
      found->words |= kinds & kWords;
    } else if (IsDistance(call)) {
      const int kinds = KindsOf(linitial(call->args), level, &name) |
                        KindsOf(lsecond(call->args), level, &name);

      if (!(kinds & kVectors)) {
        found->no_vectors =
          psprintf("%s has no inverted index with hnsw or ivf", name);
      }
    }
  }
  return expression_tree_walker(node, VisitSearches, context);
}

void FindSearches(Query* query, Searches* found) {
  Level top = {.found = found};

  VisitSearches((Node*)query, &top);
}
