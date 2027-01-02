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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/container/btree_set.h>

#include <iterator>
#include <memory>
#include <ranges>
#include <span>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/relation.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/parser/common_table_expression_info.hpp"
#include "server/parser/query_node/copy.hpp"
#include "server/parser/query_node/delete.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/query_node/merge.hpp"
#include "server/parser/query_node/recursive_cte.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/query_node/set_operation.hpp"
#include "server/parser/query_node/update.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/body_error.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/operator/column_data_get.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/deep_copy.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/insert.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/merge_into.hpp"
#include "server/planner/operator/repeatability.hpp"
#include "server/planner/operator/row_id_handling.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/operator/write.hpp"
#include "server/planner/subquery/recursive_dependent_join_planner.hpp"
#include "server/planner/table_binding.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {

struct BoundCTEData {
  Identifier name;
  CTEMaterialize materialized;
  TableIndex index;
  std::shared_ptr<Binder> child_binder;
  std::shared_ptr<CTEBindState> state;
};

namespace {

using sdb::catalog::LocalRelation;

bool Writes(QueryNodeType type) {
  return type == QueryNodeType::INSERT_QUERY_NODE ||
         type == QueryNodeType::UPDATE_QUERY_NODE ||
         type == QueryNodeType::DELETE_QUERY_NODE ||
         type == QueryNodeType::MERGE_QUERY_NODE;
}

bool HasSideEffects(QueryNodeType type) {
  return Writes(type) || type == QueryNodeType::COPY_QUERY_NODE;
}

void CollectReferences(const LogicalOperator& plan,
                       absl::btree_set<idx_t>& ctes) {
  StackDepth::Check();
  if (plan.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    ctes.insert(downCast<LogicalCTERef>(plan).cte_index.index);
  }
  for (const auto& child : plan.children) {
    CollectReferences(*child, ctes);
  }
  if (plan.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
      plan.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    ctes.erase(downCast<LogicalCTE>(plan).table_index.index);
  }
}

bool HasParameter(const LogicalOperator& plan) {
  return LogicalOperatorVisitor::AnyOperator(
    plan, [](const LogicalOperator& op) {
      return LogicalOperatorVisitor::AnyExpression(
        op, [](const Expression& expr) { return expr.HasParameter(); });
    });
}

bool ReadsKnownData(const LogicalOperator& plan,
                    const sdb::catalog::PlanUses& uses) {
  StackDepth::Check();
  switch (plan.type) {
    case LogicalOperatorType::LOGICAL_GET:
      return absl::c_any_of(
        uses.Data(), [&](const sdb::catalog::UsedData& used) {
          return used.scan == downCast<LogicalGet>(plan).table_index;
        });
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
      return true;
    default:
      return !plan.children.empty() &&
             absl::c_all_of(plan.children, [&](const auto& child) {
               return ReadsKnownData(*child, uses);
             });
  }
}

[[noreturn]] void ThrowNeedsValues(std::string_view source) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("PIVOT cannot discover columns from ", source,
                          ". Specify the values in an IN list."));
}

LogicalWrite* WriteOfTable(LogicalOperator& plan) {
  switch (plan.type) {
    case LogicalOperatorType::LOGICAL_INSERT:
    case LogicalOperatorType::LOGICAL_UPDATE:
    case LogicalOperatorType::LOGICAL_DELETE:
    case LogicalOperatorType::LOGICAL_MERGE_INTO: {
      auto& write = static_cast<LogicalWrite&>(plan);
      return std::holds_alternative<LocalRelation>(write.relation) ? &write
                                                                   : nullptr;
    }
    default:
      return nullptr;
  }
}

void CollectWrites(LogicalOperator& plan, std::span<const TableIndex> indexes,
                   std::vector<LogicalWrite*>& writes) {
  StackDepth::Check();
  if (auto* write = WriteOfTable(plan);
      write && absl::c_linear_search(indexes, write->table_index)) {
    writes.push_back(write);
  }
  for (auto& child : plan.children) {
    CollectWrites(*child, indexes, writes);
  }
}

bool ReachesRows(const LogicalWrite& write) {
  return write.type != LogicalOperatorType::LOGICAL_INSERT ||
         downCast<LogicalInsert>(write).action_type != OnConflictAction::THROW;
}

// Whether a new row may take the key that a row had before the write
bool FreesKeys(const LogicalWrite& write) {
  switch (write.type) {
    case LogicalOperatorType::LOGICAL_UPDATE:
    case LogicalOperatorType::LOGICAL_DELETE:
      return true;
    case LogicalOperatorType::LOGICAL_MERGE_INTO:
      return downCast<LogicalMergeInto>(write).conflict_target.Empty();
    default:
      return false;
  }
}

bool ReachesSharedRows(LogicalOperator& plan) {
  StackDepth::Check();
  const auto* write = WriteOfTable(plan);
  return (write &&
          write->row_id_handling == RowIdHandling::KEEP_FIRST_OF_STATEMENT &&
          ReachesRows(*write)) ||
         absl::c_any_of(plan.children,
                        [](auto& child) { return ReachesSharedRows(*child); });
}

}  // namespace

BoundStatement Binder::BindNode(QueryNode& node) {
  StackDepth::Check();
  return node.cte_map.map.empty() ? BindMain(node) : BindWithCTEs(node);
}

BoundStatement Binder::BindMain(QueryNode& node) {
  switch (node.type) {
    case QueryNodeType::SELECT_NODE:
      return BindNode(downCast<SelectNode>(node));
    case QueryNodeType::RECURSIVE_CTE_NODE:
      return BindNode(downCast<RecursiveCTENode>(node));
    case QueryNodeType::SET_OPERATION_NODE:
      return BindNode(downCast<SetOperationNode>(node));
    case QueryNodeType::UPDATE_QUERY_NODE:
      return BindNode(downCast<UpdateQueryNode>(node));
    case QueryNodeType::DELETE_QUERY_NODE:
      return BindNode(downCast<DeleteQueryNode>(node));
    case QueryNodeType::INSERT_QUERY_NODE:
      return BindNode(downCast<InsertQueryNode>(node));
    case QueryNodeType::MERGE_QUERY_NODE:
      return BindNode(downCast<MergeQueryNode>(node));
    case QueryNodeType::COPY_QUERY_NODE:
      return BindNode(downCast<CopyQueryNode>(node));
    default:
      SDB_UNREACHABLE();
  }
}

IRS_NO_INLINE BoundStatement Binder::BindWithCTEs(QueryNode& node) {
  std::reference_wrapper<Binder> current = *this;
  std::vector<BoundCTEData> ctes;
  const auto first_write = scope->writes.size();
  const absl::Cleanup keep_scans = [&] {
    for (const auto& cte : ctes) {
      Reads().Keep(std::move(cte.state->query.plan));
    }
  };
  idx_t writes = 0;
  for (auto& [name, cte] : node.cte_map.map) {
    const auto type = cte->query_node->type;
    if (HasSideEffects(type) && parent && !cte->is_trigger_generated &&
        !cte->is_at_top_of_body) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(
          "WITH clause containing a ",
          type == QueryNodeType::COPY_QUERY_NODE ? "COPY" : "data-modifying",
          " statement must be at the top level"));
    }
    writes += Writes(type);
    ctes.push_back(current.get().PrepareCTE(name, *cte, !ctes.empty()));
    current = *ctes.back().child_binder;
  }
  auto result = current.get().BindMain(node);
  for (idx_t i = ctes.size(); i > 0; --i) {
    auto& finish = i == 1 ? *this : *ctes[i - 2].child_binder;
    result = finish.FinishCTE(ctes[i - 1], std::move(result));
  }
  const auto& written = GetStatementProperties().writes;
  if (writes > 1 && written && *written != 0) {
    const auto& server = View().Get(*written);
    if (!sdb::catalog::SourceKindOf(server).writes_in_ctes) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Multiple DML statements in a single WITH clause "
                              "are not supported for database ",
                              server.header.name));
    }
  }
  if (scope->writes.size() - first_write > 1) {
    OrderWrites(ctes, first_write, result);
  }
  return result;
}

void Binder::OrderWrites(std::span<const BoundCTEData> ctes, size_t first_write,
                         BoundStatement& statement) {
  std::vector<LogicalWrite*> writes;
  CollectWrites(*statement.plan, std::span{scope->writes}.subspan(first_write),
                writes);
  const auto table_of = [](const LogicalWrite& write) {
    return std::get<LocalRelation>(write.relation).object->header.oid;
  };
  constexpr uint64_t kFreesKeys = 1;
  constexpr uint64_t kReachesRows = 2;
  irs::containers::FlatHashMap<sdb::catalog::Oid, uint64_t> writers;
  for (const auto* write : writes) {
    auto& of_table = writers[table_of(*write)];
    of_table = (of_table + kReachesRows * ReachesRows(*write)) |
               (kFreesKeys * FreesKeys(*write));
  }
  std::erase_if(writes, [&](LogicalWrite* write) {
    const auto of_table = writers.find(table_of(*write))->second;
    if ((of_table & kFreesKeys) != 0 && !ReachesRows(*write)) {
      write->row_id_handling = RowIdHandling::KEEP_FIRST_OF_STATEMENT;
    }
    return of_table < 2 * kReachesRows;
  });
  if (writes.empty()) {
    return;
  }
  for (auto* write : writes) {
    write->row_id_handling = RowIdHandling::KEEP_FIRST_OF_STATEMENT;
  }

  struct Part {
    std::unique_ptr<LogicalOperator> plan;
    TableIndex index;
    absl::btree_set<idx_t> reads;
    bool placed = false;
  };
  RecursiveDependentJoinPlanner::Plan(*this, statement.plan);
  std::vector<Part> parts;
  parts.reserve(ctes.size() + 1);
  const auto add = [&](std::unique_ptr<LogicalOperator> plan, TableIndex index,
                       const LogicalOperator& body) {
    auto& part =
      parts.emplace_back(Part{.plan = std::move(plan), .index = index});
    CollectReferences(body, part.reads);
  };
  auto rest = std::move(statement.plan);
  for (const auto& cte : ctes) {
    if (rest->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
        downCast<LogicalMaterializedCTE>(*rest).table_index == cte.index) {
      auto plan = std::exchange(rest, std::move(rest->children[1]));
      const auto& body = *plan->children[0];
      add(std::move(plan), cte.index, body);
    }
  }
  const bool main_reaches_rows = ReachesSharedRows(*rest);
  const auto& body = *rest;
  add(std::move(rest), GenerateTableIndex(), body);
  auto& main = parts.back();

  std::vector<Part*> order;
  order.reserve(parts.size());
  const auto place_read = [&](this const auto& place_read,
                              const Part& reader) -> void {
    for (auto& part : parts) {
      if (reader.reads.contains(part.index.index) &&
          !std::exchange(part.placed, true)) {
        place_read(part);
        order.push_back(&part);
      }
    }
  };
  const auto place = [&](Part& part) {
    if (!std::exchange(part.placed, true)) {
      place_read(part);
      order.push_back(&part);
    }
  };
  place_read(main);
  if (main_reaches_rows) {
    place(main);
  }
  for (size_t i = parts.size() - 1; i-- != 0;) {
    place(parts[i]);
  }
  place(main);

  if (order.back() == &main) {
    order.pop_back();
    statement.plan = std::move(main.plan);
  } else {
    statement.plan = std::make_unique<LogicalCTERef>(
      GenerateTableIndex(), main.index, statement.types, statement.names);
  }
  for (auto* part : order | std::views::reverse) {
    if (part == &main) {
      statement.plan = std::make_unique<LogicalMaterializedCTE>(
        Identifier{"statement"}, main.index, statement.types.size(),
        std::move(main.plan), std::move(statement.plan),
        CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
    } else {
      part->plan->children[1] = std::move(statement.plan);
      statement.plan = std::move(part->plan);
    }
  }
}

CTEBindState::CTEBindState(Binder& parent_binder,
                           CommonTableExpressionInfo& cte)
  : parent_binder{parent_binder},
    cte{cte},
    active_binder_count{parent_binder.GetEnclosingScopes().size()} {}

void CTEBindState::Bind(CTEBinding& binding) {
  query_binder = Binder::CreateBinder(parent_binder.context, parent_binder);
  if (cte.trigger) {
    query_binder->HideScopes();
    query_binder->EnterTrigger(*cte.trigger);
  }
  const auto scopes = parent_binder.SaveScopesAfter(active_binder_count);
  query_binder->bind_context.AddCTEBinding(
    binding.GetIndex(), binding.GetAlias(), {}, {},
    cte.is_recursive ? CTEType::OUTSIDE_RECURSIVE_TERM
                     : CTEType::CANNOT_BE_REFERENCED);

  auto& properties = parent_binder.GetStatementProperties();
  const auto return_type = properties.return_type;
  const auto bind = [&] { return query_binder->Bind(*cte.query_node); };
  query = cte.trigger ? InBody(*cte.trigger, bind) : bind();
  properties.return_type = return_type;
  parent_binder.RestoreScopes(scopes);

  types = query.types;
  if (cte.rows_of != 0) {
    query.sources.resize(query.names.size());
    for (idx_t i = 0; i < query.sources.size(); ++i) {
      query.sources[i].node = cte.rows_of;
      query.sources[i].position = static_cast<uint32_t>(i);
    }
    binding.node = cte.rows_of;
  }
  names = AliasColumnNames(binding.GetAlias(), NamesOf(query), cte.aliases, 0,
                           "WITH query");
  parent_binder.NotePositions(query.sources, cte.aliases.size());
}

BoundCTEData Binder::PrepareCTE(const Identifier& ctename,
                                CommonTableExpressionInfo& statement,
                                bool continues_chain) {
  SDB_ASSERT(statement.query_node);
  BoundCTEData result{
    .name = ctename,
    .materialized = statement.materialized,
    .index = GenerateTableIndex(),
    .child_binder = CreateBinder(context, this),
    .state = std::make_shared<CTEBindState>(*this, statement),
  };
  auto cte = std::make_unique<CTEBinding>(ctename, result.state, result.index);
  cte->trigger_generated = statement.is_trigger_generated;
  auto& binding = *cte;
  auto& child = *result.child_binder;
  child.bind_context.AddCTEBinding(std::move(cte));
  if (continues_chain) {
    SDB_ASSERT(cte_chain);
    child.cte_chain = cte_chain;
    child.cte_chain_position = cte_chain_position + 1;
  } else {
    child.cte_chain = std::make_shared<CTEChain>(child);
  }
  child.cte_chain->bindings[ctename].push_back(
    {child.cte_chain_position, binding});
  global_binder_state->open_ctes.try_emplace(
    result.index, OpenCTE{.name = ctename, .state = *result.state});
  return result;
}

std::unique_ptr<LogicalOperator> Binder::WithOpenCTEs(
  std::unique_ptr<LogicalOperator> plan) {
  RecursiveDependentJoinPlanner::Plan(*this, plan);
  absl::btree_set<idx_t> references;
  CollectReferences(*plan, references);
  while (!references.empty()) {
    const auto last = std::prev(references.end());
    const TableIndex index{*last};
    references.erase(last);
    const auto known = global_binder_state->open_ctes.find(index);
    if (known == global_binder_state->open_ctes.end()) {
      ThrowNeedsValues("the recursive term of a WITH query");
    }
    const auto name = known->second.name;
    auto& state = known->second.state.get();
    if (HasSideEffects(state.cte.query_node->type)) {
      ThrowNeedsValues("a data-modifying or COPY CTE");
    }
    if (!state.query_binder->correlated_columns.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("PIVOT is not supported in correlated subqueries yet"));
    }
    const auto materialized = state.cte.materialized;
    auto definition = ReadAgain(
      state.query, materialized == CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
    CollectReferences(*definition, references);
    plan = std::make_unique<LogicalMaterializedCTE>(
      name, index, state.query.types.size(), std::move(definition),
      std::move(plan), materialized);
  }
  if (HasParameter(*plan)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("PIVOT statements with pivot elements extracted from the data "
              "cannot have parameters in their source"),
      ERR_HINT("Specify the values in an IN list."));
  }
  return plan;
}

static bool ReadsSource(const LogicalOperator& op) {
  return LogicalOperatorVisitor::AnyOperator(op, [](const LogicalOperator& op) {
    if (op.type != LogicalOperatorType::LOGICAL_GET) {
      return false;
    }
    const auto& get = downCast<LogicalGet>(op);
    return !get.GetTable() &&
           get.function.stability == FunctionStability::CONSISTENT_WITHIN_QUERY;
  });
}

void Binder::DependOnRows(LogicalOperator& source) {
  if (auto* uses = sdb::ConnectionContext::Get(context).Uses();
      uses && ReadsKnownData(source, *uses) &&
      LogicalSubtreeIsRepeatable(source) && !ReadsSource(source)) {
    uses->DependsOnData();
  } else {
    SetAlwaysRequireRebind();
  }
}

std::unique_ptr<LogicalOperator> Binder::ReadAgain(BoundStatement& rows,
                                                   bool once) {
  RecursiveDependentJoinPlanner::Plan(*this, rows.plan);
  const bool kept = rows.plan->type == LogicalOperatorType::LOGICAL_CHUNK_GET;
  if (kept || (!once && LogicalSubtreeIsRepeatable(*rows.plan) &&
               !ReadsSource(*rows.plan))) {
    if (auto copy = LogicalOperatorDeepCopy{*this}.TryDeepCopy(
          *rows.plan, PlanCopyRows::MAY_DIFFER)) {
      return copy;
    }
  }
  const auto index = rows.plan->GetRootIndex();
  const auto found = ReadNow(
                       {
                         .plan = std::move(rows.plan),
                         .types = rows.types,
                         .names = rows.names,
                       },
                       [&](BoundStatement query) -> PlanningRead {
                         const auto result =
                           sdb::ConnectionContext::Get(context).RunBound(
                             *this, std::move(query));
                         return {.rows = result->TakeCollection()};
                       })
                       .rows;
  rows.plan = std::make_unique<LogicalColumnDataGet>(index, rows.types, found);
  return std::make_unique<LogicalColumnDataGet>(GenerateTableIndex(),
                                                rows.types, found);
}

BoundStatement Binder::FinishCTE(BoundCTEData& cte, BoundStatement&& child) {
  global_binder_state->open_ctes.erase(cte.index);
  auto& state = *cte.state;
  const bool used =
    state.IsBound() || HasSideEffects(state.cte.query_node->type);
  if (!state.IsBound() && (used || GetRecorder())) {
    CTEBinding unused{cte.name, cte.state, cte.index};
    state.Bind(unused);
  }
  if (!used) {
    MoveCorrelatedExpressions(*cte.child_binder);
    return std::move(child);
  }
  cte.child_binder->MergeCorrelatedColumns(
    state.query_binder->correlated_columns);

  BoundStatement result{
    .types = std::move(child.types),
    .names = std::move(child.names),
    .sources = std::move(child.sources),
  };
  MoveCorrelatedExpressions(*cte.child_binder);
  MoveCorrelatedExpressions(*state.query_binder);
  result.plan = std::make_unique<LogicalMaterializedCTE>(
    cte.name, cte.index, state.query.types.size(), std::move(state.query.plan),
    std::move(child.plan), cte.materialized);
  return result;
}

}  // namespace duckdb
