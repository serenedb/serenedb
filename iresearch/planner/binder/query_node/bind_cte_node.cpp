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

#include <ranges>
#include <utility>

#include "catalog/source.h"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/common_table_expression_info.hpp"
#include "iresearch/parser/query_node/list.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/body_error.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/system_compiler.hpp"

namespace duckdb {

struct BoundCTEData {
  Identifier name;
  CTEMaterialize materialized;
  TableIndex index;
  std::shared_ptr<Binder> child_binder;
  std::shared_ptr<CTEBindState> state;
};

namespace {

bool Writes(QueryNodeType type) {
  return type == QueryNodeType::INSERT_QUERY_NODE ||
         type == QueryNodeType::UPDATE_QUERY_NODE ||
         type == QueryNodeType::DELETE_QUERY_NODE ||
         type == QueryNodeType::MERGE_QUERY_NODE;
}

bool HasSideEffects(QueryNodeType type) {
  return Writes(type) || type == QueryNodeType::COPY_QUERY_NODE;
}

}  // namespace

BoundStatement Binder::BindNode(QueryNode& node) {
  StackDepth::Check();
  std::reference_wrapper<Binder> current = *this;
  std::vector<BoundCTEData> ctes;
  idx_t writes = 0;
  for (auto& [name, cte] : node.cte_map.map) {
    const auto type = cte->query_node->type;
    if (HasSideEffects(type) && parent && !cte->is_trigger_generated) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("WITH clause containing a ",
                              type == QueryNodeType::COPY_QUERY_NODE
                                ? "COPY"
                                : "data-modifying",
                              " statement must be at the top level"));
    }
    writes += Writes(type);
    ctes.push_back(current.get().PrepareCTE(name, *cte, !ctes.empty()));
    current = *ctes.back().child_binder;
  }
  auto result = [&] {
    auto& binder = current.get();
    switch (node.type) {
      case QueryNodeType::SELECT_NODE:
        return binder.BindNode(node.Cast<SelectNode>());
      case QueryNodeType::RECURSIVE_CTE_NODE:
        return binder.BindNode(node.Cast<RecursiveCTENode>());
      case QueryNodeType::SET_OPERATION_NODE:
        return binder.BindNode(node.Cast<SetOperationNode>());
      case QueryNodeType::UPDATE_QUERY_NODE:
        return binder.BindNode(node.Cast<UpdateQueryNode>());
      case QueryNodeType::DELETE_QUERY_NODE:
        return binder.BindNode(node.Cast<DeleteQueryNode>());
      case QueryNodeType::INSERT_QUERY_NODE:
        return binder.BindNode(node.Cast<InsertQueryNode>());
      case QueryNodeType::MERGE_QUERY_NODE:
        return binder.BindNode(node.Cast<MergeQueryNode>());
      case QueryNodeType::COPY_QUERY_NODE:
        return binder.BindNode(node.Cast<CopyQueryNode>());
      default:
        SDB_UNREACHABLE();
    }
  }();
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
  return result;
}

CTEBindState::CTEBindState(Binder& parent_binder,
                           CommonTableExpressionInfo& cte)
  : parent_binder{parent_binder},
    cte{cte},
    active_binder_count{parent_binder.GetEnclosingScopes().size()} {}

CTEBindState::~CTEBindState() = default;

void CTEBindState::Bind(CTEBinding& binding) {
  query_binder = Binder::CreateBinder(parent_binder.context, parent_binder);
  if (cte.trigger) {
    query_binder->EnterTrigger(*cte.trigger);
  }
  const auto scopes = parent_binder.SaveScopesAfter(active_binder_count);
  query_binder->bind_context.AddCTEBinding(
    binding.GetIndex(), binding.GetAlias(), {}, {},
    CTEType::CANNOT_BE_REFERENCED);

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
  names = AliasColumnNames(binding.GetAlias(), NamesOf(query), cte.aliases);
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
  auto cte =
    std::make_unique<CTEBinding>(ctename, result.state, result.index);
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
  return result;
}

BoundStatement Binder::FinishCTE(BoundCTEData& cte, BoundStatement child) {
  auto& state = *cte.state;
  const bool used =
    state.IsBound() || HasSideEffects(state.cte.query_node->type);
  if (!state.IsBound() && (used || GetRecorder())) {
    CTEBinding unused{cte.name, cte.state, cte.index};
    state.Bind(unused);
  }
  if (!used) {
    MoveCorrelatedExpressions(*cte.child_binder);
    return child;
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
    cte.name, cte.index, result.types.size(), std::move(state.query.plan),
    std::move(child.plan), cte.materialized);
  return result;
}

}  // namespace duckdb
