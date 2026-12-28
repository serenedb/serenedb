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

#include "connector/optimizer/plan_index.hpp"

#include <absl/algorithm/container.h>

#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/operator/logical_cteref.hpp>
#include <iresearch/planner/operator/logical_empty_result.hpp>
#include <iresearch/planner/operator/logical_join.hpp>
#include <iresearch/planner/operator/logical_materialized_cte.hpp>
#include <iresearch/planner/operator/logical_set_operation.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <optional>

namespace sdb::optimizer {
namespace {

bool PadsWithNulls(const duckdb::LogicalOperator& op, size_t child) {
  switch (op.type) {
    case duckdb::LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
      return true;
    case duckdb::LogicalOperatorType::LOGICAL_JOIN:
    case duckdb::LogicalOperatorType::LOGICAL_DELIM_JOIN:
    case duckdb::LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case duckdb::LogicalOperatorType::LOGICAL_ANY_JOIN:
    case duckdb::LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case duckdb::LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
      break;
    default:
      return false;
  }
  const auto join_type =
    irs::utils::downCast<duckdb::LogicalJoin>(op).join_type;
  return child == 0 ? duckdb::IsRightOuterJoin(join_type)
                    : duckdb::IsLeftOuterJoin(join_type) ||
                        join_type == duckdb::JoinType::SINGLE;
}

bool BelowNullPadding(const duckdb::LogicalOperator& op,
                      duckdb::TableIndex target, bool padded) {
  if (op.type == duckdb::LogicalOperatorType::LOGICAL_GET) {
    return padded &&
           irs::utils::downCast<duckdb::LogicalGet>(op).table_index == target;
  }
  for (size_t i = 0; i != op.children.size(); ++i) {
    if (BelowNullPadding(*op.children[i], target,
                         padded || PadsWithNulls(op, i))) {
      return true;
    }
  }
  return false;
}

std::optional<duckdb::ColumnBinding> ExposeColumn(
  duckdb::LogicalOperator& op, duckdb::ColumnBinding column,
  std::string_view name, const duckdb::LogicalType& type) {
  if (op.type == duckdb::LogicalOperatorType::LOGICAL_GET &&
      irs::utils::downCast<duckdb::LogicalGet>(op).table_index ==
        column.table_index) {
    return column;
  }
  std::optional<duckdb::ColumnBinding> below;
  for (const auto& child : op.children) {
    below = ExposeColumn(*child, column, name, type);
    if (below) {
      break;
    }
  }
  if (!below || op.type != duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
    return below;
  }
  auto& projection = irs::utils::downCast<duckdb::LogicalProjection>(op);
  auto& expressions = projection.expressions;
  const auto it = absl::c_find_if(expressions, [&](const auto& e) {
    return e->GetExpressionType() == duckdb::ExpressionType::BOUND_COLUMN_REF &&
           irs::utils::downCast<duckdb::BoundColumnRefExpression>(*e)
               .Binding() == *below;
  });
  const auto index = static_cast<duckdb::idx_t>(it - expressions.begin());
  if (it == expressions.end()) {
    expressions.push_back(std::make_unique<duckdb::BoundColumnRefExpression>(
      duckdb::Identifier{name}, type, *below));
    if (!projection.types.empty()) {
      projection.types.push_back(type);
    }
  }
  return duckdb::ColumnBinding{projection.table_index,
                               duckdb::ProjectionIndex{index}};
}

}  // namespace

duckdb::column_t PrimaryColumn(duckdb::ColumnBinding binding,
                               const duckdb::LogicalGet& get) {
  if (binding.table_index != get.table_index) {
    return duckdb::DConstants::INVALID_INDEX;
  }
  const auto col_idx = binding.column_index.GetIndex();
  const auto& column_ids = get.GetColumnIds();
  if (col_idx >= column_ids.size() || !column_ids[col_idx].HasPrimaryIndex()) {
    return duckdb::DConstants::INVALID_INDEX;
  }
  return column_ids[col_idx].GetPrimaryIndex();
}

connector::ScanBindData* SearchBindOf(duckdb::LogicalOperator& op) {
  if (op.type != duckdb::LogicalOperatorType::LOGICAL_GET) {
    return nullptr;
  }
  auto& get = irs::utils::downCast<duckdb::LogicalGet>(op);
  return connector::IsSereneDBScan(get)
           ? &irs::utils::downCast<connector::ScanBindData>(*get.bind_data)
           : nullptr;
}

PlannedScan::PlannedScan(duckdb::LogicalGet& get)
  : _get{&get},
    _bind{&irs::utils::downCast<connector::ScanBindData>(*get.bind_data)} {}

connector::ColumnId PlannedScan::IdAt(duckdb::idx_t get_column) const {
  return IdOf({_get->table_index, duckdb::ProjectionIndex{get_column}});
}

connector::ColumnId PlannedScan::IdOf(duckdb::ColumnBinding binding) const {
  const auto bind_column = PrimaryColumn(binding, *_get);
  return bind_column < _bind->columns.ids.size()
           ? _bind->columns.ids[bind_column]
           : connector::kInvalidColumnId;
}

std::span<const connector::ColumnId> PlannedScan::Ids() {
  Index();
  return _ids;
}

duckdb::idx_t PlannedScan::GetColumnOf(duckdb::idx_t bind_column) {
  Index();
  return bind_column < _get_columns.size() ? _get_columns[bind_column]
                                           : duckdb::DConstants::INVALID_INDEX;
}

AppendedColumn PlannedScan::Append(connector::ColumnId id,
                                   const duckdb::LogicalType& type,
                                   std::string_view name) {
  const auto column = AppendColumn(id, type, name);
  if (_indexed) {
    _columns_by_id.try_emplace(id, column.get_column);
  }
  return column;
}

duckdb::idx_t PlannedScan::Ensure(connector::ColumnId id,
                                  const duckdb::LogicalType& type,
                                  std::string_view name) {
  SDB_ASSERT(id != connector::kInvalidColumnId);
  Index();
  const auto [it, inserted] = _columns_by_id.try_emplace(id);
  if (inserted) {
    it->second = AppendColumn(id, type, name).get_column;
  }
  return it->second;
}

AppendedColumn PlannedScan::AppendColumn(connector::ColumnId id,
                                         const duckdb::LogicalType& type,
                                         std::string_view name) {
  auto& get = *_get;
  auto& columns = _bind->columns;
  const auto bind_column = columns.ids.size();
  columns.ids.push_back(id);
  columns.types.push_back(type);
  get.returned_types.push_back(type);
  get.names.emplace_back(name);
  const auto get_column = get.GetColumnIds().size();
  const auto projection = get.AddColumnId(bind_column);
  if (!get.projection_ids.empty()) {
    get.projection_ids.push_back(projection);
  }
  get.types.push_back(type);
  if (_indexed) {
    SDB_ASSERT(_get_columns.size() == bind_column);
    _ids.push_back(id);
    _get_columns.push_back(get_column);
  }
  return {.bind_column = bind_column, .get_column = get_column};
}

void PlannedScan::Index() {
  if (_indexed) {
    return;
  }
  _indexed = true;
  const auto& columns = _get->GetColumnIds();
  _ids.reserve(columns.size());
  _get_columns.assign(_bind->columns.ids.size(),
                      duckdb::DConstants::INVALID_INDEX);
  for (duckdb::idx_t get_column = 0; get_column != columns.size();
       ++get_column) {
    const auto id = IdAt(get_column);
    _ids.push_back(id);
    if (id == connector::kInvalidColumnId) {
      continue;
    }
    auto& first = _get_columns[columns[get_column].GetPrimaryIndex()];
    if (first == duckdb::DConstants::INVALID_INDEX) {
      first = get_column;
    }
    _columns_by_id.try_emplace(id, get_column);
  }
}

PlanIndex::PlanIndex(duckdb::LogicalOperator& root) { Visit(root, false); }

PlannedScan* PlanIndex::Scan(duckdb::TableIndex index) {
  const auto it = _producers.find(index.index);
  return it == _producers.end() ? nullptr : it->second.scan;
}

const duckdb::LogicalProjection* PlanIndex::Projection(
  duckdb::TableIndex index) const {
  const auto it = _producers.find(index.index);
  return it == _producers.end() ? nullptr : it->second.projection;
}

ForwardedBinding PlanIndex::Walk(duckdb::ColumnBinding binding) const {
  while (const auto* projection = Projection(binding.table_index)) {
    const auto column = binding.column_index.GetIndex();
    if (column >= projection->expressions.size()) {
      break;
    }
    const auto& forwarded = *projection->expressions[column];
    if (forwarded.GetExpressionType() !=
        duckdb::ExpressionType::BOUND_COLUMN_REF) {
      return {binding, &forwarded};
    }
    binding = irs::utils::downCast<duckdb::BoundColumnRefExpression>(forwarded)
                .Binding();
  }
  return {binding, nullptr};
}

ScanColumn PlanIndex::Column(duckdb::ColumnBinding binding) {
  const auto [resolved, computed] = Walk(binding);
  return {Scan(resolved.table_index), resolved,
          duckdb::DConstants::INVALID_INDEX, computed};
}

ScanColumn PlanIndex::ColumnThroughCtes(duckdb::ColumnBinding binding,
                                        duckdb::idx_t cte_ref) {
  for (;;) {
    const auto [resolved, computed] = Walk(binding);
    const auto ref = _cte_refs.find(resolved.table_index.index);
    if (ref == _cte_refs.end()) {
      const auto set_operation = _unions.find(resolved.table_index.index);
      return {Scan(resolved.table_index), resolved, cte_ref, computed,
              set_operation == _unions.end() ? nullptr : set_operation->second};
    }
    if (cte_ref == duckdb::DConstants::INVALID_INDEX) {
      cte_ref = ref->first;
    }
    const auto definition = _cte_definitions.find(ref->second);
    if (definition == _cte_definitions.end()) {
      return {nullptr, resolved, cte_ref};
    }
    const auto bindings = definition->second->GetColumnBindings();
    const auto column = resolved.column_index.GetIndex();
    SDB_ASSERT(column < bindings.size());
    binding = bindings[column];
  }
}

bool PlanIndex::NullPadded(const duckdb::LogicalOperator& op,
                           const PlannedScan& scan) const {
  const auto index = scan.Get().table_index;
  const auto it = _producers.find(index.index);
  SDB_ASSERT(it != _producers.end() && it->second.scan == &scan);
  return it->second.padded && BelowNullPadding(op, index, false);
}

duckdb::ColumnBinding PlanIndex::Expose(duckdb::TableIndex anchor,
                                        const PlannedScan& scan,
                                        duckdb::idx_t get_column,
                                        std::string_view name,
                                        const duckdb::LogicalType& type) {
  if (anchor == scan.Get().table_index) {
    return {anchor, duckdb::ProjectionIndex{get_column}};
  }
  const auto it = _producers.find(anchor.index);
  SDB_ASSERT(it != _producers.end() && it->second.projection);
  return Expose(*it->second.projection, scan, get_column, name, type);
}

duckdb::ColumnBinding PlanIndex::Expose(duckdb::LogicalOperator& op,
                                        const PlannedScan& scan,
                                        duckdb::idx_t get_column,
                                        std::string_view name,
                                        const duckdb::LogicalType& type) {
  const auto binding = ExposeColumn(
    op, {scan.Get().table_index, duckdb::ProjectionIndex{get_column}}, name,
    type);
  SDB_ASSERT(binding);
  return *binding;
}

void PlanIndex::Add(duckdb::LogicalOperator& op) { Register(op, true); }

void PlanIndex::AddTree(duckdb::LogicalOperator& op) { Visit(op, true); }

void PlanIndex::Visit(duckdb::LogicalOperator& op, bool padded) {
  Register(op, padded);
  for (size_t i = 0; i != op.children.size(); ++i) {
    Visit(*op.children[i], padded || PadsWithNulls(op, i));
  }
}

void PlanIndex::Register(duckdb::LogicalOperator& op, bool padded) {
  switch (op.type) {
    case duckdb::LogicalOperatorType::LOGICAL_GET:
      AddScan(irs::utils::downCast<duckdb::LogicalGet>(op), padded);
      return;
    case duckdb::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
      _cte_definitions.try_emplace(
        irs::utils::downCast<duckdb::LogicalMaterializedCTE>(op)
          .table_index.index,
        op.children[0].get());
      return;
    case duckdb::LogicalOperatorType::LOGICAL_CTE_REF: {
      const auto& ref = irs::utils::downCast<duckdb::LogicalCTERef>(op);
      _cte_refs.try_emplace(ref.table_index.index, ref.cte_index.index);
      return;
    }
    case duckdb::LogicalOperatorType::LOGICAL_UNION:
      _unions.try_emplace(
        irs::utils::downCast<duckdb::LogicalSetOperation>(op).table_index.index,
        &op);
      return;
    case duckdb::LogicalOperatorType::LOGICAL_EMPTY_RESULT:
      for (const auto& binding :
           irs::utils::downCast<duckdb::LogicalEmptyResult>(op).bindings) {
        _emptied.insert(binding.table_index.index);
      }
      return;
    case duckdb::LogicalOperatorType::LOGICAL_PROJECTION:
      break;
    default:
      return;
  }
  auto& projection = irs::utils::downCast<duckdb::LogicalProjection>(op);
  PlannedScan* scan = nullptr;
  if (projection.children.size() == 1 &&
      projection.children[0]->type ==
        duckdb::LogicalOperatorType::LOGICAL_GET) {
    scan =
      AddScan(irs::utils::downCast<duckdb::LogicalGet>(*projection.children[0]),
              padded);
  }
  _producers.try_emplace(projection.table_index.index,
                         Producer{.projection = &projection, .scan = scan});
}

PlannedScan* PlanIndex::AddScan(duckdb::LogicalGet& get, bool padded) {
  if (!connector::IsSereneDBScan(get)) {
    return nullptr;
  }
  const auto [it, inserted] = _producers.try_emplace(get.table_index.index);
  if (inserted) {
    auto& scan = _scans.emplace_back(get);
    _stores_expressions =
      _stores_expressions || scan.Bind().relation.config->StoresExpressions();
    it->second = {.scan = &scan, .padded = padded};
  }
  SDB_ASSERT(it->second.scan && &it->second.scan->Get() == &get);
  return it->second.scan;
}

}  // namespace sdb::optimizer
