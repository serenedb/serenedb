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

#include <iresearch/function/aggregate/distributive_functions.hpp>
#include <iresearch/function/builtin_function_lookup.hpp>
#include <iresearch/function/function_binder.hpp>
#include <iresearch/planner/expression/bound_aggregate_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/operator/logical_cteref.hpp>
#include <iresearch/planner/operator/logical_empty_result.hpp>
#include <iresearch/planner/operator/logical_join.hpp>
#include <iresearch/planner/operator/logical_materialized_cte.hpp>
#include <iresearch/planner/operator/logical_set_operation.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <optional>
#include <ranges>

namespace sdb::optimizer {
namespace {

bool PadsWithNulls(const duckdb::LogicalOperator& op, size_t child) {
  switch (op.type) {
    case duckdb::LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
      return true;
    case duckdb::LogicalOperatorType::LOGICAL_JOIN:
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

const duckdb::Expression& CarriedValue(const duckdb::Expression& expr) {
  const auto& children =
    irs::utils::downCast<duckdb::BoundAggregateExpression>(expr).GetChildren();
  SDB_ASSERT(!children.empty());
  return *children[0];
}

bool Shows(const duckdb::Expression& expr, duckdb::ColumnBinding column) {
  return expr.GetExpressionType() == duckdb::ExpressionType::BOUND_COLUMN_REF &&
         irs::utils::downCast<duckdb::BoundColumnRefExpression>(expr)
             .Binding() == column;
}

duckdb::ColumnBinding ShowThrough(
  duckdb::LogicalProjection& projection,
  std::unique_ptr<duckdb::BoundColumnRefExpression> column) {
  auto& expressions = projection.expressions;
  const auto shown = absl::c_find_if(expressions, [&](const auto& expr) {
    return Shows(*expr, column->Binding());
  });
  const duckdb::ProjectionIndex index(shown - expressions.begin());
  if (shown == expressions.end()) {
    if (!projection.types.empty()) {
      projection.types.push_back(column->GetReturnType());
    }
    expressions.push_back(std::move(column));
  }
  return {projection.table_index, index};
}

duckdb::ColumnBinding ShowThrough(
  duckdb::ClientContext& context, duckdb::LogicalAggregate& distinct,
  std::unique_ptr<duckdb::BoundColumnRefExpression> column) {
  const auto group = absl::c_find_if(distinct.groups, [&](const auto& expr) {
    return Shows(*expr, column->Binding());
  });
  if (group != distinct.groups.end()) {
    return {distinct.group_index,
            duckdb::ProjectionIndex(group - distinct.groups.begin())};
  }
  auto& values = distinct.expressions;
  const auto carried = absl::c_find_if(values, [&](const auto& value) {
    return Shows(CarriedValue(*value), column->Binding());
  });
  const duckdb::ColumnBinding shown{
    distinct.aggregate_index,
    duckdb::ProjectionIndex(carried - values.begin())};
  if (carried != values.end()) {
    return shown;
  }
  duckdb::Identifier function = duckdb::FirstFun::Name;
  std::vector<std::unique_ptr<duckdb::Expression>> children;
  std::unique_ptr<duckdb::BoundOrderModifier> order;
  children.push_back(std::move(column));
  if (!values.empty()) {
    const auto& sibling =
      irs::utils::downCast<duckdb::BoundAggregateExpression>(*values[0]);
    function = sibling.Function().GetName();
    for (const auto& child : sibling.GetChildren() | std::views::drop(1)) {
      children.push_back(child->Copy());
    }
    order = sibling.GetOrderBys() ? sibling.GetOrderBys()->Copy() : nullptr;
  }
  std::vector<duckdb::LogicalType> types;
  for (const auto& child : children) {
    types.push_back(child->GetReturnType());
  }
  auto value = duckdb::FunctionBinder{context}.BindAggregateFunction(
    duckdb::GetBuiltinAggregateFunction(context, function, std::move(types)),
    std::move(children), nullptr, duckdb::AggregateType::NON_DISTINCT);
  value->GetOrderBysMutable() = std::move(order);
  if (!distinct.types.empty()) {
    distinct.types.push_back(value->GetReturnType());
  }
  values.push_back(std::move(value));
  return shown;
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

duckdb::ColumnBinding AnyColumn(const duckdb::Expression& expr) {
  std::optional<duckdb::ColumnBinding> column;
  duckdb::ExpressionIterator::VisitExpression<duckdb::BoundColumnRefExpression>(
    expr, [&](const duckdb::BoundColumnRefExpression& ref) {
      column = ref.Binding();
    });
  SDB_ASSERT(column);
  return *column;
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

const duckdb::Expression* PlanIndex::Shown(
  duckdb::ColumnBinding binding) const {
  const auto column = binding.column_index.GetIndex();
  if (const auto* projection = Projection(binding.table_index)) {
    return column < projection->expressions.size()
             ? projection->expressions[column].get()
             : nullptr;
  }
  const auto it = _distincts.find(binding.table_index.index);
  if (it == _distincts.end()) {
    return nullptr;
  }
  const auto& distinct = *it->second;
  return binding.table_index == distinct.group_index
           ? distinct.groups[column].get()
           : &CarriedValue(*distinct.expressions[column]);
}

const PlanIndex::Cte* PlanIndex::CteOf(duckdb::TableIndex ref) const {
  const auto it = _cte_refs.find(ref.index);
  return it == _cte_refs.end() ? nullptr : &_ctes.find(it->second)->second;
}

std::optional<duckdb::ColumnBinding> PlanIndex::InDefinition(
  duckdb::ColumnBinding binding) const {
  const auto* cte = CteOf(binding.table_index);
  if (!cte || !cte->definition) {
    return std::nullopt;
  }
  const auto columns = cte->definition->children[0]->GetColumnBindings();
  const auto column = columns[binding.column_index.GetIndex()];
  if (columns.size() != cte->definition->column_count ||
      !absl::c_all_of(columns, [&](duckdb::ColumnBinding other) {
        return other.table_index == column.table_index;
      })) {
    return std::nullopt;
  }
  return column;
}

ForwardedBinding PlanIndex::Walk(duckdb::ColumnBinding binding) const {
  auto cte_ref = duckdb::DConstants::INVALID_INDEX;
  for (;;) {
    if (const auto* shown = Shown(binding)) {
      if (shown->GetExpressionType() !=
          duckdb::ExpressionType::BOUND_COLUMN_REF) {
        return {binding, shown, cte_ref};
      }
      binding = irs::utils::downCast<duckdb::BoundColumnRefExpression>(*shown)
                  .Binding();
    } else if (const auto below = InDefinition(binding)) {
      if (cte_ref == duckdb::DConstants::INVALID_INDEX) {
        cte_ref = binding.table_index.index;
      }
      binding = *below;
    } else {
      return {binding, nullptr, cte_ref};
    }
  }
}

ScanColumn PlanIndex::Column(duckdb::ColumnBinding binding,
                             duckdb::idx_t cte_ref) {
  const auto [resolved, computed, crossed] = Walk(binding);
  const auto set_operation = _unions.find(resolved.table_index.index);
  return {Scan(resolved.table_index), resolved,
          cte_ref == duckdb::DConstants::INVALID_INDEX ? crossed : cte_ref,
          computed,
          set_operation == _unions.end() ? nullptr : set_operation->second};
}

bool PlanIndex::NullPadded(const duckdb::LogicalOperator& op,
                           const PlannedScan& scan) const {
  const auto index = scan.Get().table_index;
  const auto it = _producers.find(index.index);
  SDB_ASSERT(it != _producers.end() && it->second.scan == &scan);
  return it->second.padded && BelowNullPadding(op, index, false);
}

duckdb::ColumnBinding PlanIndex::Expose(duckdb::ClientContext& context,
                                        duckdb::ColumnBinding anchor,
                                        const PlannedScan& scan,
                                        duckdb::idx_t get_column,
                                        std::string_view name,
                                        const duckdb::LogicalType& type) {
  const auto table = anchor.table_index;
  const duckdb::ColumnBinding scanned{scan.Get().table_index,
                                      duckdb::ProjectionIndex{get_column}};
  if (table == scanned.table_index) {
    return scanned;
  }
  if (const auto below = InDefinition(anchor)) {
    const auto& cte = *CteOf(table);
    auto& definition = *cte.definition;
    const auto source = Expose(context, *below, scan, get_column, name, type);
    const auto columns = definition.children[0]->GetColumnBindings();
    const duckdb::ProjectionIndex column(absl::c_find(columns, source) -
                                         columns.begin());
    if (columns.size() != definition.column_count) {
      SDB_ASSERT(column.GetIndex() == definition.column_count);
      definition.column_count = columns.size();
      for (auto* ref : cte.refs) {
        ref->chunk_types.push_back(type);
        ref->bound_columns.emplace_back(name);
        if (!ref->types.empty()) {
          ref->types.push_back(type);
        }
      }
    }
    return {table, column};
  }
  const auto* shown = Shown(anchor);
  SDB_ASSERT(shown);
  auto column = std::make_unique<duckdb::BoundColumnRefExpression>(
    duckdb::Identifier{name}, type,
    Scan(table) == &scan
      ? scanned
      : Expose(context, AnyColumn(*shown), scan, get_column, name, type));
  if (const auto it = _distincts.find(table.index); it != _distincts.end()) {
    return ShowThrough(context, *it->second, std::move(column));
  }
  return ShowThrough(*_producers.find(table.index)->second.projection,
                     std::move(column));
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
      _ctes[irs::utils::downCast<duckdb::LogicalMaterializedCTE>(op)
              .table_index.index]
        .definition = &irs::utils::downCast<duckdb::LogicalMaterializedCTE>(op);
      return;
    case duckdb::LogicalOperatorType::LOGICAL_CTE_REF: {
      auto& ref = irs::utils::downCast<duckdb::LogicalCTERef>(op);
      _cte_refs.try_emplace(ref.table_index.index, ref.cte_index.index);
      _ctes[ref.cte_index.index].refs.push_back(&ref);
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
    case duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      if (auto& aggregate = irs::utils::downCast<duckdb::LogicalAggregate>(op);
          aggregate.removes_duplicates && aggregate.grouping_sets.size() <= 1) {
        _distincts.try_emplace(aggregate.group_index.index, &aggregate);
        _distincts.try_emplace(aggregate.aggregate_index.index, &aggregate);
      }
      return;
    case duckdb::LogicalOperatorType::LOGICAL_PROJECTION:
      break;
    default:
      return;
  }
  auto& projection = irs::utils::downCast<duckdb::LogicalProjection>(op);
  PlannedScan* scan = nullptr;
  auto* source =
    projection.children.empty() ? nullptr : projection.children[0].get();
  while (source &&
         source->type == duckdb::LogicalOperatorType::LOGICAL_FILTER) {
    source = source->children[0].get();
  }
  if (source && source->type == duckdb::LogicalOperatorType::LOGICAL_GET) {
    scan = AddScan(irs::utils::downCast<duckdb::LogicalGet>(*source), padded);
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
