////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/planner/filter/set.hpp"

#include <ranges>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {

TableFilterSet::ConstTableFilterIteratorEntry::ConstTableFilterIteratorEntry(
  std::map<ProjectionIndex, std::unique_ptr<TableFilter>>::const_iterator it)
  : iterator(it) {}

ProjectionIndex TableFilterSet::ConstTableFilterIteratorEntry::GetIndex()
  const {
  return iterator->first;
}

const TableFilter& TableFilterSet::ConstTableFilterIteratorEntry::Filter()
  const {
  return *iterator->second;
}

TableFilterSet::TableFilterIteratorEntry::TableFilterIteratorEntry(
  std::map<ProjectionIndex, std::unique_ptr<TableFilter>>::iterator it)
  : iterator(it) {}

ProjectionIndex TableFilterSet::TableFilterIteratorEntry::GetIndex() const {
  return iterator->first;
}

TableFilter& TableFilterSet::TableFilterIteratorEntry::Filter() {
  return *iterator->second;
}

const TableFilter& TableFilterSet::TableFilterIteratorEntry::Filter() const {
  return *iterator->second;
}

std::unique_ptr<TableFilter>
TableFilterSet::TableFilterIteratorEntry::TakeFilter() {
  return std::move(iterator->second);
}

bool TableFilterSet::HasFilters() const { return !filters.empty(); }
idx_t TableFilterSet::FilterCount() const { return filters.size(); }
bool TableFilterSet::HasMultiColumnFilters() const {
  return !multi_column_filters.empty();
}

const TableFilter& TableFilterSet::GetFilterByColumnIndex(
  ProjectionIndex col_idx) const {
  auto filter = TryGetFilterByColumnIndex(col_idx);
  if (!filter) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Table filter set does not have a filter for column idx ",
              col_idx.GetIndex()));
  }
  return *filter;
}

optional_ptr<const TableFilter> TableFilterSet::TryGetFilterByColumnIndex(
  ProjectionIndex col_idx) const {
  if (!col_idx.IsValid()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("TableFilterSet::TryGetFilterByColumnIndex called "
                            "with invalid column index"));
  }
  auto entry = filters.find(col_idx);
  if (entry == filters.end()) {
    return nullptr;
  }
  return *entry->second;
}

TableFilter& TableFilterSet::GetFilterByColumnIndexMutable(
  ProjectionIndex col_idx) {
  auto filter = TryGetFilterByColumnIndexMutable(col_idx);
  if (!filter) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Table filter set does not have a filter for column idx ",
              col_idx.GetIndex()));
  }
  return *filter;
}

optional_ptr<TableFilter> TableFilterSet::TryGetFilterByColumnIndexMutable(
  ProjectionIndex col_idx) {
  auto entry = filters.find(col_idx);
  if (entry == filters.end()) {
    return nullptr;
  }
  return *entry->second;
}

void TableFilterSet::RemoveFilterByColumnIndex(ProjectionIndex col_idx) {
  filters.erase(col_idx);
}

void TableFilterSet::SetFilterByColumnIndex(
  ProjectionIndex col_idx, std::unique_ptr<TableFilter> filter) {
  filters[col_idx] = std::move(filter);
}

void TableFilterSet::ClearFilters() {
  filters.clear();
  multi_column_filters.clear();
}

std::unique_ptr<TableFilterSet> TableFilterSet::Copy() const {
  auto copy = std::make_unique<TableFilterSet>();
  for (auto& it : filters) {
    copy->filters.emplace(it.first,
                          downCast<ExpressionFilter>(*it.second).Copy());
  }
  for (const auto& filter : multi_column_filters) {
    copy->multi_column_filters.push_back(
      ExpressionFilter::GetExpressionFilter(*filter, "TableFilterSet::Copy")
        .Copy());
  }
  return copy;
}

static bool IsConjunctionAnd(const Expression& expr) {
  return expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND;
}

void TableFilterSet::PushFilter(ProjectionIndex col_idx,
                                std::unique_ptr<TableFilter> filter) {
  if (!col_idx.IsValid()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Cannot push a filter over an invalid ProjectionIndex"));
  }
  auto& new_filter = ExpressionFilter::GetExpressionFilter(
    *filter, "TableFilterSet::PushFilter");
  if (!new_filter.column_indexes.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Cannot push a multi-column filter as a single-column filter"));
  }
  auto entry = filters.find(col_idx);
  if (entry == filters.end()) {
    // no filter yet: push the filter directly
    filters[col_idx] = std::move(filter);
    return;
  }
  // there is already a filter: AND it together
  auto& existing = ExpressionFilter::GetExpressionFilter(
    *entry->second, "TableFilterSet::PushFilter");
  if (IsConjunctionAnd(*existing.expr)) {
    auto& children =
      downCast<BoundConjunctionExpression>(*existing.expr).GetChildrenMutable();
    if (IsConjunctionAnd(*new_filter.expr)) {
      children.append_range(
        downCast<BoundConjunctionExpression>(*new_filter.expr)
          .GetChildrenMutable() |
        std::views::as_rvalue);
    } else {
      children.push_back(std::move(new_filter.expr));
    }
    return;
  }
  if (IsConjunctionAnd(*new_filter.expr)) {
    downCast<BoundConjunctionExpression>(*new_filter.expr)
      .GetChildrenMutable()
      .push_back(std::move(existing.expr));
    entry->second = std::move(filter);
    return;
  }
  entry->second = std::make_unique<ExpressionFilter>(
    std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_AND, std::move(existing.expr),
      std::move(new_filter.expr)));
}

void TableFilterSet::RemoveRepeatedConjuncts() {
  for (auto& [column, filter] : filters) {
    auto& expr = ExpressionFilter::GetExpressionFilter(
                   *filter, "TableFilterSet::RemoveRepeatedConjuncts")
                   .expr;
    if (!IsConjunctionAnd(*expr)) {
      continue;
    }
    auto& children =
      downCast<BoundConjunctionExpression>(*expr).GetChildrenMutable();
    std::vector<std::unique_ptr<Expression>> conjuncts;
    expression_set_t found;
    for (auto& child : children) {
      if (found.insert(*child).second) {
        conjuncts.push_back(std::move(child));
      }
    }
    if (conjuncts.size() == 1) {
      expr = std::move(conjuncts[0]);
    } else {
      children = std::move(conjuncts);
    }
  }
}

void TableFilterSet::PushMultiColumnFilter(
  std::unique_ptr<TableFilter> filter) {
  const auto& expression_filter = ExpressionFilter::GetExpressionFilter(
    *filter, "TableFilterSet::PushMultiColumnFilter");
  if (!expression_filter.expr || expression_filter.column_indexes.size() < 2) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Multi-column filter must reference at least two columns"));
  }
  for (const auto& column_index : expression_filter.column_indexes) {
    if (!column_index.IsValid()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Cannot push a multi-column filter over an invalid ProjectionIndex"));
    }
  }
  for (const auto& existing_filter : multi_column_filters) {
    if (ExpressionFilter::GetExpressionFilter(
          *existing_filter, "TableFilterSet::PushMultiColumnFilter")
          .Equals(expression_filter)) {
      return;
    }
  }
  multi_column_filters.push_back(std::move(filter));
}

const std::vector<std::unique_ptr<TableFilter>>&
TableFilterSet::GetMultiColumnFilters() const {
  return multi_column_filters;
}

std::vector<std::shared_ptr<DynamicTableFilterSet>>
DynamicTableFilterSet::AddDisjunction(ProjectionIndex column,
                                      idx_t alternative_count) {
  D_ASSERT(alternative_count > 1);
  FilterDisjunction disjunction{column, {}};
  disjunction.alternatives.reserve(alternative_count);
  for (idx_t i = 0; i < alternative_count; i++) {
    disjunction.alternatives.push_back(
      std::make_shared<DynamicTableFilterSet>());
  }
  disjunctions.push_back(std::move(disjunction));
  return disjunctions.back().alternatives;
}

std::vector<std::reference_wrapper<DynamicTableFilterSet>>
DynamicTableFilterSet::GetDisjunctionFilters() const {
  std::vector<std::reference_wrapper<DynamicTableFilterSet>> result;
  for (auto& disjunction : disjunctions) {
    for (auto& alternative : disjunction.alternatives) {
      result.push_back(*alternative);
    }
  }
  return result;
}

std::unique_ptr<Expression> DynamicTableFilterSet::CopyColumnFilter(
  ProjectionIndex column) const {
  absl::MutexLock l(lock);
  auto conjunction = std::make_unique<BoundConjunctionExpression>(
    ExpressionType::CONJUNCTION_AND);
  for (auto& entry : filters) {
    auto filter = entry.second->TryGetFilterByColumnIndex(column);
    if (filter) {
      conjunction->GetChildrenMutable().push_back(
        downCast<ExpressionFilter>(*filter).expr->Copy());
    }
  }
  if (conjunction->GetChildren().empty()) {
    return nullptr;
  }
  if (conjunction->GetChildren().size() == 1) {
    return std::move(conjunction->GetChildrenMutable()[0]);
  }
  return std::move(conjunction);
}

void DynamicTableFilterSet::ClearFilters(const PhysicalOperator& op) {
  absl::MutexLock l(lock);
  filters.erase(op);
}

void DynamicTableFilterSet::PushFilter(const PhysicalOperator& op,
                                       ProjectionIndex column_index,
                                       std::unique_ptr<TableFilter> filter) {
  absl::MutexLock l(lock);
  auto entry = filters.find(op);
  optional_ptr<TableFilterSet> filter_ptr;
  if (entry == filters.end()) {
    auto filter_set = std::make_unique<TableFilterSet>();
    filter_ptr = filter_set.get();
    filters[op] = std::move(filter_set);
  } else {
    filter_ptr = entry->second.get();
  }
  filter_ptr->PushFilter(column_index, std::move(filter));
}

bool DynamicTableFilterSet::HasFilters() const {
  absl::MutexLock l(lock);
  if (!filters.empty()) {
    return true;
  }
  for (auto& disjunction : disjunctions) {
    bool complete = true;
    for (auto& alternative : disjunction.alternatives) {
      complete &= alternative->HasFilters();
    }
    if (complete) {
      return true;
    }
  }
  return false;
}

std::unique_ptr<TableFilterSet> DynamicTableFilterSet::GetFinalTableFilters(
  const PhysicalTableScan& scan,
  optional_ptr<TableFilterSet> existing_filters) const {
  absl::MutexLock l(lock);
  auto result = std::make_unique<TableFilterSet>();
  if (existing_filters) {
    for (auto& filter_entry : *existing_filters) {
      result->PushFilter(
        filter_entry.GetIndex(),
        downCast<ExpressionFilter>(filter_entry.Filter()).Copy());
    }
    for (const auto& filter : existing_filters->GetMultiColumnFilters()) {
      result->PushMultiColumnFilter(
        ExpressionFilter::GetExpressionFilter(
          *filter, "DynamicTableFilterSet::GetFinalTableFilters")
          .Copy());
    }
  }
  for (auto& entry : filters) {
    for (auto& filter_entry : *entry.second) {
      result->PushFilter(
        filter_entry.GetIndex(),
        downCast<ExpressionFilter>(filter_entry.Filter()).Copy());
    }
  }
  for (auto& group : disjunctions) {
    auto disjunction = std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_OR);
    bool complete = true;
    for (auto& alternative : group.alternatives) {
      auto expression = alternative->CopyColumnFilter(group.column);
      if (!expression) {
        complete = false;
        break;
      }
      disjunction->GetChildrenMutable().push_back(std::move(expression));
    }
    if (complete) {
      result->PushFilter(group.column, std::make_unique<ExpressionFilter>(
                                         std::move(disjunction)));
    }
  }
  if (!result->HasFilters() && !result->HasMultiColumnFilters()) {
    return nullptr;
  }
  return result;
}

}  // namespace duckdb
