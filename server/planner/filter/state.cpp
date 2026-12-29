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

#include "server/planner/filter/state.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <utility>
#include <vector>

#include "iresearch/formats/column/filter/filters.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/expression/filter_order.hpp"
#include "server/formats/raw_predicates.hpp"
#include "server/function/scalar/string/like_matcher.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/optimizer/expression_heuristics.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/compile_zonemap.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

std::unique_ptr<FilterExecutor> TryCreateFastExecutor(
  const Expression& expression, bool inside_selectivity_optional,
  FilterReorder reorder);

struct FilterCacheProperties {
  bool safe = true;
  bool adaptive = false;
};

FilterCacheProperties GetCacheProperties(const Expression& expression) {
  FilterCacheProperties result;
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& function = downCast<BoundFunctionExpression>(expression);
    const auto& name = function.Function().GetName();
    if (name == DynamicFilterScalarFun::NAME) {
      result.safe = false;
      return result;
    }
    if (name == SelectivityOptionalFilterScalarFun::NAME) {
      result.adaptive = true;
      auto child = ExpressionFilter::GetOptionalFilterChild(expression);
      if (child) {
        result.safe = !child->CanThrow() && !child->IsVolatile() &&
                      GetCacheProperties(*child).safe;
      }
    }
    if (name == BloomFilterScalarFun::NAME ||
        name == PrefixRangeScalarFun::NAME) {
      if (!function.BindInfo()) {
        result.safe = false;
        return result;
      }
      if (name == BloomFilterScalarFun::NAME) {
        auto& data = downCast<BloomFilterFunctionData>(*function.BindInfo());
        result.safe =
          data.filter && data.filter->IsSealed() && data.filter->IsPublished();
        result.adaptive = data.n_vectors_to_check != 0;
      } else {
        auto& data = downCast<PrefixRangeFunctionData>(*function.BindInfo());
        result.safe = data.filter && data.filter->IsInitialized() &&
                      data.filter->IsPublished();
        result.adaptive = data.n_vectors_to_check != 0;
      }
    }
  }
  ExpressionIterator::EnumerateChildren(
    expression, [&](const Expression& child) {
      const auto properties = GetCacheProperties(child);
      result.safe = result.safe && properties.safe;
      result.adaptive = result.adaptive || properties.adaptive;
    });
  return result;
}

class OptionalFilterExecutor final : public FilterExecutor {
 public:
  explicit OptionalFilterExecutor(optional_ptr<const Expression> child_p)
    : child(child_p) {}

  bool CanCache() const final { return true; }
  std::unique_ptr<TableFilterCache> CreateCache(Vector& values,
                                                idx_t count) final {
    return CreateBooleanCache(values, count);
  }
  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final {
    return approved_tuple_count;
  }

  bool FindEntries(TextLookup& lookup,
                   irs::codecs::text::EntryRanges& out) final {
    if (child) {
      finder = TryCreateFastExecutor(*child, false, FilterReorder::NEVER);
      child = nullptr;
    }
    return finder && finder->FindEntries(lookup, out);
  }

  bool FiltersValues() const final { return true; }

  bool FilterValue(const_data_ptr_t value, bool valid) final { return true; }

 private:
  optional_ptr<const Expression> child;
  std::unique_ptr<FilterExecutor> finder;
};

bool KeepOptionalSelection(const SelectivityStats& stats, idx_t accepted,
                           idx_t processed) {
  return static_cast<double>(accepted) <
         static_cast<double>(processed) * stats.selectivity_threshold;
}

template<typename FILTER>
void FilterOptional(SelectivityStats& stats, SelectionVector& sel, idx_t& count,
                    FILTER&& filter) {
  if (count == 0) {
    return;
  }
  if (!stats.IsActive()) {
    stats.Update(0, 0);
    return;
  }
  const auto before_count = count;
  const auto had_selection = sel.IsSet();
  filter();
  stats.Update(count, before_count);
  if (!had_selection && !KeepOptionalSelection(stats, count, before_count)) {
    sel = SelectionVector();
    count = before_count;
  }
}

class SelectivityOptionalFilterExecutor final : public FilterExecutor {
 public:
  SelectivityOptionalFilterExecutor(std::unique_ptr<FilterExecutor> child_p,
                                    idx_t n_vectors_to_check,
                                    float selectivity_threshold)
    : child(std::move(child_p)),
      stats(n_vectors_to_check, selectivity_threshold) {}

  bool CanCache() const final { return child && child->CanCache(); }
  std::unique_ptr<TableFilterCache> CreateCache(Vector& values,
                                                idx_t count) final;

  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final {
    if (approved_tuple_count == 0) {
      return 0;
    }
    if (!child) {
      return approved_tuple_count;
    }
    if (!stats.IsActive() && child->HasChanged()) {
      stats.FilterChanged();
    }
    FilterOptional(stats, sel, approved_tuple_count, [&] {
      child->FilterSelection(sel, vector, scan_count, approved_tuple_count);
    });
    return approved_tuple_count;
  }

  bool FindEntries(TextLookup& lookup,
                   irs::codecs::text::EntryRanges& out) final {
    return child && child->FindEntries(lookup, out);
  }

  bool FiltersValues() const final { return !child || child->FiltersValues(); }

  bool FilterValue(const_data_ptr_t value, bool valid) final {
    return !child || child->FilterValue(value, valid);
  }

 private:
  std::unique_ptr<FilterExecutor> child;
  SelectivityStats stats;
};

class OptionalFilterCache final : public TableFilterCache {
 public:
  OptionalFilterCache(std::unique_ptr<TableFilterCache> child_p,
                      SelectivityStats& stats_p)
    : child(std::move(child_p)), stats(stats_p) {}

  bool CanAcceptAll() const final {
    return !stats.IsActive() || child->CanAcceptAll();
  }

  void Filter(const SelectionVector& values, SelectionVector& sel,
              idx_t& count) final {
    FilterOptional(stats, sel, count,
                   [&] { child->Filter(values, sel, count); });
  }

 private:
  std::unique_ptr<TableFilterCache> child;
  SelectivityStats& stats;
};

std::unique_ptr<TableFilterCache>
SelectivityOptionalFilterExecutor::CreateCache(Vector& values, idx_t count) {
  return std::make_unique<OptionalFilterCache>(
    child->CreateCache(values, count), stats);
}

class BloomFilterExecutor final : public FilterExecutor {
 public:
  BloomFilterExecutor(const BloomFilterFunctionData& data,
                      bool inside_selectivity_optional)
    : filter(data.filter),
      filters_null_values(data.filters_null_values),
      hashes(LogicalType::HASH) {
    if (!inside_selectivity_optional && data.n_vectors_to_check != 0) {
      stats = std::make_unique<SelectivityStats>(data.n_vectors_to_check,
                                                 data.selectivity_threshold);
    }
  }

  bool CanCache() const final {
    return !stats && filter && filter->IsSealed() && filter->IsPublished();
  }
  std::unique_ptr<TableFilterCache> CreateCache(Vector& values,
                                                idx_t count) final {
    D_ASSERT(CanCache());
    return CreateBooleanCache(values, count);
  }

  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final {
    if (approved_tuple_count == 0) {
      return 0;
    }
    if (!filter || !filter->IsInitialized()) {
      return approved_tuple_count;
    }
    if (stats && !stats->IsActive()) {
      stats->Update(0, 0);
      return approved_tuple_count;
    }

    const auto hash_capacity = sel.IsSet() ? scan_count : approved_tuple_count;
    PrepareCapacity(hash_capacity);
    if (sel.IsSet() && sel.data() == bloom_sel.data()) {
      bloom_sel.Initialize(current_capacity);
    }
    if (sel.IsSet()) {
      VectorOperations::Hash(vector, hashes, sel, approved_tuple_count);
      if (hashes.GetVectorType() == VectorType::FLAT_VECTOR) {
        FlatVector::SetSize(hashes, count_t(hash_capacity));
      }
    } else {
      VectorOperations::Hash(vector, hashes, approved_tuple_count);
    }

    optional_ptr<const SelectionVector> active_sel =
      sel.IsSet() ? &sel : nullptr;
    const auto bloom_count = ProbeBloomFilter(active_sel, approved_tuple_count);
    if (filters_null_values || bloom_count == approved_tuple_count) {
      if (stats) {
        stats->Update(bloom_count, approved_tuple_count);
      }
      TranslateSelection(sel, bloom_count, approved_tuple_count);
      approved_tuple_count = bloom_count;
      return approved_tuple_count;
    }

    auto result_count =
      AddNullsToBloomSelection(sel, vector, bloom_count, approved_tuple_count);
    if (stats) {
      stats->Update(result_count, approved_tuple_count);
    }
    approved_tuple_count = result_count;
    return approved_tuple_count;
  }

 private:
  idx_t ProbeBloomFilter(optional_ptr<const SelectionVector> sel,
                         idx_t approved_tuple_count) {
    const auto view = filter->GetReadView();
    if (hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      const auto hash = *ConstantVector::GetData<hash_t>(hashes);
      return view.LookupOne(hash) ? approved_tuple_count : 0;
    }
    if (hashes.GetVectorType() != VectorType::FLAT_VECTOR) {
      hashes.Flatten();
    }
    D_ASSERT(hashes.GetVectorType() == VectorType::FLAT_VECTOR);
    return view.LookupHashes(hashes, sel, bloom_sel, approved_tuple_count);
  }

  idx_t AddNullsToBloomSelection(SelectionVector& sel, Vector& vector,
                                 idx_t bloom_count,
                                 idx_t approved_tuple_count) {
    UnifiedVectorFormat input_data;
    vector.ToUnifiedFormat(input_data);
    if (input_data.validity.CannotHaveNull()) {
      TranslateSelection(sel, bloom_count, approved_tuple_count);
      return bloom_count;
    }

    PrepareResultCapacity(approved_tuple_count);
    idx_t result_count = 0;
    idx_t bloom_idx = 0;
    for (idx_t i = 0; i < approved_tuple_count; i++) {
      const auto matched =
        bloom_idx < bloom_count && bloom_sel.get_index_unsafe(bloom_idx) == i;
      if (matched) {
        bloom_idx++;
      }
      const auto idx = sel.IsSet() ? sel.get_index(i) : i;
      const auto input_idx = input_data.sel->get_index(idx);
      bool passed;
      if (!input_data.validity.RowIsValid(input_idx)) {
        passed = !filters_null_values;
      } else {
        passed = matched;
      }
      if (passed) {
        result_sel.set_index(result_count++, idx);
      }
    }
    sel.Initialize(result_sel);
    return result_count;
  }

  void PrepareCapacity(idx_t count) {
    if (current_capacity >= count) {
      return;
    }
    hashes.Initialize(VectorDataInitialization::UNINITIALIZED, count);
    bloom_sel.Initialize(count);
    current_capacity = count;
  }

  void PrepareResultCapacity(idx_t count) {
    if (result_capacity >= count) {
      return;
    }
    result_sel.Initialize(count);
    result_capacity = count;
  }

  void TranslateSelection(SelectionVector& sel, idx_t result_count,
                          idx_t approved_tuple_count) {
    if (result_count == approved_tuple_count) {
      return;
    }
    if (sel.IsSet()) {
      for (idx_t i = 0; i < result_count; i++) {
        const auto flat_sel_idx = bloom_sel.get_index(i);
        const auto original_sel_idx = sel.get_index(flat_sel_idx);
        sel.set_index(i, original_sel_idx);
      }
    } else {
      sel.Initialize(bloom_sel);
    }
  }

  std::shared_ptr<const BloomFilter> filter;
  bool filters_null_values;
  Vector hashes;
  SelectionVector bloom_sel;
  SelectionVector result_sel;
  idx_t current_capacity = 0;
  idx_t result_capacity = 0;
  std::unique_ptr<SelectivityStats> stats;
};

class PrefixRangeFilterExecutor final : public FilterExecutor {
 public:
  PrefixRangeFilterExecutor(const PrefixRangeFunctionData& data,
                            bool inside_selectivity_optional)
    : filter(data.filter), filters_null_values(data.filters_null_values) {
    if (!inside_selectivity_optional && data.n_vectors_to_check != 0) {
      stats = std::make_unique<SelectivityStats>(data.n_vectors_to_check,
                                                 data.selectivity_threshold);
    }
  }

  bool CanCache() const final {
    return !stats && filter && filter->IsInitialized() && filter->IsPublished();
  }
  std::unique_ptr<TableFilterCache> CreateCache(Vector& values,
                                                idx_t count) final {
    D_ASSERT(CanCache());
    return CreateBooleanCache(values, count);
  }

  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final {
    if (approved_tuple_count == 0) {
      return 0;
    }
    if (!filter || !filter->IsInitialized()) {
      return approved_tuple_count;
    }
    if (stats && !stats->IsActive()) {
      stats->Update(0, 0);
      return approved_tuple_count;
    }

    PrepareCapacity(approved_tuple_count);
    if (sel.IsSet() && sel.data() == local_sel.data()) {
      local_sel.Initialize(current_capacity);
    }
    const auto has_selection = sel.IsSet();
    const auto result_count =
      filter->LookupKeys(vector, sel, local_sel, approved_tuple_count);
    idx_t final_count;
    if (!filters_null_values && result_count != approved_tuple_count) {
      final_count =
        AddNullsToSelection(sel, vector, result_count, approved_tuple_count);
    } else {
      final_count = result_count;
      if (result_count != approved_tuple_count && has_selection) {
        TranslateSelection(sel, result_count);
      } else if (result_count != approved_tuple_count) {
        sel.Initialize(local_sel);
      }
    }
    if (stats) {
      stats->Update(final_count, approved_tuple_count);
    }
    approved_tuple_count = final_count;
    return approved_tuple_count;
  }

 private:
  idx_t AddNullsToSelection(SelectionVector& sel, Vector& vector,
                            idx_t filter_count, idx_t approved_tuple_count) {
    UnifiedVectorFormat input_data;
    vector.ToUnifiedFormat(input_data);
    if (input_data.validity.CannotHaveNull()) {
      if (sel.IsSet()) {
        TranslateSelection(sel, filter_count);
      } else if (filter_count != approved_tuple_count) {
        sel.Initialize(local_sel);
      }
      return filter_count;
    }

    idx_t result_count = 0;
    idx_t filter_idx = 0;
    for (idx_t i = 0; i < approved_tuple_count; i++) {
      const auto matched = filter_idx < filter_count &&
                           local_sel.get_index_unsafe(filter_idx) == i;
      filter_idx += matched;
      const auto idx = sel.IsSet() ? sel.get_index(i) : i;
      const auto input_idx = input_data.sel->get_index(idx);
      if (matched || !input_data.validity.RowIsValid(input_idx)) {
        result_sel.set_index(result_count++, idx);
      }
    }
    sel.Initialize(result_sel);
    return result_count;
  }

  void PrepareCapacity(idx_t count) {
    if (current_capacity >= count) {
      return;
    }
    local_sel.Initialize(count);
    result_sel.Initialize(count);
    current_capacity = count;
  }

  void TranslateSelection(SelectionVector& sel, idx_t result_count) {
    for (idx_t i = 0; i < result_count; i++) {
      result_sel.set_index(i, sel.get_index(local_sel.get_index(i)));
    }
    sel.Initialize(result_sel);
  }

  optional_ptr<PrefixRangeFilter> filter;
  bool filters_null_values;
  SelectionVector local_sel;
  SelectionVector result_sel;
  idx_t current_capacity = 0;
  std::unique_ptr<SelectivityStats> stats;
};

bool IsColumnReferenceFunction(const BoundFunctionExpression& func) {
  auto& children = func.GetChildren();
  if (children.size() != 1 ||
      children[0]->GetExpressionClass() != ExpressionClass::BOUND_REF) {
    return false;
  }
  auto& ref = downCast<BoundReferenceExpression>(*children[0]);
  return ref.Index() == 0;
}

bool IsColumnReferenceExpression(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_REF) {
    return false;
  }
  auto& ref = downCast<BoundReferenceExpression>(expr);
  return ref.Index() == 0;
}

std::unique_ptr<FilterExecutor> TryCreateComparisonExecutor(
  const BoundFunctionExpression& func) {
  auto comparison_type = func.GetExpressionType();
  switch (comparison_type) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOTEQUAL:
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      break;
    default:
      return nullptr;
  }

  auto& left = BoundComparisonExpression::Left(func);
  auto& right = BoundComparisonExpression::Right(func);
  optional_ptr<const BoundConstantExpression> constant;
  optional_ptr<const Expression> column;
  if (IsColumnReferenceExpression(left) &&
      right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    column = &left;
    constant = &downCast<BoundConstantExpression>(right);
  } else if (IsColumnReferenceExpression(right) &&
             left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    column = &right;
    comparison_type = FlipComparisonExpression(comparison_type);
    constant = &downCast<BoundConstantExpression>(left);
  }
  if (!constant) {
    return nullptr;
  }
  const auto column_type = column->GetReturnType().InternalType();
  const auto constant_type = constant->GetValue().type().InternalType();
  if (column_type != constant_type || !IsSupportedComparisonType(column_type)) {
    return nullptr;
  }
  return MakeComparisonFilter(comparison_type, constant->GetValue());
}

std::unique_ptr<FilterExecutor> TryCreateBetweenExecutor(
  const BoundFunctionExpression& func) {
  if (!BoundBetweenExpression::HasValidBindData(func) ||
      !IsColumnReferenceExpression(BoundBetweenExpression::Input(func))) {
    return nullptr;
  }
  const auto column_type =
    BoundBetweenExpression::Input(func).GetReturnType().InternalType();
  if (!IsSupportedComparisonType(column_type)) {
    return nullptr;
  }
  std::vector<std::unique_ptr<FilterExecutor>> children;
  const auto add = [&](const Expression& bound,
                       ExpressionType comparison_type) {
    if (bound.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
      return false;
    }
    const auto& constant = downCast<BoundConstantExpression>(bound).GetValue();
    if (constant.type().InternalType() != column_type) {
      return false;
    }
    children.push_back(MakeComparisonFilter(comparison_type, constant));
    return true;
  };
  if (!add(BoundBetweenExpression::LowerBound(func),
           BoundBetweenExpression::LowerComparisonType(func)) ||
      !add(BoundBetweenExpression::UpperBound(func),
           BoundBetweenExpression::UpperComparisonType(func))) {
    return nullptr;
  }
  auto order = FilterOrder::AsGiven(
    children.size(),
    ExpressionHeuristics::Price(ExpressionHeuristics::Cost(func)));
  return MakeAndFilter(std::move(children), std::move(order));
}

std::unique_ptr<FilterExecutor> TryCreateInExecutor(
  const BoundOperatorExpression& expr) {
  auto& expressions = expr.GetChildren();
  if (expressions.size() < 2 || !IsColumnReferenceExpression(*expressions[0])) {
    return nullptr;
  }
  const auto type = expressions[0]->GetReturnType().InternalType();
  if (!IsSupportedComparisonType(type)) {
    return nullptr;
  }
  std::vector<Value> literals;
  for (idx_t i = 1; i < expressions.size(); i++) {
    if (expressions[i]->GetExpressionClass() !=
        ExpressionClass::BOUND_CONSTANT) {
      return nullptr;
    }
    const auto& constant =
      downCast<BoundConstantExpression>(*expressions[i]).GetValue();
    if (constant.type().InternalType() != type) {
      return nullptr;
    }
    if (!constant.IsNull()) {
      literals.push_back(constant);
    }
  }
  return MakeInFilter(type, std::move(literals));
}

std::unique_ptr<FilterExecutor> TryCreateFunctionExecutor(
  const BoundFunctionExpression& func, bool inside_selectivity_optional,
  FilterReorder reorder) {
  if (func.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
    return TryCreateBetweenExecutor(func);
  }
  if (func.GetChildren().size() == 2 &&
      BoundComparisonExpression::IsComparison(func.GetExpressionType())) {
    return TryCreateComparisonExecutor(func);
  }
  if (!IsColumnReferenceFunction(func)) {
    return nullptr;
  }

  const auto& func_name = func.Function().GetName();
  if (func_name == OptionalFilterScalarFun::NAME) {
    return std::make_unique<OptionalFilterExecutor>(
      ExpressionFilter::GetOptionalFilterChild(func));
  }
  if (func_name == DynamicFilterScalarFun::NAME) {
    if (!func.BindInfo()) {
      return nullptr;
    }
    auto& filter_data =
      downCast<DynamicFilterFunctionData>(*func.BindInfo()).filter_data;
    const auto& column_type = func.GetChildren()[0]->GetReturnType();
    if (!filter_data ||
        !IsSupportedComparisonType(column_type.InternalType())) {
      return nullptr;
    }
    return MakeDynamicFilter(filter_data, column_type);
  }
  if (func_name == SelectivityOptionalFilterScalarFun::NAME) {
    auto optional_child = ExpressionFilter::GetOptionalFilterChild(func);
    if (!optional_child) {
      return std::make_unique<OptionalFilterExecutor>(nullptr);
    }
    auto child = TryCreateFastExecutor(*optional_child, true, reorder);
    if (!child) {
      return nullptr;
    }
    auto& data =
      downCast<SelectivityOptionalFilterFunctionData>(*func.BindInfo());
    return std::make_unique<SelectivityOptionalFilterExecutor>(
      std::move(child), data.n_vectors_to_check, data.selectivity_threshold);
  }
  if (func_name == BloomFilterScalarFun::NAME) {
    if (!func.BindInfo()) {
      return nullptr;
    }
    return std::make_unique<BloomFilterExecutor>(
      downCast<BloomFilterFunctionData>(*func.BindInfo()),
      inside_selectivity_optional);
  }
  if (func_name == PrefixRangeScalarFun::NAME) {
    if (!func.BindInfo()) {
      return nullptr;
    }
    return std::make_unique<PrefixRangeFilterExecutor>(
      downCast<PrefixRangeFunctionData>(*func.BindInfo()),
      inside_selectivity_optional);
  }
  return nullptr;
}

std::unique_ptr<FilterExecutor> TryCreateFastExecutor(
  const Expression& expression, bool inside_selectivity_optional,
  FilterReorder reorder) {
  switch (expression.GetExpressionClass()) {
    case ExpressionClass::BOUND_FUNCTION:
      return TryCreateFunctionExecutor(
        downCast<BoundFunctionExpression>(expression),
        inside_selectivity_optional, reorder);
    case ExpressionClass::BOUND_OPERATOR: {
      auto& op = downCast<BoundOperatorExpression>(expression);
      if (op.GetExpressionType() == ExpressionType::COMPARE_IN) {
        return TryCreateInExecutor(op);
      }
      if (op.GetChildren().size() != 1 ||
          !IsColumnReferenceExpression(*op.GetChildren()[0])) {
        return nullptr;
      }
      switch (op.GetExpressionType()) {
        case ExpressionType::OPERATOR_IS_NULL:
          return MakeNullFilter(true);
        case ExpressionType::OPERATOR_IS_NOT_NULL:
          return MakeNullFilter(false);
        default:
          return nullptr;
      }
    }
    case ExpressionClass::BOUND_CONJUNCTION: {
      if (expression.GetExpressionType() != ExpressionType::CONJUNCTION_AND &&
          expression.GetExpressionType() != ExpressionType::CONJUNCTION_OR) {
        return nullptr;
      }
      auto& conjunction = downCast<BoundConjunctionExpression>(expression);
      struct FilterCost {
        std::unique_ptr<FilterExecutor> executor;
        idx_t cost;
      };
      std::vector<FilterCost> filters;
      filters.reserve(conjunction.GetChildren().size());
      const auto is_and =
        expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND;
      for (auto& child_expr : conjunction.GetChildren()) {
        auto child_executor = TryCreateFastExecutor(
          *child_expr, inside_selectivity_optional, reorder);
        if (!child_executor) {
          return nullptr;
        }
        filters.push_back(
          {std::move(child_executor),
           is_and ? ExpressionHeuristics::Cost(*child_expr) : 0});
      }
      if (is_and) {
        absl::c_stable_sort(
          filters, [](const FilterCost& left, const FilterCost& right) {
            return left.cost < right.cost;
          });
      }
      std::vector<std::unique_ptr<FilterExecutor>> children;
      children.reserve(filters.size());
      for (auto& filter : filters) {
        children.push_back(std::move(filter.executor));
      }
      if (is_and) {
        auto order = OrderOf(expression, reorder);
        absl::c_transform(filters, order.prices.begin(),
                          [](const FilterCost& filter) {
                            return ExpressionHeuristics::Price(filter.cost);
                          });
        return MakeAndFilter(std::move(children), std::move(order));
      }
      return MakeOrFilter(std::move(children));
    }
    default:
      return nullptr;
  }
}

std::shared_ptr<SelectionData> Scratch(std::shared_ptr<SelectionData>& scratch,
                                       idx_t count) {
  if (!scratch || scratch->owned_data.GetSize() < count * sizeof(sel_t)) {
    scratch = std::make_shared<SelectionData>(
      std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
  }
  return scratch;
}

}  // namespace

std::unique_ptr<FilterExecutor> TryCreateFilterExecutor(
  const Expression& expression, FilterReorder reorder) {
  return TryCreateFastExecutor(expression, false, reorder);
}

idx_t ExpressionFilterExecutor::FilterSelection(SelectionVector& sel,
                                                Vector& vector,
                                                idx_t scan_count,
                                                idx_t& approved_tuple_count) {
  if (approved_tuple_count == 0) {
    return 0;
  }
  SelectionVector result_sel{Scratch(result_scratch, approved_tuple_count)};
  if (scan_count > STANDARD_VECTOR_SIZE) {
    idx_t offset = 0;
    idx_t result_offset = 0;
    idx_t current_sel_offset = 0;
    SelectionVector current_sel{Scratch(chunk_scratch, approved_tuple_count)};
    while (offset < scan_count) {
      const auto chunk_count =
        std::min<idx_t>(STANDARD_VECTOR_SIZE, scan_count - offset);
      const auto chunk_end = offset + chunk_count;
      DataChunk chunk;
      chunk.data.emplace_back(vector, offset, chunk_end);

      idx_t current_count = 0;
      for (; current_sel_offset < approved_tuple_count; current_sel_offset++) {
        const auto sel_index = sel.get_index(current_sel_offset);
        if (sel_index >= chunk_end) {
          break;
        }
        if (sel_index < offset) [[unlikely]] {
          throw InternalException("sel_index < offset in expression filter");
        }
        current_sel.set_index(current_count++, sel_index - offset);
      }
      if (current_count == 0) {
        offset += chunk_count;
        continue;
      }
      auto* current_result_data = result_sel.data() + result_offset;
      SelectionVector current_result_sel{current_result_data,
                                         result_sel.Capacity() - result_offset};
      const auto new_matches = expression.SelectExpression(
        chunk, current_result_sel, current_sel, current_count);
      for (idx_t i = 0; i < new_matches; i++) {
        current_result_data[i] += offset;
      }
      result_offset += new_matches;
      offset += chunk_count;
    }
    approved_tuple_count = result_offset;
  } else {
    DataChunk chunk;
    chunk.data.emplace_back(Vector::Ref(vector));
    chunk.SetChildCardinality(scan_count);
    optional_ptr<SelectionVector> current_sel = sel.IsSet() ? &sel : nullptr;
    approved_tuple_count = expression.SelectExpression(
      chunk, result_sel, current_sel, approved_tuple_count);
  }
  sel.Initialize(result_sel);
  return approved_tuple_count;
}

std::optional<TextNeedle> ExpressionFilterExecutor::Needle() {
  if (!contains) {
    contains.emplace();
    std::vector<RawPredicate> predicates;
    if (CollectRawPredicates(*expression.expressions[0], true, predicates) &&
        predicates.size() == 1) {
      auto& kind = predicates.front().kind;
      contains_negated = kind == RawPredicateKind::NOT_LIKE;
      kind = RawPredicateKind::LIKE;
      contains = RawContains::TryCreate(predicates);
    }
  }
  if (!*contains) {
    return std::nullopt;
  }
  const auto& [text, finder] = (*contains)->Needle();
  return TextNeedle{text, finder, contains_negated};
}

ExpressionFilterState::ExpressionFilterState(ClientContext& context_p,
                                             const Expression& expression_p)
  : context(context_p), expression(expression_p) {
  can_throw = expression.CanThrow();
  fast_executor = TryCreateFilterExecutor(
    expression, can_throw ? FilterReorder::NEVER
                          : Settings::Get<FilterReorderSetting>(context));
  checker = CompileZonemapChecker(expression);
  zonemap_checker = checker.get();
  if (fast_executor) {
    executor = fast_executor.get();
  } else {
    Evaluator();
    executor = expression_executor.get();
  }
  if (can_throw || expression.IsVolatile()) {
    return;
  }
  const auto properties = GetCacheProperties(expression);
  can_cache_result = properties.safe && !properties.adaptive;
  can_cache = properties.safe && (can_cache_result || executor->CanCache());
}

ExpressionFilterState::~ExpressionFilterState() = default;

ExpressionExecutor& ExpressionFilterState::Evaluator() {
  if (!expression_executor) {
    expression_executor =
      std::make_unique<ExpressionFilterExecutor>(context, expression);
  }
  return expression_executor->expression;
}

std::unique_ptr<TableFilterState> ExpressionFilterState::Initialize(
  ClientContext& context, const TableFilter& filter) {
  return std::make_unique<ExpressionFilterState>(
    context, *ExpressionFilter::GetExpressionFilter(
                filter, "ExpressionFilterState::Initialize")
                .expr);
}

}  // namespace duckdb
