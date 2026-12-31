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

#include "server/function/scalar/tablefilter/filters.hpp"

#include <absl/algorithm/container.h>

#include <string_view>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/function/scalar/tablefilter/helpers.hpp"
#include "server/function/scalar/tablefilter/runtime_filter.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {

// LCOV_EXCL_START
std::unique_ptr<FunctionData> TableFilterFunctions::Bind(
  BindScalarFunctionInput& input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Table filter functions are for internal use only!"));
}

bool TableFilterFunctions::IsTableFilterFunction(const Identifier& name) {
  static constexpr std::string_view kFunctions[]{
    BloomFilterScalarFun::NAME, DynamicFilterScalarFun::NAME,
    OptionalFilterScalarFun::NAME, PrefixRangeScalarFun::NAME,
    SelectivityOptionalFilterScalarFun::NAME};
  return absl::c_linear_search(kFunctions, std::string_view{name});
}
// LCOV_EXCL_STOP

void GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType type,
                                   float& selectivity_threshold,
                                   idx_t& n_vectors_to_check) {
  static constexpr float MIN_MAX_THRESHOLD = 0.9f;
  static constexpr float BF_THRESHOLD = 0.5f;
  static constexpr float PRF_THRESHOLD = 0.5f;
  static constexpr float IN_THRESHOLD = 0.5f;

  static constexpr idx_t MIN_MAX_CHECK_N = 6;
  static constexpr idx_t BF_CHECK_N = 6;
  static constexpr idx_t PRF_CHECK_N = 6;
  static constexpr idx_t IN_CHECK_N = 6;

  switch (type) {
    case SelectivityOptionalFilterType::MIN_MAX:
      selectivity_threshold = MIN_MAX_THRESHOLD;
      n_vectors_to_check = MIN_MAX_CHECK_N;
      return;
    case SelectivityOptionalFilterType::BF:
      selectivity_threshold = BF_THRESHOLD;
      n_vectors_to_check = BF_CHECK_N;
      return;
    case SelectivityOptionalFilterType::PRF:
      selectivity_threshold = PRF_THRESHOLD;
      n_vectors_to_check = PRF_CHECK_N;
      return;
    case SelectivityOptionalFilterType::IN_FILTER:
      selectivity_threshold = IN_THRESHOLD;
      n_vectors_to_check = IN_CHECK_N;
      return;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("GetThresholdAndVectorsToCheck"));
  }
}

// The table filter functions are registered for (de)serialization only -
// TableFilterFunctions::Bind rejects ordinary binding - so they are constructed
// and specialized for the column type here rather than resolved through the
// catalog, and carry no catalog or schema name.
static std::unique_ptr<Expression> CreateSingleArgumentFunctionExpression(
  const ScalarFunction& function, const LogicalType& target_type,
  std::unique_ptr<FunctionData> bind_data) {
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(
    std::make_unique<BoundReferenceExpression>(target_type, storage_t(0)));
  return std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(function), std::move(arguments), std::move(bind_data));
}

std::unique_ptr<Expression> CreateOptionalFilterExpression(
  std::unique_ptr<Expression> child_expr, const LogicalType& target_type) {
  auto function = OptionalFilterScalarFun::GetFunction(target_type);
  auto bind_data =
    std::make_unique<OptionalFilterFunctionData>(std::move(child_expr));
  return CreateSingleArgumentFunctionExpression(function, target_type,
                                                std::move(bind_data));
}

std::unique_ptr<Expression> CreateSelectivityOptionalFilterExpression(
  std::unique_ptr<Expression> child_expr, const LogicalType& target_type,
  float selectivity_threshold, idx_t n_vectors_to_check) {
  auto function = SelectivityOptionalFilterScalarFun::GetFunction(target_type);
  SetPropertiesOfFilter(function, child_expr);
  auto bind_data = std::make_unique<SelectivityOptionalFilterFunctionData>(
    std::move(child_expr), selectivity_threshold, n_vectors_to_check);
  return CreateSingleArgumentFunctionExpression(function, target_type,
                                                std::move(bind_data));
}

std::unique_ptr<Expression> CreateDynamicFilterExpression(
  std::shared_ptr<DynamicFilterData> filter_data,
  const LogicalType& target_type) {
  return CreateDynamicFilterExpression(std::move(filter_data), target_type,
                                       nullptr);
}

std::unique_ptr<Expression> CreateDynamicFilterExpression(
  std::shared_ptr<DynamicFilterData> filter_data,
  const LogicalType& target_type, std::unique_ptr<Expression> input) {
  auto function = DynamicFilterScalarFun::GetFunction(target_type);
  auto bind_data =
    std::make_unique<DynamicFilterFunctionData>(std::move(filter_data));
  if (!input) {
    input =
      std::make_unique<BoundReferenceExpression>(target_type, storage_t(0));
  } else {
    D_ASSERT(input->GetReturnType() == target_type);
  }
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(std::move(input));
  return std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(function), std::move(arguments), std::move(bind_data));
}

idx_t KeepNullRows(const VectorValidityIterator& keys,
                   const SelectionVector& sel, const SelectionVector& found,
                   idx_t found_count, SelectionVector& rows, idx_t count) {
  idx_t next = 0;
  idx_t kept = 0;
  for (idx_t i = 0; i < count; i++) {
    const bool is_found =
      next < found_count && found.get_index_unsafe(next) == i;
    next += is_found;
    const auto row = sel.get_index(i);
    rows.AppendIf(kept, row, is_found | !keys.IsValid(row));
  }
  return kept;
}

ScalarFunction MakeTableFilterFunction(const char* name,
                                       const LogicalType& input_type,
                                       init_local_state_t init,
                                       scalar_function_select_t select,
                                       propagate_filter_t prune,
                                       function_serialize_t serialize) {
  ScalarFunction func(name, {input_type}, LogicalType::BOOLEAN, nullptr,
                      TableFilterFunctions::Bind);
  func.GetSignature().GetParameter(0).SetName("col");
  func.SetInitStateCallback(init);
  func.SetSelectCallback(select);
  func.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  func.SetFilterPruneCallback(prune);
  func.SetSerializeCallback(serialize);
  func.SetToStringCallback(TableFilterFunctionToString);
  return func;
}

std::string TableFilterFunctionToString(FunctionToStringInput& input) {
  // The single argument is the column reference; its ToString() is the column
  // name.
  const std::string column_name =
    input.children.empty() ? std::string() : input.children[0]->ToString();
  return ExpressionFilter::InternalFunctionToString(
    input.bound_function.GetName().GetIdentifierName(), input.bind_data,
    column_name);
}

void TableFilterFunctionSerialize(Serializer& serializer,
                                  const optional_ptr<FunctionData> bind_data,
                                  const BoundScalarFunction& function) {
  // Runtime state cannot be serialized - write nothing
}

}  // namespace duckdb
