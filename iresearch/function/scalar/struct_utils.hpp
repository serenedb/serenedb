////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

inline bool HasMappedChildren(const LogicalType& type) {
  return type.id() == LogicalTypeId::STRUCT ||
         type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::MAP;
}

struct StructExtractBindData : public FunctionData {
  explicit StructExtractBindData(idx_t index) : index(index) {}

  idx_t index;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<StructExtractBindData>(index);
  }
  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<StructExtractBindData>(other_p);
    return index == other.index;
  }
};

inline bool TryGetStructExtractChildIndex(const BoundFunctionExpression& func,
                                          idx_t& child_idx) {
  if (func.Function().GetName() == "struct_extract_at") {
    if (func.BindInfo()) {
      child_idx = downCast<StructExtractBindData>(*func.BindInfo()).index;
      return true;
    }
    if (func.GetChildren().size() > 1 &&
        func.GetChildren()[1]->GetExpressionClass() ==
          ExpressionClass::BOUND_CONSTANT) {
      auto& field_value =
        downCast<BoundConstantExpression>(*func.GetChildren()[1]).GetValue();
      if (field_value.IsNull()) {
        return false;
      }
      auto index = field_value.GetValue<int64_t>();
      if (index <= 0) {
        return false;
      }
      child_idx = NumericCast<idx_t>(index - 1);
      return true;
    }
    return false;
  }
  if (func.Function().GetName() != "struct_extract" ||
      func.GetChildren().size() <= 1 ||
      func.GetChildren()[1]->GetExpressionClass() !=
        ExpressionClass::BOUND_CONSTANT ||
      func.GetChildren()[0]->GetReturnType().id() != LogicalTypeId::STRUCT) {
    return false;
  }
  auto& field_value =
    downCast<BoundConstantExpression>(*func.GetChildren()[1]).GetValue();
  if (field_value.IsNull() ||
      field_value.type().id() != LogicalTypeId::VARCHAR) {
    return false;
  }
  child_idx =
    StructType::GetChildIndexUnsafe(func.GetChildren()[0]->GetReturnType(),
                                    field_value.GetValue<std::string>());
  return true;
}

struct StructExtractPathEntry {
  idx_t child_idx;
  //! Empty when the input struct is unnamed
  Identifier child_name;
};

//! Strips struct extracts, appending the path base first
inline const Expression& PeelStructExtractPath(
  const Expression& expr, std::vector<StructExtractPathEntry>& path) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return expr;
  }
  auto& func = downCast<BoundFunctionExpression>(expr);
  idx_t child_idx;
  if (!TryGetStructExtractChildIndex(func, child_idx) ||
      func.GetChildren().empty()) {
    return expr;
  }
  auto& base = PeelStructExtractPath(*func.GetChildren()[0], path);
  auto& input_type = func.GetChildren()[0]->GetReturnType();
  Identifier child_name;
  if (input_type.id() == LogicalTypeId::STRUCT) {
    child_name = StructType::GetChildName(input_type, child_idx);
  }
  path.push_back({child_idx, std::move(child_name)});
  return base;
}

}  // namespace duckdb
