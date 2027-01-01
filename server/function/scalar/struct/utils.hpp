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

#pragma once

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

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

//! Returns the field its bind data names
void ExtractFieldFunction(DataChunk& args, ExpressionState& state,
                          Vector& result);

//! Binds the constant name of a field of a "struct" or "union", whose fields
//! start at `first_field`
std::unique_ptr<FunctionData> BindNamedField(BindScalarFunctionInput& input,
                                             std::string_view kind,
                                             idx_t first_field);

inline bool TryGetStructExtractChildIndex(const BoundFunctionExpression& func,
                                          idx_t& child_idx) {
  if (func.Function().GetName() == "struct_extract_at") {
    if (func.BindInfo()) {
      child_idx = downCast<StructExtractBindData>(*func.BindInfo()).index;
      return true;
    }
    if (func.GetChildren().size() <= 1) {
      return false;
    }
    const auto index =
      BoundConstantExpression::TryGetInt64(*func.GetChildren()[1]);
    if (!index || *index <= 0) {
      return false;
    }
    child_idx = NumericCast<idx_t>(*index - 1);
    return true;
  }
  if (func.Function().GetName() != "struct_extract" ||
      func.GetChildren().size() <= 1 ||
      func.GetChildren()[0]->GetReturnType().id() != LogicalTypeId::STRUCT) {
    return false;
  }
  const auto* name =
    BoundConstantExpression::TryGetText(*func.GetChildren()[1]);
  if (!name) {
    return false;
  }
  child_idx = StructType::GetChildIndexUnsafe(
    func.GetChildren()[0]->GetReturnType(), *name);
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
