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

#include "iresearch/formats/column/column_output.hpp"

#include <core_functions/scalar/string_functions.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <limits>

namespace irs {

OutputSpec OutputOf(const duckdb::Expression& expr) {
  if (duckdb::ExpressionFilter::GetByteLengthInput(expr)) {
    return {.output = ColumnOutput::OctetLength};
  }
  if (duckdb::ExpressionFilter::GetCharacterLengthInput(expr)) {
    return {.output = ColumnOutput::Utf8Length};
  }
  if (expr.GetReturnType().id() != duckdb::LogicalTypeId::VARCHAR ||
      !duckdb::ExpressionFilter::IsStringSlice(expr)) {
    return {};
  }
  const auto& fn = expr.Cast<duckdb::BoundFunctionExpression>();
  const auto& children = fn.GetChildren();
  const bool left = fn.Function().GetName() == duckdb::LeftFun::Name;
  if (children.size() != (left ? 2 : 3)) {
    return {};
  }
  const auto argument = [&](size_t i) {
    return children[i]
      ->Cast<duckdb::BoundConstantExpression>()
      .GetValue()
      .GetValue<int64_t>();
  };
  const int64_t first = left ? 1 : argument(1);
  const int64_t count = argument(children.size() - 1);
  constexpr int64_t kMax = std::numeric_limits<uint32_t>::max();
  if (first < 1 || first > kMax || count < 0 || first - 1 > kMax - count) {
    return {};
  }
  return {.output = ColumnOutput::Substring,
          .args = {.skip = static_cast<uint32_t>(first - 1),
                   .take = static_cast<uint32_t>(count)}};
}

LengthComparison LengthComparisonOf(const duckdb::Expression& expr) {
  const auto* filter = &expr;
  if (const auto child =
        duckdb::ExpressionFilter::GetOptionalFilterChild(expr)) {
    filter = child.get();
  }
  bool empty = false;
  if (const auto input =
        duckdb::ExpressionFilter::GetEmptinessInput(*filter, empty)) {
    if (!duckdb::ExpressionFilter::IsSimpleFilterColumnRef(*input)) {
      return {};
    }
    return {
      .output = ColumnOutput::OctetLength,
      .comparison = empty ? duckdb::ExpressionType::COMPARE_EQUAL
                          : duckdb::ExpressionType::COMPARE_GREATERTHAN,
      .emptiness = empty,
    };
  }
  const auto length = duckdb::ExpressionFilter::GetLengthComparison(*filter);
  if (!length ||
      !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(*length->input)) {
    return {};
  }
  return {
    .output = length->characters ? ColumnOutput::Utf8Length
                                 : ColumnOutput::OctetLength,
    .comparison = length->comparison,
    .constant = length->constant,
  };
}

}  // namespace irs
