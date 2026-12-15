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

#include <iresearch/planner/filter/expression_filter.hpp>
#include <limits>

namespace irs {

ScanColumn ScanColumn::Of(const duckdb::Expression& expr) {
  using Kind = duckdb::ExpressionFilter::ColumnFunction::Kind;
  const auto function = duckdb::ExpressionFilter::GetColumnFunction(expr);
  if (!function) {
    return {};
  }
  const auto& type = expr.GetReturnType();
  switch (function->kind) {
    case Kind::OCTET_LENGTH:
      return {ColumnOutput::OctetLength, type};
    case Kind::CHARACTER_LENGTH:
      return {ColumnOutput::Utf8Length, type};
    case Kind::SLICE:
      break;
  }
  constexpr int64_t kMax = std::numeric_limits<uint32_t>::max();
  const auto first = function->first;
  const auto count = function->count;
  if (type.id() != duckdb::LogicalTypeId::VARCHAR || first < 1 ||
      first > kMax || count < 0 || first - 1 > kMax - count) {
    return {};
  }
  return {ColumnOutput::Substring,
          type,
          {.skip = static_cast<uint32_t>(first - 1),
           .take = static_cast<uint32_t>(count)}};
}

ScanFilter ScanFilter::Of(const duckdb::Expression& expr) {
  const auto* filter = &expr;
  if (const auto child =
        duckdb::ExpressionFilter::GetOptionalFilterChild(expr)) {
    filter = child.get();
  }
  const auto split = [](ColumnOutput input, duckdb::ExpressionType comparison,
                        int64_t constant) {
    return ScanFilter{
      .input = {input, duckdb::LogicalType::BIGINT},
      .filter = duckdb::ExpressionFilter::CreateComparisonFilter(
        comparison, duckdb::Value::BIGINT(constant)),
    };
  };
  if (const auto emptiness = duckdb::ExpressionFilter::GetEmptiness(*filter)) {
    if (!duckdb::ExpressionFilter::IsSimpleFilterColumnRef(*emptiness->input)) {
      return {};
    }
    return split(ColumnOutput::Emptiness,
                 emptiness->empty ? duckdb::ExpressionType::COMPARE_EQUAL
                                  : duckdb::ExpressionType::COMPARE_GREATERTHAN,
                 0);
  }
  const auto length = duckdb::ExpressionFilter::GetLengthComparison(*filter);
  if (!length ||
      !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(*length->input)) {
    return {};
  }
  return split(
    length->characters ? ColumnOutput::Utf8Length : ColumnOutput::OctetLength,
    length->comparison, length->constant);
}

}  // namespace irs
