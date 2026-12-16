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
namespace {

ScanColumn ProducedBy(const duckdb::ExpressionFilter::ColumnFunction& function,
                      const duckdb::LogicalType& type) {
  using Kind = duckdb::ExpressionFilter::ColumnFunction::Kind;
  switch (function.kind) {
    case Kind::BYTE_LENGTH:
      return {ColumnOutput::ByteLength, type};
    case Kind::CHAR_LENGTH:
      return {ColumnOutput::CharLength, type};
    case Kind::SUBSTRING:
      break;
  }
  constexpr int64_t kMax = std::numeric_limits<uint32_t>::max();
  const auto first = function.first;
  const auto count = function.count;
  if (type.id() != duckdb::LogicalTypeId::VARCHAR || first < 1 ||
      first > kMax || count < 0 || first - 1 > kMax - count) {
    return {};
  }
  return {ColumnOutput::Substring,
          type,
          {.skip = static_cast<uint32_t>(first - 1),
           .take = static_cast<uint32_t>(count)}};
}

}  // namespace

ScanColumn ScanColumn::Of(const duckdb::Expression& expr) {
  const auto function = duckdb::ExpressionFilter::GetColumnFunction(expr);
  return function ? ProducedBy(*function, expr.GetReturnType()) : ScanColumn{};
}

ScanFilter ScanFilter::Of(const duckdb::Expression& expr) {
  const auto* filter = &expr;
  if (const auto child =
        duckdb::ExpressionFilter::GetOptionalFilterChild(expr)) {
    filter = child.get();
  }
  const auto length = duckdb::ExpressionFilter::GetLengthComparison(*filter);
  if (!length || !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(
                   *length->function.input)) {
    return {};
  }
  return {
    .input =
      length->IsEmptiness()
        ? ScanColumn{ColumnOutput::NonZeroLength, duckdb::LogicalType::BIGINT}
        : ProducedBy(length->function, duckdb::LogicalType::BIGINT),
    .filter = duckdb::ExpressionFilter::CreateComparisonFilter(
      length->comparison, duckdb::Value::BIGINT(length->constant)),
  };
}

}  // namespace irs
