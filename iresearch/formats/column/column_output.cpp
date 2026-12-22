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

ColumnOutput LengthOutput(
  duckdb::ExpressionFilter::ColumnFunction::Kind kind) noexcept {
  using Kind = duckdb::ExpressionFilter::ColumnFunction::Kind;
  SDB_ASSERT(kind != Kind::SUBSTRING);
  return kind == Kind::BYTE_LENGTH ? ColumnOutput::ByteLength
                                   : ColumnOutput::CharLength;
}

}  // namespace

std::optional<ScanColumn> ScanColumn::Of(const duckdb::Expression& expr) {
  const auto function = duckdb::ExpressionFilter::GetColumnFunction(expr);
  if (!function) {
    return std::nullopt;
  }
  const auto& type = expr.GetReturnType();
  using Kind = duckdb::ExpressionFilter::ColumnFunction::Kind;
  if (function->kind != Kind::SUBSTRING) {
    return ScanColumn{LengthOutput(function->kind), type};
  }
  constexpr int64_t kMax = std::numeric_limits<uint32_t>::max();
  const auto first = function->first;
  const auto count = function->count;
  if (type.id() != duckdb::LogicalTypeId::VARCHAR || first < 1 ||
      first > kMax || count < 0 || first - 1 > kMax - count) {
    return std::nullopt;
  }
  return ScanColumn{ColumnOutput::Substring,
                    type,
                    {.skip = static_cast<uint32_t>(first - 1),
                     .take = static_cast<uint32_t>(count)}};
}

std::optional<ScanFilter> ScanFilter::Of(const duckdb::Expression& expr) {
  const auto* filter = &expr;
  if (const auto child =
        duckdb::ExpressionFilter::GetOptionalFilterChild(expr)) {
    filter = child.get();
  }
  const auto length = duckdb::ExpressionFilter::GetLengthComparison(*filter);
  if (!length || !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(
                   *length->function.input)) {
    return std::nullopt;
  }
  return ScanFilter{
    .input = {length->IsEmptiness() ? ColumnOutput::NonZeroLength
                                    : LengthOutput(length->function.kind),
              duckdb::LogicalType::BIGINT},
    .filter = duckdb::ExpressionFilter::CreateComparisonFilter(
      length->comparison, duckdb::Value::BIGINT(length->constant)),
  };
}

bool ScanFilter::AnsweredBy(const ScanColumn& column) const noexcept {
  const auto output = column.Output();
  if (input.Output() != ColumnOutput::NonZeroLength) {
    return output == input.Output();
  }
  return ScanColumn::Measures(output) ||
         (output == ColumnOutput::Substring && column.Args().skip == 0 &&
          column.Args().take != 0);
}

}  // namespace irs
