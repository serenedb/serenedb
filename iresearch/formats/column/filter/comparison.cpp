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

#include "iresearch/formats/column/filter/comparison.hpp"

#include "iresearch/formats/column/filter/filters.hpp"

namespace duckdb {

bool FindComparedEntries(TextLookup& lookup, ExpressionType comparison,
                         const Value& constant,
                         irs::codecs::text::EntryRanges& out) {
  if (!lookup.sorted || constant.type().id() != LogicalTypeId::VARCHAR) {
    return false;
  }
  if (constant.IsNull()) {
    out.clear();
    return true;
  }
  const std::string_view key = StringValue::Get(constant);
  const auto size = lookup.lookup_size;
  switch (comparison) {
    case ExpressionType::COMPARE_EQUAL:
      out =
        irs::codecs::text::Normalize({{lookup.Lower(key), lookup.Upper(key)}});
      return true;
    case ExpressionType::COMPARE_NOTEQUAL:
      out = irs::codecs::text::Normalize(
        {{1, lookup.Lower(key)}, {lookup.Upper(key), size}});
      return true;
    case ExpressionType::COMPARE_LESSTHAN:
      out = irs::codecs::text::Normalize({{1, lookup.Lower(key)}});
      return true;
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      out = irs::codecs::text::Normalize({{1, lookup.Upper(key)}});
      return true;
    case ExpressionType::COMPARE_GREATERTHAN:
      out = irs::codecs::text::Normalize({{lookup.Upper(key), size}});
      return true;
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      out = irs::codecs::text::Normalize({{lookup.Lower(key), size}});
      return true;
    default:
      return false;
  }
}

std::unique_ptr<FilterExecutor> MakeComparisonFilter(ExpressionType comparison,
                                                     Value constant) {
  return std::make_unique<ComparisonFilterExecutor>(comparison,
                                                    std::move(constant));
}

}  // namespace duckdb
