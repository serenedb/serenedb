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

std::optional<std::string_view> TextLookup::KeyOf(const Value& constant) const {
  if (constant.IsNull()) {
    return std::nullopt;
  }
  const auto type = constant.type().id();
  if (compares_lengths) {
    const bool empty =
      type == LogicalTypeId::BIGINT && BigIntValue::Get(constant) == 0;
    return empty ? std::optional{std::string_view{}} : std::nullopt;
  }
  if (type != LogicalTypeId::VARCHAR && type != LogicalTypeId::BLOB) {
    return std::nullopt;
  }
  return StringValue::Get(constant);
}

bool FindComparedEntries(TextLookup& lookup, ExpressionType comparison,
                         const Value& constant,
                         irs::codecs::text::EntryRanges& out) {
  if (constant.IsNull()) {
    out.clear();
    return true;
  }
  const auto key = lookup.KeyOf(constant);
  if (!key || (!lookup.sorted && !key->empty())) {
    return false;
  }
  if (key->empty()) {
    if (comparison == ExpressionType::COMPARE_LESSTHANOREQUALTO) {
      comparison = ExpressionType::COMPARE_EQUAL;
    } else if (comparison == ExpressionType::COMPARE_GREATERTHAN) {
      comparison = ExpressionType::COMPARE_NOTEQUAL;
    }
  }
  const auto size = lookup.lookup_size;
  switch (comparison) {
    case ExpressionType::COMPARE_EQUAL:
      out = irs::codecs::text::Normalize({lookup.Equal(*key)});
      return true;
    case ExpressionType::COMPARE_NOTEQUAL: {
      const auto [lo, hi] = lookup.Equal(*key);
      out = irs::codecs::text::Normalize({{1, lo}, {hi, size}});
      return true;
    }
    case ExpressionType::COMPARE_LESSTHAN:
      out = irs::codecs::text::Normalize({{1, lookup.Lower(*key)}});
      return true;
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      out = irs::codecs::text::Normalize({{1, lookup.Upper(*key)}});
      return true;
    case ExpressionType::COMPARE_GREATERTHAN:
      out = irs::codecs::text::Normalize({{lookup.Upper(*key), size}});
      return true;
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      out = irs::codecs::text::Normalize({{lookup.Lower(*key), size}});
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
