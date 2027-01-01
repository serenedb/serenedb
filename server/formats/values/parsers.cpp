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

#include "server/formats/values/parsers.hpp"

namespace duckdb {

static bool HasValueParser(const LogicalType& type) {
  static const StrpTimeFormat NO_FORMAT;
  const ValueParseContext context{&NO_FORMAT, &NO_FORMAT, nullptr, '.'};
  return VisitValueParser<TextForm::DuckDB>(
    type, context, [](auto, auto) { return true; }, [] { return false; });
}

bool ParsesTextDirectly(const LogicalType& type, char thousands_separator,
                        bool zone_names) {
  if (thousands_separator != '\0' && type.IsNumeric()) {
    return false;
  }
  if (type.id() == LogicalTypeId::TIMESTAMP_TZ ||
      type.id() == LogicalTypeId::TIMESTAMP_TZ_NS) {
    return !zone_names;
  }
  return HasValueParser(type);
}

bool ValueParses(const LogicalType& type, const char* value, idx_t size,
                 const ValueParseContext& context) {
  return WithValueParser<TextForm::DuckDBStrict>(
    type, context, [&](auto parsed, auto parse) {
      typename decltype(parsed)::type out;
      return parse(value, size, out);
    });
}

}  // namespace duckdb
