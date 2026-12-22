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

#include <absl/strings/match.h>

#include "server/session/client_context.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "server/session/settings/read.hpp"

namespace irs {

duckdb::Value GetSetting(duckdb::ClientContext& context,
                         std::string_view name) {
  duckdb::Value value;
  auto found = context.TryGetCurrentSetting(duckdb::Identifier{name}, value);
  SDB_ASSERT(found);
  SDB_ASSERT(!value.IsNull());
  return value;
}

uint32_t GetIntSetting(duckdb::ClientContext& context, std::string_view name) {
  return GetSetting(context, name).GetValue<uint32_t>();
}

int64_t GetSignedIntSetting(duckdb::ClientContext& context,
                            std::string_view name) {
  return GetSetting(context, name).GetValue<int64_t>();
}

double GetDoubleSetting(duckdb::ClientContext& context, std::string_view name) {
  return GetSetting(context, name).GetValue<double>();
}

bool GetBoolSetting(duckdb::ClientContext& context, std::string_view name) {
  return GetSetting(context, name).GetValue<bool>();
}

uint32_t GetEnumSetting(duckdb::ClientContext& context, std::string_view name,
                        std::span<const std::string_view> options) {
  const auto v = GetSetting(context, name);
  const std::string_view value = duckdb::StringValue::Get(v);
  for (uint32_t i = 0; i != options.size(); ++i) {
    if (absl::EqualsIgnoreCase(value, options[i])) {
      return i;
    }
  }
  return static_cast<uint32_t>(options.size());
}

}  // namespace irs
