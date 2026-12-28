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

#pragma once

#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"

namespace duckdb {

inline LogicalType TextMap() {
  return LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
}

inline Value MapOf(const auto& pairs) {
  std::vector<Value> keys;
  std::vector<Value> values;
  for (const auto& [key, value] : pairs) {
    keys.emplace_back(std::string_view{key});
    values.emplace_back(std::string_view{value});
  }
  return Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, std::move(keys),
                    std::move(values));
}

inline std::string MessageOf(child_list_t<Value> fields) {
  return Value::STRUCT(std::move(fields)).ToString();
}

}  // namespace duckdb
