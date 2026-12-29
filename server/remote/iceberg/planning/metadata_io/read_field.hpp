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

#include <optional>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/iterator.hpp"

namespace duckdb {

template<typename T, typename ENTRY>
T ReadRequiredField(const char* name, const ENTRY& entry) {
  if (!entry.IsValid()) {
    throw InvalidConfigurationException("required field '%s' is NULL!", name);
  }
  return entry.GetValueUnsafe();
}

template<typename T, typename ENTRY>
std::optional<T> ReadOptionalField(const ENTRY& entry) {
  if (!entry.IsValid()) {
    return std::nullopt;
  }
  return entry.GetValueUnsafe();
}

template<typename ENTRY>
Value ReadBlobField(const ENTRY& entry) {
  if (!entry.IsValid()) {
    return Value(LogicalType::BLOB);
  }
  return Value::BLOB_RAW(entry.GetValueUnsafe().AsView());
}

}  // namespace duckdb
