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

#include "iresearch/vector/operations/create_sort_key.hpp"

namespace duckdb {

struct OrderedValue {
  static bool NeedsPayload(const LogicalType& type);

  static void EncodePayload(const Vector& input, idx_t count, Vector& result);

  static void Encode(const Vector& input, idx_t count, OrderModifiers modifiers,
                     Vector& result);

  static bool EncodeOrder(const Vector& input, idx_t count,
                          OrderModifiers modifiers, Vector& result);

  static idx_t OrderSize(const string_t& key) {
    const auto size = key.GetSize() - 1;
    return key.GetData()[size] ? size / 2 : size;
  }

  static void Decode(string_t key, Vector& result, idx_t row,
                     OrderModifiers modifiers);
};

}  // namespace duckdb
