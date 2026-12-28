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

#include <absl/algorithm/container.h>

#include <iresearch/common/types.hpp>
#include <string>
#include <utility>
#include <vector>

namespace sdb::search {

struct KeyExpression {
  bool operator==(const KeyExpression& other) const {
    return bytes == other.bytes &&
           absl::c_equal(types, other.types,
                         [](const auto& type, const auto& same) {
                           return type.EqualsIncludingCollation(same);
                         });
  }

  template<typename H>
  friend H AbslHashValue(H h, const KeyExpression& expression) {
    return H::combine(std::move(h), expression.bytes);
  }

  bool Empty() const noexcept { return bytes.empty(); }

  std::string bytes;
  std::vector<duckdb::LogicalType> types;
};

}  // namespace sdb::search
