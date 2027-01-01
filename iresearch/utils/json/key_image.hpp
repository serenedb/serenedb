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

#include <algorithm>
#include <cstdint>
#include <string_view>

#include "iresearch/utils/helper.hpp"

namespace duckdb {

class JSONKeyImage {
 public:
  static constexpr idx_t BYTES = 2 * sizeof(uint64_t);

  JSONKeyImage() = default;
  explicit JSONKeyImage(std::string_view key) : size(key.size()) {
    const auto* const data = const_data_ptr_cast(key.data());
    if (size >= sizeof(uint64_t)) {
      first = Load<uint64_t>(data);
      last = Load<uint64_t>(data + std::min(size, BYTES) - sizeof(uint64_t));
    } else if (size >= sizeof(uint32_t)) {
      first = Load<uint32_t>(data);
      last = Load<uint32_t>(data + size - sizeof(uint32_t));
    } else if (size != 0) {
      first = data[0] | data[size / 2] << 8 | data[size - 1] << 16;
    }
  }

  bool operator==(const JSONKeyImage& other) const = default;

  bool ShowsWholeKey() const { return size <= BYTES; }

 private:
  uint64_t first = 0;
  uint64_t last = 0;
  idx_t size = 0;
};

}  // namespace duckdb
