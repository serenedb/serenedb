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

#include <cstdint>
#include <span>

namespace duckdb {
namespace text {

struct TextUnit {
  const uint8_t* data;
  uint32_t compressed_size;
  uint32_t size;
};

struct LoadedUnit {
  const uint8_t* data;
  uint32_t size;
};

LoadedUnit LoadUnit(const TextUnit& unit,
                    std::span<const uint8_t> dictionary = {});

class TextUnitReader {
 public:
  TextUnitReader(LoadedUnit unit, uint32_t array_count);

  template<typename T>
  const T* Read(uint32_t& count) {
    count = counts[array++];
    auto result = reinterpret_cast<const T*>(position);
    position += static_cast<uint64_t>(count) * sizeof(T);
    Check();
    return result;
  }
  template<typename T>
  const T* Read() {
    uint32_t count;
    return Read<T>(count);
  }

 private:
  void Check() const;

  const uint32_t* counts;
  const uint8_t* position;
  const uint8_t* end;
  uint32_t array;
};

struct CodePointTable {
  const uint16_t* stage1;
  const uint16_t* stage2;

  uint16_t Get(uint32_t c) const { return stage2[stage1[c >> 6] + (c & 0x3F)]; }
};

}  // namespace text
}  // namespace duckdb
