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

#include "iresearch/utils/bits/swar.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"

namespace duckdb {

class BoolEncoder {
 public:
  void Write(WriteStream& writer, std::span<const bool> values) {
    uint32_t bits = _bits;
    uint32_t count = _count;
    idx_t i = 0;
    for (; i + 8 <= values.size(); i += 8) {
      const auto flags = Load<uint64_t>(const_data_ptr_cast(values.data() + i))
                         << 7;
      bits |= static_cast<uint32_t>(SwarWord::PackFlags(flags)) << count;
      writer.Write<uint8_t>(bits);
      bits >>= 8;
    }
    for (; i < values.size(); ++i) {
      bits |= static_cast<uint32_t>(values[i]) << count;
      if (++count == 8) {
        writer.Write<uint8_t>(bits);
        bits = 0;
        count = 0;
      }
    }
    _bits = bits;
    _count = count;
  }

  void Finish(WriteStream& writer) {
    if (_count != 0) {
      writer.Write<uint8_t>(_bits);
    }
  }

 private:
  uint8_t _bits = 0;
  uint8_t _count = 0;
};

}  // namespace duckdb
