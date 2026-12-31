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

#include <algorithm>
#include <cstdint>
#include <span>
#include <utility>

#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "server/formats/parquet/decode_utils.hpp"

namespace duckdb {

class RleBpEncoder {
 public:
  explicit RleBpEncoder(uint32_t bit_width, bool starts_with_width = false)
    : _bit_width{bit_width}, _width_pending{starts_with_width} {}

  template<typename T>
  void Write(WriteStream& writer, std::span<const T> values) {
    WriteWidth(writer);
    while (!values.empty()) {
      if (_literal_count != 0) {
        const auto count =
          std::min<idx_t>(values.size(), kLiterals - _literal_count);
        absl::c_copy(values.first(count), _literals + _literal_count);
        values = values.subspan(count);
        _literal_count += count;
        if (_literal_count == kLiterals) {
          WriteLiterals(writer);
        }
        continue;
      }
      if (_repeats == 0) {
        _repeated = values.front();
      }
      const uint32_t repeated = _repeated;
      const auto other = absl::c_find_if(
        values, [&](const T value) { return value != repeated; });
      _repeats += other - values.begin();
      values = {other, values.end()};
      if (values.empty()) {
        return;
      }
      if (_repeats >= kMinRepeats) {
        WriteRepeats(writer);
      } else {
        std::fill_n(_literals, _repeats, repeated);
        _literal_count = std::exchange(_repeats, 0);
      }
    }
  }

  void WriteRepeated(uint32_t value, idx_t count) {
    D_ASSERT(_literal_count == 0 && _repeats == 0);
    _repeated = value;
    _repeats = count;
  }

  void Finish(WriteStream& writer) {
    WriteWidth(writer);
    if (_repeats != 0) {
      WriteRepeats(writer);
    } else if (_literal_count != 0) {
      WriteLiterals(writer);
    }
  }

 private:
  static constexpr idx_t kMinRepeats = 4;
  static constexpr idx_t kLiterals = 256;
  static_assert(kLiterals %
                  BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE ==
                0);

  void WriteWidth(WriteStream& writer) {
    if (std::exchange(_width_pending, false)) {
      writer.Write<uint8_t>(_bit_width);
    }
  }

  void WriteRepeats(WriteStream& writer) {
    writer.WriteVarint(std::exchange(_repeats, 0) << 1);
    for (uint32_t shift = 0; shift < _bit_width; shift += 8) {
      writer.Write<uint8_t>(_repeated >> shift);
    }
  }

  void WriteLiterals(WriteStream& writer) {
    writer.WriteVarint(kLiterals / 8 << 1 | 1);
    uint32_t packed[kLiterals];
    ParquetDecodeUtils::BitPackAligned(_literals, data_ptr_cast(packed),
                                       kLiterals, _bit_width);
    writer.WriteData(data_ptr_cast(packed), kLiterals * _bit_width / 8);
    _literal_count = 0;
  }

  const uint32_t _bit_width;
  uint32_t _repeated = 0;
  idx_t _repeats = 0;
  idx_t _literal_count = 0;
  bool _width_pending;
  uint32_t _literals[kLiterals] = {};
};

}  // namespace duckdb
