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
#include <functional>
#include <limits>
#include <span>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "server/formats/parquet/decode_utils.hpp"

namespace duckdb {

class DbpEncoder {
 public:
  explicit DbpEncoder(idx_t total_count) : _total_count{total_count} {}

  template<typename T, typename Project = std::identity>
  void Write(WriteStream& writer, std::span<const T> values,
             Project project = {}) {
    if (values.empty()) {
      return;
    }
    const auto value_at = [&](idx_t i) IRS_FORCE_INLINE {
      return static_cast<uint64_t>(static_cast<int64_t>(project(values[i])));
    };
    idx_t begin = 0;
    if (_count == 0) {
      WriteHeader(writer, value_at(0));
      begin = 1;
    }
    _count += values.size();
    while (begin != values.size()) {
      const auto count =
        std::min<idx_t>(values.size() - begin, kBlockValues - _block_count);
      auto* const deltas = _deltas + _block_count;
      deltas[0] = value_at(begin) - _previous;
      for (idx_t i = 1; i < count; ++i) {
        deltas[i] = value_at(begin + i) - value_at(begin + i - 1);
      }
      begin += count;
      _previous = value_at(begin - 1);
      _block_count += count;
      if (_block_count == kBlockValues) {
        WriteBlock(writer);
      }
    }
  }

  void Finish(WriteStream& writer) {
    if (_count != _total_count) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("value count mismatch when writing DELTA_BINARY_PACKED"));
    }
    if (_count == 0) {
      WriteHeader(writer, 0);
    }
    if (_block_count != 0) {
      WriteBlock(writer);
    }
  }

 private:
  static constexpr idx_t kBlockValues = 2048;
  static constexpr idx_t kMiniblocks = 8;
  static constexpr idx_t kMiniblockValues = kBlockValues / kMiniblocks;
  static_assert(kBlockValues % 128 == 0 &&
                kMiniblockValues %
                    BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE ==
                  0);

  void WriteHeader(WriteStream& writer, uint64_t first) {
    writer.WriteVarint(kBlockValues);
    writer.WriteVarint(kMiniblocks);
    writer.WriteVarint(_total_count);
    writer.WriteVarint(EncodingUtil::ZigZagEncode(static_cast<int64_t>(first)));
    _previous = first;
  }

  void WriteBlock(WriteStream& writer) {
    const auto count = std::exchange(_block_count, 0);
    auto lowest = std::numeric_limits<int64_t>::max();
    for (idx_t i = 0; i < count; ++i) {
      lowest = std::min(lowest, static_cast<int64_t>(_deltas[i]));
    }
    for (idx_t i = 0; i < count; ++i) {
      _deltas[i] -= static_cast<uint64_t>(lowest);
    }
    const auto miniblocks = (count + kMiniblockValues - 1) / kMiniblockValues;
    std::fill(_deltas + count, _deltas + miniblocks * kMiniblockValues, 0);

    writer.WriteVarint(EncodingUtil::ZigZagEncode(lowest));
    bitpacking_width_t widths[kMiniblocks] = {};
    for (idx_t i = 0; i < miniblocks; ++i) {
      widths[i] = BitpackingPrimitives::MinimumBitWidth(
        _deltas + i * kMiniblockValues, kMiniblockValues);
    }
    writer.WriteData(widths, kMiniblocks);
    for (idx_t i = 0; i < miniblocks; ++i) {
      data_t packed[kMiniblockValues * sizeof(uint64_t)];
      ParquetDecodeUtils::BitPackAligned(_deltas + i * kMiniblockValues, packed,
                                         kMiniblockValues, widths[i]);
      writer.WriteData(packed, kMiniblockValues * widths[i] / 8);
    }
  }

  const idx_t _total_count;
  idx_t _count = 0;
  idx_t _block_count = 0;
  uint64_t _previous = 0;
  uint64_t _deltas[kBlockValues];
};

}  // namespace duckdb
