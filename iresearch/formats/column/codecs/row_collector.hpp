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

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/codecs/encoder_pool.hpp"
#include "iresearch/formats/column/write_chunk.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/encoding/piece_pool.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::codecs {

struct WrittenPart {
  Kind kind;
  duckdb::BaseStatistics stats;
  size_t front_size = 0;
  encoding::ValueList list;
  uint64_t runs = 0;
};

template<typename T>
uint64_t CountRuns(std::span<const T> values,
                   std::span<const uint8_t> nulls = {}) noexcept {
  const auto differs = [&](size_t i) IRS_FORCE_INLINE {
    return unsigned{std::memcmp(&values[i], &values[i - 1], sizeof(T)) != 0};
  };
  uint64_t runs = 1;
  if (nulls.empty()) {
    for (size_t i = 1; i < values.size(); ++i) {
      runs += differs(i);
    }
  } else {
    for (size_t i = 1; i < values.size(); ++i) {
      runs += differs(i) | unsigned{nulls[i] != nulls[i - 1]};
    }
  }
  return runs;
}

struct PartTarget {
  Compression compression;
  Encoder& encoder;
  std::unique_ptr<encoding::PiecePool>& pieces;
};

class RowCollector {
 public:
  virtual ~RowCollector() = default;

  virtual void Add(const duckdb::Vector& rows, duckdb::idx_t from,
                   duckdb::idx_t count) = 0;
  virtual size_t Bytes() const noexcept = 0;
  virtual WrittenPart Write(const PartTarget& target) = 0;
  virtual void Clear() = 0;
};

std::unique_ptr<RowCollector> CollectorOf(const duckdb::LogicalType& type,
                                          bool has_sum);

WrittenPart WriteNulls(const duckdb::LogicalType& type, const WriteRows& rows,
                       Encoder& encoder);

}  // namespace irs::codecs
