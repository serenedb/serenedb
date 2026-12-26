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

#include <array>
#include <atomic>
#include <cstdint>

#include "iresearch/common/constants.hpp"
#include "iresearch/common/enums/memory_tag.hpp"

namespace duckdb {

class TemporaryCompression {
 public:
  enum class Codec : uint8_t {
    NONE,
    LZ4,
    ZSTD_1,
    ZSTD_3,
    ZSTD_5,
  };

  explicit TemporaryCompression(const Codec weakest)
    : weakest(static_cast<size_t>(weakest)) {}

  Codec Choose(MemoryTag tag);
  void Note(MemoryTag tag, Codec codec, bool shrank, idx_t bytes,
            int64_t compress_ns, int64_t write_ns);

  static idx_t Compress(Codec codec, const_data_ptr_t from, idx_t size,
                        data_ptr_t to, idx_t room);
  static bool Decompress(Codec codec, const_data_ptr_t from, idx_t stored_size,
                         data_ptr_t to, idx_t size);

 private:
  static constexpr size_t CODECS = static_cast<size_t>(Codec::ZSTD_5) + 1;

  struct Cost {
    std::atomic<int64_t> compress{0};
    std::atomic<int64_t> write{0};
  };

  bool LeavesOut(MemoryTag tag);
  int64_t WeightedTotal(size_t codec) const;

  const size_t weakest;
  std::array<Cost, CODECS> costs;
  std::atomic<size_t> best{static_cast<size_t>(Codec::LZ4)};
  std::atomic<idx_t> choices{0};
  std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> misses{};
};

}  // namespace duckdb
