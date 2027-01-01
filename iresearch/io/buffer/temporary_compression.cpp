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

#include "iresearch/io/buffer/temporary_compression.hpp"

#include <lz4.h>

#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/helper.hpp"
#include "zstd.h"

namespace duckdb {

static int ZstdLevel(const TemporaryCompression::Codec codec) {
  switch (codec) {
    case TemporaryCompression::Codec::ZSTD_1:
      return 1;
    case TemporaryCompression::Codec::ZSTD_3:
      return 3;
    case TemporaryCompression::Codec::ZSTD_5:
      return 5;
    case TemporaryCompression::Codec::NONE:
    case TemporaryCompression::Codec::LZ4:
      break;
  }
  SDB_UNREACHABLE();
}

static constexpr idx_t CHOICES_PER_PROBE = 16;

bool TemporaryCompression::LeavesOut(const MemoryTag tag) {
  static constexpr idx_t MOST_MISSES = 4;
  auto& missed_in_a_row = misses[static_cast<size_t>(tag)];
  const auto missed = missed_in_a_row.load(std::memory_order_relaxed);
  if (missed < MOST_MISSES || missed % CHOICES_PER_PROBE == 0) {
    return false;
  }
  missed_in_a_row.fetch_add(1, std::memory_order_relaxed);
  return true;
}

TemporaryCompression::Codec TemporaryCompression::Choose(const MemoryTag tag) {
  if (LeavesOut(tag)) {
    return Codec::NONE;
  }
  const auto current = best.load(std::memory_order_relaxed);
  const auto choice = choices.fetch_add(1, std::memory_order_relaxed);
  if (choice % CHOICES_PER_PROBE != CHOICES_PER_PROBE - 1) {
    return static_cast<Codec>(current);
  }
  const auto& cost = costs[current];
  const auto waits_for_disk = cost.write.load(std::memory_order_relaxed) >
                              cost.compress.load(std::memory_order_relaxed);
  if (waits_for_disk && choice / CHOICES_PER_PROBE % 2 == 0) {
    return static_cast<Codec>(std::min(current + 1, CODECS - 1));
  }
  return static_cast<Codec>(std::max(current, weakest + 1) - 1);
}

int64_t TemporaryCompression::WeightedTotal(const size_t codec) const {
  static constexpr int64_t LEAST_GAIN_WITHOUT_COMPRESSION = 2;
  const auto& cost = costs[codec];
  const auto total = cost.compress.load(std::memory_order_relaxed) +
                     cost.write.load(std::memory_order_relaxed);
  return codec == static_cast<size_t>(Codec::NONE)
           ? LEAST_GAIN_WITHOUT_COMPRESSION * total
           : total;
}

void TemporaryCompression::Note(const MemoryTag tag, const Codec codec,
                                const bool shrank, const idx_t bytes,
                                const int64_t compress_ns,
                                const int64_t write_ns) {
  static constexpr int64_t WEIGHT = 8;
  if (shrank) {
    misses[static_cast<size_t>(tag)].store(0, std::memory_order_relaxed);
  } else if (codec != Codec::NONE) {
    misses[static_cast<size_t>(tag)].fetch_add(1, std::memory_order_relaxed);
  }
  const auto index = static_cast<size_t>(codec);
  if (index < weakest) {
    return;
  }
  const auto current = best.load(std::memory_order_relaxed);
  auto& cost = costs[index];
  const auto next = [&](const std::atomic<int64_t>& mean, const int64_t ns) {
    const auto per_mb = ns * (int64_t(1) << 20) / static_cast<int64_t>(bytes);
    const auto before = mean.load(std::memory_order_relaxed);
    return before == 0 ? per_mb : before + (per_mb - before) / WEIGHT;
  };
  cost.compress.store(next(cost.compress, compress_ns),
                      std::memory_order_relaxed);
  cost.write.store(next(cost.write, write_ns), std::memory_order_relaxed);
  if (index != current &&
      WEIGHT * WeightedTotal(index) < (WEIGHT - 1) * WeightedTotal(current)) {
    best.store(index, std::memory_order_relaxed);
  }
}

idx_t TemporaryCompression::Compress(const Codec codec,
                                     const const_data_ptr_t from,
                                     const idx_t size, const data_ptr_t to,
                                     const idx_t room) {
  if (codec == Codec::NONE) {
    return 0;
  }
  if (codec == Codec::LZ4) {
    return size > LZ4_MAX_INPUT_SIZE
             ? 0
             : static_cast<idx_t>(LZ4_compress_default(
                 const_char_ptr_cast(from), char_ptr_cast(to),
                 static_cast<int>(size), static_cast<int>(room)));
  }
  const auto stored = ZSTD_compress(to, room, from, size, ZstdLevel(codec));
  return ZSTD_isError(stored) ? 0 : stored;
}

bool TemporaryCompression::Decompress(const Codec codec,
                                      const const_data_ptr_t from,
                                      const idx_t stored_size,
                                      const data_ptr_t to, const idx_t size) {
  if (codec == Codec::LZ4) {
    const auto read = LZ4_decompress_safe(
      const_char_ptr_cast(from), char_ptr_cast(to),
      static_cast<int>(stored_size), static_cast<int>(size));
    return read >= 0 && static_cast<idx_t>(read) == size;
  }
  return ZSTD_decompress(to, size, from, stored_size) == size;
}

}  // namespace duckdb
