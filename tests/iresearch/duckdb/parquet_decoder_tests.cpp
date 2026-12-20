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

#include <algorithm>
#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/bitpacking.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/parquet/parquet_dbp_decoder.hpp>
#include <iresearch/parquet/parquet_dbp_encoder.hpp>
#include <iresearch/parquet/parquet_rle_bp_decoder.hpp>
#include <limits>
#include <random>
#include <type_traits>
#include <vector>

#include "tests_shared.hpp"

namespace {

using duckdb::BitpackingPrimitives;
using duckdb::idx_t;

void PutVarint(std::vector<uint8_t>& out, uint64_t value) {
  while (value >= 0x80) {
    out.push_back(static_cast<uint8_t>(value | 0x80));
    value >>= 7;
  }
  out.push_back(static_cast<uint8_t>(value));
}

struct Runs {
  std::vector<uint8_t> bytes;
  std::vector<uint32_t> values;
};

Runs RandomRuns(std::mt19937_64& rng, unsigned width, idx_t count) {
  const uint32_t mask = width == 32 ? ~uint32_t{0} : (uint32_t{1} << width) - 1;
  Runs runs;
  while (runs.values.size() < count) {
    if (rng() % 2 == 0) {
      const idx_t groups = 1 + rng() % 70;
      std::vector<uint32_t> literals(groups * 8);
      for (auto& value : literals) {
        value = static_cast<uint32_t>(rng()) & mask;
      }
      PutVarint(runs.bytes, groups << 1 | 1);
      std::vector<uint32_t> padded = literals;
      padded.resize(BitpackingPrimitives::RoundUpToAlgorithmGroupSize(
        static_cast<idx_t>(literals.size())));
      std::vector<uint8_t> packed(
        BitpackingPrimitives::GetRequiredSize(padded.size(), width));
      BitpackingPrimitives::PackBuffer<uint32_t, true>(
        packed.data(), padded.data(), padded.size(),
        static_cast<duckdb::bitpacking_width_t>(width));
      packed.resize(groups * width);
      runs.bytes.insert(runs.bytes.end(), packed.begin(), packed.end());
      runs.values.insert(runs.values.end(), literals.begin(), literals.end());
    } else {
      const idx_t length = 1 + rng() % 100;
      const uint32_t value = static_cast<uint32_t>(rng()) & mask;
      PutVarint(runs.bytes, length << 1);
      for (unsigned byte = 0; byte < (width + 7) / 8; ++byte) {
        runs.bytes.push_back(static_cast<uint8_t>(value >> (8 * byte)));
      }
      runs.values.insert(runs.values.end(), length, value);
    }
  }
  return runs;
}

template<typename T>
void CheckRuns(unsigned width) {
  SCOPED_TRACE(testing::Message()
               << "bits " << 8 * sizeof(T) << ", width " << width);
  std::mt19937_64 rng{width};
  auto runs = RandomRuns(rng, width, 20'000);
  duckdb::RleBpDecoder decoder(runs.bytes.data(),
                               static_cast<uint32_t>(runs.bytes.size()), width);
  idx_t at = 0;
  while (at < runs.values.size()) {
    const auto left = runs.values.size() - at;
    const auto count = std::min<idx_t>(left, 1 + rng() % 600);
    if (rng() % 4 == 0) {
      decoder.Skip(static_cast<uint32_t>(count));
    } else {
      std::vector<T> decoded(count);
      decoder.GetBatch<T>(reinterpret_cast<duckdb::data_ptr_t>(decoded.data()),
                          static_cast<uint32_t>(count));
      for (idx_t i = 0; i < count; ++i) {
        ASSERT_EQ(static_cast<T>(runs.values[at + i]), decoded[i])
          << "value " << at + i;
      }
    }
    at += count;
  }
}

template<typename T>
std::vector<T> DeltaValues(std::mt19937_64& rng, unsigned kind, idx_t count) {
  std::vector<T> values(count);
  T value = static_cast<T>(rng());
  for (auto& slot : values) {
    switch (kind) {
      case 0:
        value = static_cast<T>(value + static_cast<T>(rng() % 17));
        break;
      case 1:
        value = static_cast<T>(rng());
        break;
      case 2:
        break;
      default:
        value = static_cast<T>(value - static_cast<T>(rng() % 1'000'000));
    }
    slot = value;
  }
  return values;
}

template<typename T>
void CheckDeltas() {
  constexpr idx_t kTrailer = 13;
  for (unsigned kind = 0; kind != 4; ++kind) {
    for (const idx_t count : {1, 2, 33, 255, 256, 257, 2048, 2049, 10'000}) {
      SCOPED_TRACE(testing::Message() << "bits " << 8 * sizeof(T) << ", kind "
                                      << kind << ", count " << count);
      std::mt19937_64 rng{kind * 100 + count};
      const auto values = DeltaValues<T>(rng, kind, count);
      duckdb::MemoryStream stream(duckdb::Allocator::DefaultAllocator());
      duckdb::DbpEncoder encoder(count);
      encoder.BeginWrite(stream, values[0]);
      for (idx_t i = 1; i < count; ++i) {
        encoder.WriteValue(stream, values[i]);
      }
      encoder.FinishWrite(stream);
      const idx_t encoded = stream.GetPosition();
      for (idx_t i = 0; i < kTrailer; ++i) {
        stream.Write(static_cast<uint8_t>(0xA5));
      }
      duckdb::DbpDecoder decoder(stream.GetData(),
                                 static_cast<uint32_t>(stream.GetPosition()));
      ASSERT_EQ(count, decoder.TotalValues());
      idx_t at = 0;
      while (at < count) {
        const auto batch = std::min<idx_t>(count - at, 1 + rng() % 700);
        if (rng() % 4 == 0) {
          decoder.Skip<T>(batch);
        } else {
          std::vector<T> decoded(batch);
          decoder.GetBatch<T>(
            reinterpret_cast<duckdb::data_ptr_t>(decoded.data()), batch);
          for (idx_t i = 0; i < batch; ++i) {
            ASSERT_EQ(values[at + i], decoded[i]) << "value " << at + i;
          }
        }
        at += batch;
      }
      decoder.Finalize();
      const auto rest = decoder.BufferPtr();
      ASSERT_EQ(kTrailer, rest.len);
      ASSERT_EQ(stream.GetData() + encoded, rest.ptr);
    }
  }
}

}  // namespace

TEST(parquet_decoder_test, literal_and_repeated_runs_decode_in_any_batches) {
  for (unsigned width = 1; width <= 32; ++width) {
    ASSERT_NO_FATAL_FAILURE(CheckRuns<uint32_t>(width));
  }
  for (unsigned width = 1; width <= 8; ++width) {
    ASSERT_NO_FATAL_FAILURE(CheckRuns<uint8_t>(width));
  }
}

TEST(parquet_decoder_test, deltas_decode_in_any_batches) {
  ASSERT_NO_FATAL_FAILURE(CheckDeltas<int32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckDeltas<int64_t>());
  ASSERT_NO_FATAL_FAILURE(CheckDeltas<uint32_t>());
}
