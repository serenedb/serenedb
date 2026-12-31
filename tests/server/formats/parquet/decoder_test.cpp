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
#include <limits>
#include <random>
#include <type_traits>
#include <vector>

#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "server/formats/parquet/encoding/bss_decoder.hpp"
#include "server/formats/parquet/encoding/bss_encoder.hpp"
#include "server/formats/parquet/encoding/dbp_decoder.hpp"
#include "server/formats/parquet/encoding/dbp_encoder.hpp"
#include "server/formats/parquet/encoding/rle_bp_decoder.hpp"
#include "tests/iresearch/tests_shared.hpp"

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
  uint64_t value = rng();
  for (auto& slot : values) {
    switch (kind) {
      case 0:
        value += rng() % 17;
        break;
      case 1:
        value = rng();
        break;
      case 2:
        break;
      default:
        value -= rng() % 1'000'000;
    }
    slot = static_cast<T>(value);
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
      for (idx_t at = 0; at < count;) {
        const auto batch = std::min<idx_t>(count - at, 1 + rng() % 700);
        encoder.Write(stream, std::span<const T>{values}.subspan(at, batch));
        at += batch;
      }
      encoder.Finish(stream);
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

template<typename T>
void CheckSplitBytes() {
  std::mt19937_64 rng{sizeof(T)};
  for (const idx_t count : {0, 1, 15, 16, 17, 100, 2048, 5000}) {
    SCOPED_TRACE(testing::Message()
                 << "bytes " << sizeof(T) << ", count " << count);
    std::vector<T> values(count);
    for (auto& value : values) {
      value = static_cast<T>(rng());
    }
    const auto* bytes = reinterpret_cast<const uint8_t*>(values.data());
    auto& allocator = duckdb::Allocator::DefaultAllocator();
    duckdb::BssEncoder encoder(allocator, count, sizeof(T));
    duckdb::MemoryStream stream(allocator);
    for (idx_t at = 0; at < count;) {
      const auto batch = std::min<idx_t>(count - at, 1 + rng() % 700);
      encoder.Write(stream, std::span<const T>{values}.subspan(at, batch));
      at += batch;
    }
    encoder.Finish(stream);
    ASSERT_EQ(count * sizeof(T), stream.GetPosition());
    for (idx_t i = 0; i < count; ++i) {
      for (idx_t b = 0; b < sizeof(T); ++b) {
        ASSERT_EQ(bytes[i * sizeof(T) + b], stream.GetData()[b * count + i])
          << "value " << i << ", byte " << b;
      }
    }
    duckdb::BssDecoder decoder(stream.GetData(),
                               static_cast<uint32_t>(stream.GetPosition()));
    for (idx_t at = 0; at < count;) {
      const auto batch = std::min<idx_t>(count - at, 1 + rng() % 700);
      if (rng() % 4 == 0) {
        decoder.Skip<T>(static_cast<uint32_t>(batch));
      } else {
        std::vector<T> decoded(batch);
        decoder.GetBatch<T>(
          reinterpret_cast<duckdb::data_ptr_t>(decoded.data()),
          static_cast<uint32_t>(batch));
        for (idx_t i = 0; i < batch; ++i) {
          ASSERT_EQ(values[at + i], decoded[i]) << "value " << at + i;
        }
      }
      at += batch;
    }
  }
}

}  // namespace

TEST(parquet_decoder_test, split_bytes_are_a_stream_per_byte_of_the_value) {
  ASSERT_NO_FATAL_FAILURE(CheckSplitBytes<uint32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckSplitBytes<uint64_t>());
}

TEST(parquet_decoder_test, a_dictionary_index_takes_the_fewest_bits) {
  using duckdb::RleBpDecoder;
  ASSERT_EQ(0, RleBpDecoder::ComputeBitWidthFromValueCount(0));
  ASSERT_EQ(1, RleBpDecoder::ComputeBitWidthFromValueCount(1));
  ASSERT_EQ(1, RleBpDecoder::ComputeBitWidthFromValueCount(2));
  for (unsigned width = 1; width < 32; ++width) {
    const auto count = idx_t{1} << width;
    ASSERT_EQ(width, RleBpDecoder::ComputeBitWidthFromValueCount(count));
    ASSERT_EQ(width + 1,
              RleBpDecoder::ComputeBitWidthFromValueCount(count + 1));
  }
}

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
