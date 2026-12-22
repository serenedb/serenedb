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

#include <benchmark/benchmark.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <iresearch/common/bitpacking.hpp>
#include <iresearch/parquet/parquet_dbp_decoder.hpp>
#include <iresearch/parquet/parquet_rle_bp_decoder.hpp>
#include <iterator>
#include <random>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/numeric/numeric_kernels.hpp"
#include "iresearch/formats/posting/block_kernels.hpp"
#include "iresearch/utils/packed_block.hpp"

namespace {

namespace bitpack = irs::bitpack;
namespace numeric = irs::codecs::numeric;
namespace postings = irs::block_codec;

using duckdb::BitpackingPrimitives;

constexpr size_t kValues = 2 * numeric::kBlockValues;
constexpr size_t kPage = 4096;
constexpr size_t kPlacements = 8;

template<typename T>
class PageBuffer {
 public:
  explicit PageBuffer(size_t count) : _bytes(count * sizeof(T) + 2 * kPage) {
    const auto address = reinterpret_cast<uintptr_t>(_bytes.data());
    _base = _bytes.data() + (kPage - address % kPage) % kPage;
  }

  PageBuffer(PageBuffer&&) = default;
  PageBuffer& operator=(PageBuffer&&) = default;

  T* data() noexcept { return reinterpret_cast<T*>(_base); }

  T* Next() noexcept {
    return reinterpret_cast<T*>(_base +
                                _turn++ % kPlacements * (kPage / kPlacements));
  }

 private:
  std::vector<irs::byte_type> _bytes;
  irs::byte_type* _base;
  size_t _turn = 0;
};

template<typename T>
PageBuffer<T> Values(unsigned width) {
  std::mt19937_64 rng{width};
  const uint64_t mask = width >= 64 ? ~uint64_t{0} : (uint64_t{1} << width) - 1;
  PageBuffer<T> values(kValues);
  for (size_t i = 0; i != kValues; ++i) {
    values.data()[i] = static_cast<T>(rng() & mask);
  }
  return values;
}

template<typename T>
void StreamWidths(benchmark::internal::Benchmark* b) {
  for (int width = 0; width <= static_cast<int>(8 * sizeof(T)); ++width) {
    b->Arg(width);
  }
}

template<typename T>
void BmStreamUnpack(benchmark::State& state) {
  const auto width = static_cast<duckdb::bitpacking_width_t>(state.range(0));
  auto values = Values<T>(width);
  PageBuffer<uint8_t> packed(
    BitpackingPrimitives::GetRequiredSize(kValues, width));
  BitpackingPrimitives::PackBuffer<T, true>(packed.data(), values.data(),
                                            kValues, width);
  PageBuffer<T> out(kValues);
  for (auto _ : state) {
    auto* to = out.Next();
    BitpackingPrimitives::UnPackBuffer<T>(
      reinterpret_cast<duckdb::data_ptr_t>(to), packed.data(), kValues, width);
    benchmark::DoNotOptimize(to);
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

template<typename T>
void BmStreamPack(benchmark::State& state) {
  const auto width = static_cast<duckdb::bitpacking_width_t>(state.range(0));
  auto values = Values<T>(width);
  PageBuffer<uint8_t> packed(
    BitpackingPrimitives::GetRequiredSize(kValues, width));
  for (auto _ : state) {
    auto* to = packed.Next();
    BitpackingPrimitives::PackBuffer<T, true>(to, values.data(), kValues,
                                              width);
    benchmark::DoNotOptimize(to);
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

template<typename T, typename Primitives = BitpackingPrimitives>
void UnpackWithFrame(duckdb::const_data_ptr_t in, T* out, duckdb::idx_t count,
                     duckdb::bitpacking_width_t width, T frame) {
  auto* to = reinterpret_cast<duckdb::data_ptr_t>(out);
  if constexpr (requires {
                  Primitives::template UnPackBufferWithFrame<T>(to, in, count,
                                                                width, frame);
                }) {
    Primitives::template UnPackBufferWithFrame<T>(to, in, count, width, frame);
  } else {
    BitpackingPrimitives::UnPackBuffer<T>(to, in, count, width);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      out[i] = static_cast<T>(out[i] + frame);
    }
  }
}

template<typename T>
void BmStreamFrame(benchmark::State& state) {
  const auto width = static_cast<duckdb::bitpacking_width_t>(state.range(0));
  auto values = Values<T>(width);
  PageBuffer<uint8_t> packed(
    BitpackingPrimitives::GetRequiredSize(kValues, width));
  BitpackingPrimitives::PackBuffer<T, true>(packed.data(), values.data(),
                                            kValues, width);
  PageBuffer<T> out(kValues);
  const auto frame = static_cast<T>(values.data()[0] | 1);
  for (auto _ : state) {
    auto* to = out.Next();
    UnpackWithFrame<T>(packed.data(), to, kValues, width, frame);
    benchmark::DoNotOptimize(to);
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

constexpr duckdb::idx_t kGroup =
  BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;

template<typename T>
void BmStreamGroups(benchmark::State& state) {
  const auto width = static_cast<duckdb::bitpacking_width_t>(state.range(0));
  auto values = Values<T>(width);
  PageBuffer<uint8_t> packed(
    BitpackingPrimitives::GetRequiredSize(kValues, width));
  BitpackingPrimitives::PackBuffer<T, true>(packed.data(), values.data(),
                                            kValues, width);
  PageBuffer<T> out(kValues);
  const auto group_bytes = kGroup * width / 8;
  for (auto _ : state) {
    auto* to = out.Next();
    for (size_t g = 0; g != kValues / kGroup; ++g) {
      BitpackingPrimitives::UnPackBlock<T>(
        reinterpret_cast<duckdb::data_ptr_t>(to + g * kGroup),
        packed.data() + g * group_bytes, width);
    }
    benchmark::DoNotOptimize(to);
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

template<typename T>
void BmStreamPackGroups(benchmark::State& state) {
  const auto width = static_cast<duckdb::bitpacking_width_t>(state.range(0));
  auto values = Values<T>(width);
  PageBuffer<uint8_t> packed(
    BitpackingPrimitives::GetRequiredSize(kValues, width));
  const auto group_bytes = kGroup * width / 8;
  for (auto _ : state) {
    auto* to = packed.Next();
    for (size_t g = 0; g != kValues / kGroup; ++g) {
      BitpackingPrimitives::PackBuffer<T, true>(
        to + g * group_bytes, values.data() + g * kGroup, kGroup, width);
    }
    benchmark::DoNotOptimize(to);
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

void PutVarint(std::vector<uint8_t>& out, uint64_t value) {
  while (value >= 0x80) {
    out.push_back(static_cast<uint8_t>(value | 0x80));
    value >>= 7;
  }
  out.push_back(static_cast<uint8_t>(value));
}

template<typename T>
void PutPacked(std::vector<uint8_t>& out, const T* values, duckdb::idx_t count,
               duckdb::bitpacking_width_t width, size_t bytes) {
  std::vector<uint8_t> packed(
    BitpackingPrimitives::GetRequiredSize(count, width));
  BitpackingPrimitives::PackBuffer<T, true>(
    packed.data(), const_cast<T*>(values), count, width);
  out.insert(out.end(), packed.begin(), packed.begin() + bytes);
}

template<typename T>
void BmParquetLiterals(benchmark::State& state) {
  constexpr size_t kRun = 504;
  constexpr size_t kRuns = 8;
  constexpr uint32_t kBatches[] = {2048, 1021, 500, 257};
  const auto width = static_cast<duckdb::bitpacking_width_t>(state.range(0));
  auto values = Values<uint32_t>(width);
  std::vector<uint8_t> bytes;
  for (size_t run = 0; run != kRuns; ++run) {
    PutVarint(bytes, kRun / 8 << 1 | 1);
    PutPacked<uint32_t>(bytes, values.data() + run * 32, kRun + 8, width,
                        kRun / 8 * width);
  }
  PageBuffer<T> out(2048);
  for (auto _ : state) {
    duckdb::RleBpDecoder decoder(bytes.data(),
                                 static_cast<uint32_t>(bytes.size()), width);
    size_t left = kRun * kRuns;
    for (size_t batch = 0; left != 0; ++batch) {
      const auto count = static_cast<uint32_t>(
        std::min<size_t>(left, kBatches[batch % std::size(kBatches)]));
      auto* to = out.Next();
      decoder.GetBatch<T>(reinterpret_cast<duckdb::data_ptr_t>(to), count);
      benchmark::DoNotOptimize(to);
      benchmark::ClobberMemory();
      left -= count;
    }
  }
  state.SetItemsProcessed(
    static_cast<int64_t>(state.iterations() * kRun * kRuns));
}

template<typename T>
void BmParquetShortRuns(benchmark::State& state) {
  constexpr size_t kLiterals = 8;
  constexpr size_t kRepeats = 12;
  constexpr size_t kRuns = 102;
  const auto width = static_cast<duckdb::bitpacking_width_t>(state.range(0));
  auto values = Values<uint32_t>(width);
  std::vector<uint8_t> bytes;
  for (size_t run = 0; run != kRuns; ++run) {
    const auto* from = values.data() + run * kLiterals;
    PutVarint(bytes, kLiterals / 8 << 1 | 1);
    PutPacked<uint32_t>(bytes, from, 32, width, width);
    PutVarint(bytes, kRepeats << 1);
    const auto* repeated = reinterpret_cast<const uint8_t*>(from);
    bytes.insert(bytes.end(), repeated, repeated + (width + 7) / 8);
  }
  constexpr uint32_t kCount = kRuns * (kLiterals + kRepeats);
  PageBuffer<T> out(2048);
  for (auto _ : state) {
    duckdb::RleBpDecoder decoder(bytes.data(),
                                 static_cast<uint32_t>(bytes.size()), width);
    auto* to = out.Next();
    decoder.GetBatch<T>(reinterpret_cast<duckdb::data_ptr_t>(to), kCount);
    benchmark::DoNotOptimize(to);
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kCount));
}

template<typename T>
void BmParquetDeltas(benchmark::State& state) {
  constexpr size_t kBlock = 2048;
  constexpr size_t kMiniblocks = 8;
  constexpr size_t kBlocks = 2;
  constexpr size_t kMiniblock = kBlock / kMiniblocks;
  const auto width = static_cast<duckdb::bitpacking_width_t>(state.range(0));
  auto values = Values<uint64_t>(width);
  std::vector<uint8_t> bytes;
  PutVarint(bytes, kBlock);
  PutVarint(bytes, kMiniblocks);
  PutVarint(bytes, 1 + kBlocks * kBlock);
  PutVarint(bytes, 0);
  for (size_t block = 0; block != kBlocks; ++block) {
    PutVarint(bytes, 0);
    bytes.insert(bytes.end(), kMiniblocks, width);
    for (size_t m = 0; m != kMiniblocks; ++m) {
      PutPacked<uint64_t>(bytes,
                          values.data() + (block + m) * kMiniblock % 1024,
                          kMiniblock, width, kMiniblock / 8 * width);
    }
  }
  PageBuffer<T> out(kBlock);
  for (auto _ : state) {
    duckdb::DbpDecoder decoder(bytes.data(),
                               static_cast<uint32_t>(bytes.size()));
    auto* to = out.Next();
    decoder.GetBatch<T>(reinterpret_cast<duckdb::data_ptr_t>(to), 1);
    for (size_t block = 0; block != kBlocks; ++block) {
      to = out.Next();
      decoder.GetBatch<T>(reinterpret_cast<duckdb::data_ptr_t>(to), kBlock);
      benchmark::DoNotOptimize(to);
      benchmark::ClobberMemory();
    }
  }
  state.SetItemsProcessed(
    static_cast<int64_t>(state.iterations() * kBlocks * kBlock));
}

template<typename T>
T RuntimeBase() {
  T base = 0;
  benchmark::DoNotOptimize(base);
  return base;
}

template<typename T, typename Unpack>
void UnpackBlocks(benchmark::State& state, Unpack&& unpack) {
  const auto width = static_cast<unsigned>(state.range(0));
  constexpr size_t kBlock = bitpack::kBlockValues;
  const auto block_bytes = bitpack::PackedBytes(kBlock, width);
  auto values = Values<T>(width);
  PageBuffer<irs::byte_type> packed(kValues / kBlock * block_bytes);
  for (size_t at = 0; at != kValues; at += kBlock) {
    bitpack::PackBlock<T>(values.data() + at, kBlock, width, 0,
                          packed.data() + at / kBlock * block_bytes);
  }
  PageBuffer<T> out(kValues);
  const T base = RuntimeBase<T>();
  for (auto _ : state) {
    auto* to = out.Next();
    for (size_t at = 0; at != kValues; at += kBlock) {
      unpack(packed.data() + at / kBlock * block_bytes, width, base, to + at);
    }
    benchmark::DoNotOptimize(to);
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

template<typename T>
void BmBlockUnpack(benchmark::State& state) {
  UnpackBlocks<T>(
    state, [](const irs::byte_type* in, unsigned width, T base, T* out) {
      bitpack::UnpackBlock<T>(in, bitpack::kBlockValues, width, base, out);
    });
}

template<typename T>
void BmBlockSteps(benchmark::State& state) {
  UnpackBlocks<T>(state, [](const irs::byte_type* in, unsigned width, T base,
                            T* out) {
    bitpack::UnpackSteps<T>(in, bitpack::kBlockValues, width, base, base, out);
  });
}

template<typename T>
void BmBlockPack(benchmark::State& state) {
  const auto width = static_cast<unsigned>(state.range(0));
  constexpr size_t kBlock = bitpack::kBlockValues;
  const auto block_bytes = bitpack::PackedBytes(kBlock, width);
  auto values = Values<T>(width);
  PageBuffer<irs::byte_type> packed(kValues / kBlock * block_bytes);
  const T base = RuntimeBase<T>();
  for (auto _ : state) {
    auto* to = packed.Next();
    for (size_t at = 0; at != kValues; at += kBlock) {
      bitpack::PackBlock<T>(values.data() + at, kBlock, width, base,
                            to + at / kBlock * block_bytes);
    }
    benchmark::DoNotOptimize(to);
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

using PostingUnpack = void (*)(const irs::byte_type*, uint32_t*) noexcept;
using PostingPack = void (*)(const uint32_t*, irs::byte_type*) noexcept;

template<uint32_t B>
void PostingVerticalUnpack(const irs::byte_type* in, uint32_t* out) noexcept {
  postings::UnpackVertical<B, 0>(in, out);
}

template<uint32_t B>
void PostingVerticalPack(const uint32_t* in, irs::byte_type* out) noexcept {
  postings::PackVertical<B>(in, out);
}

template<uint32_t B>
void PostingHorizontalUnpack(const irs::byte_type* in, uint32_t* out) noexcept {
  postings::UnpackHorizontal<B, 0>(in, postings::kBlock, out);
}

template<uint32_t B>
void PostingHorizontalPack(const uint32_t* in, irs::byte_type* out) noexcept {
  postings::PackHorizontal<B>(in, postings::kBlock, out);
}

using PostingWidthSequence =
  std::make_integer_sequence<uint32_t, postings::kMaxWidth + 1>;

constexpr auto kVerticalUnpack = []<uint32_t... B>(
                                   std::integer_sequence<uint32_t, B...>) {
  return std::array<PostingUnpack, sizeof...(B)>{&PostingVerticalUnpack<B>...};
}(PostingWidthSequence{});
constexpr auto kVerticalPack =
  []<uint32_t... B>(std::integer_sequence<uint32_t, B...>) {
    return std::array<PostingPack, sizeof...(B)>{&PostingVerticalPack<B>...};
  }(PostingWidthSequence{});
constexpr auto kHorizontalUnpack =
  []<uint32_t... B>(std::integer_sequence<uint32_t, B...>) {
    return std::array<PostingUnpack, sizeof...(B)>{
      &PostingHorizontalUnpack<B>...};
  }(PostingWidthSequence{});
constexpr auto kHorizontalPack =
  []<uint32_t... B>(std::integer_sequence<uint32_t, B...>) {
    return std::array<PostingPack, sizeof...(B)>{&PostingHorizontalPack<B>...};
  }(PostingWidthSequence{});

void PostingWidths(benchmark::internal::Benchmark* b) {
  for (int width = 0; width <= static_cast<int>(postings::kMaxWidth); ++width) {
    b->Arg(width);
  }
}

constexpr size_t kPostingBlocks = kValues / postings::kBlock;

void BmPostingUnpack(benchmark::State& state, PostingPack pack,
                     PostingUnpack unpack) {
  const auto width = static_cast<unsigned>(state.range(0));
  auto values = Values<uint32_t>(width);
  const size_t block_bytes = postings::PackedSize(postings::kBlock, width);
  PageBuffer<irs::byte_type> packed(kPostingBlocks * block_bytes);
  for (size_t b = 0; b < kPostingBlocks; ++b) {
    pack(values.data() + b * postings::kBlock, packed.data() + b * block_bytes);
  }
  PageBuffer<uint32_t> out(kValues);
  for (auto _ : state) {
    auto* to = out.Next();
    for (size_t b = 0; b < kPostingBlocks; ++b) {
      unpack(packed.data() + b * block_bytes, to + b * postings::kBlock);
    }
    benchmark::DoNotOptimize(to);
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

void BmPostingPack(benchmark::State& state, PostingPack pack) {
  const auto width = static_cast<unsigned>(state.range(0));
  auto values = Values<uint32_t>(width);
  const size_t block_bytes = postings::PackedSize(postings::kBlock, width);
  PageBuffer<irs::byte_type> packed(kPostingBlocks * block_bytes);
  for (auto _ : state) {
    auto* to = packed.Next();
    for (size_t b = 0; b < kPostingBlocks; ++b) {
      pack(values.data() + b * postings::kBlock, to + b * block_bytes);
    }
    benchmark::DoNotOptimize(to);
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

void BmPostingVerticalUnpack(benchmark::State& state) {
  BmPostingUnpack(state, kVerticalPack[state.range(0)],
                  kVerticalUnpack[state.range(0)]);
}

void BmPostingHorizontalUnpack(benchmark::State& state) {
  BmPostingUnpack(state, kHorizontalPack[state.range(0)],
                  kHorizontalUnpack[state.range(0)]);
}

void BmPostingVerticalPack(benchmark::State& state) {
  BmPostingPack(state, kVerticalPack[state.range(0)]);
}

void BmPostingHorizontalPack(benchmark::State& state) {
  BmPostingPack(state, kHorizontalPack[state.range(0)]);
}

template<typename U>
void BmNumericPrefixSum(benchmark::State& state) {
  auto values = Values<U>(16);
  PageBuffer<U> out(kValues);
  for (auto _ : state) {
    benchmark::DoNotOptimize(numeric::WidenPrefixSum<true, U>(
      reinterpret_cast<const uint8_t*>(values.data()), kValues, sizeof(U), U{0},
      U{1}, out.Next()));
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

void BmPostingScanDocs(benchmark::State& state) {
  auto gaps = Values<uint32_t>(16);
  PageBuffer<irs::doc_id_t> docs(postings::kBlock);
  for (auto _ : state) {
    for (size_t b = 0; b < kPostingBlocks; ++b) {
      std::memcpy(docs.data(), gaps.data() + b * postings::kBlock,
                  postings::kBlock * sizeof(uint32_t));
      postings::ScanDocs(docs.data(), postings::kBlock, 0);
      benchmark::DoNotOptimize(docs.data());
      benchmark::ClobberMemory();
    }
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

template<int kLast>
void ParquetWidths(benchmark::internal::Benchmark* b) {
  for (int width = 1; width <= kLast; ++width) {
    b->Arg(width);
  }
}

}  // namespace

BENCHMARK_TEMPLATE(BmParquetLiterals, uint8_t)->Apply(ParquetWidths<8>);
BENCHMARK_TEMPLATE(BmParquetLiterals, uint32_t)->Apply(ParquetWidths<32>);
BENCHMARK_TEMPLATE(BmParquetShortRuns, uint8_t)->Apply(ParquetWidths<8>);
BENCHMARK_TEMPLATE(BmParquetShortRuns, uint32_t)->Apply(ParquetWidths<32>);
BENCHMARK_TEMPLATE(BmParquetDeltas, int32_t)->Apply(ParquetWidths<32>);
BENCHMARK_TEMPLATE(BmParquetDeltas, int64_t)->Apply(ParquetWidths<63>);
BENCHMARK_TEMPLATE(BmStreamFrame, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmStreamFrame, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmStreamFrame, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmStreamFrame, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK_TEMPLATE(BmStreamGroups, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmStreamGroups, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmStreamGroups, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmStreamGroups, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK_TEMPLATE(BmStreamPackGroups, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmStreamPackGroups, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmStreamPackGroups, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmStreamPackGroups, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK_TEMPLATE(BmStreamUnpack, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmStreamUnpack, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmStreamUnpack, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmStreamUnpack, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK_TEMPLATE(BmStreamPack, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmStreamPack, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmStreamPack, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmStreamPack, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK_TEMPLATE(BmBlockUnpack, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmBlockUnpack, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmBlockUnpack, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmBlockUnpack, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK_TEMPLATE(BmBlockSteps, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmBlockSteps, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmBlockSteps, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmBlockSteps, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK_TEMPLATE(BmBlockPack, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmBlockPack, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmBlockPack, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmBlockPack, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK(BmPostingVerticalUnpack)->Apply(PostingWidths);
BENCHMARK(BmPostingHorizontalUnpack)->Apply(PostingWidths);
BENCHMARK(BmPostingVerticalPack)->Apply(PostingWidths);
BENCHMARK(BmPostingHorizontalPack)->Apply(PostingWidths);
BENCHMARK_TEMPLATE(BmNumericPrefixSum, uint32_t);
BENCHMARK_TEMPLATE(BmNumericPrefixSum, uint64_t);
BENCHMARK(BmPostingScanDocs);
