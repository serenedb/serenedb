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

#include <array>
#include <cstdint>
#include <cstring>
#include <iresearch/common/bitpacking.hpp>
#include <random>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/numeric/numeric_kernels.hpp"
#include "iresearch/formats/posting/block_kernels.hpp"

namespace {

namespace numeric = irs::codecs::numeric;
namespace postings = irs::block_codec;

using duckdb::BitpackingPrimitives;

constexpr size_t kValues = 2 * numeric::kBlockValues;
constexpr size_t kSlack = 64;

template<typename T>
std::vector<T> Values(unsigned width) {
  std::mt19937_64 rng{width};
  const uint64_t mask = width >= 64 ? ~uint64_t{0} : (uint64_t{1} << width) - 1;
  std::vector<T> values(kValues);
  for (auto& value : values) {
    value = static_cast<T>(rng() & mask);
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
  std::vector<uint8_t> packed(
    BitpackingPrimitives::GetRequiredSize(kValues, width) + kSlack);
  BitpackingPrimitives::PackBuffer<T, true>(packed.data(), values.data(),
                                            kValues, width);
  std::vector<T> out(kValues);
  for (auto _ : state) {
    BitpackingPrimitives::UnPackBuffer<T>(
      reinterpret_cast<duckdb::data_ptr_t>(out.data()), packed.data(), kValues,
      width);
    benchmark::DoNotOptimize(out.data());
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

template<typename T>
void BmStreamPack(benchmark::State& state) {
  const auto width = static_cast<duckdb::bitpacking_width_t>(state.range(0));
  auto values = Values<T>(width);
  std::vector<uint8_t> packed(
    BitpackingPrimitives::GetRequiredSize(kValues, width) + kSlack);
  for (auto _ : state) {
    BitpackingPrimitives::PackBuffer<T, true>(packed.data(), values.data(),
                                              kValues, width);
    benchmark::DoNotOptimize(packed.data());
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

template<typename U>
size_t LaneBlockWords(unsigned width) {
  return numeric::PackedBytes(width) / sizeof(numeric::LaneWord<U>);
}

template<typename U>
void BmFastLanesUnpack(benchmark::State& state) {
  const auto width = static_cast<unsigned>(state.range(0));
  using Word = numeric::LaneWord<U>;
  auto values = Values<U>(width);
  const auto block_words = LaneBlockWords<U>(width);
  constexpr size_t kBlocks = kValues / numeric::kBlockValues;
  std::vector<Word> packed(kBlocks * block_words + kSlack);
  for (size_t b = 0; b < kBlocks; ++b) {
    numeric::Pack<U>(width, values.data() + b * numeric::kBlockValues,
                     packed.data() + b * block_words, U{0});
  }
  std::vector<U> out(kValues);
  for (auto _ : state) {
    for (size_t b = 0; b < kBlocks; ++b) {
      numeric::Unpack<U>(width, packed.data() + b * block_words,
                         out.data() + b * numeric::kBlockValues, U{0});
    }
    benchmark::DoNotOptimize(out.data());
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

template<typename U>
void BmFastLanesPack(benchmark::State& state) {
  const auto width = static_cast<unsigned>(state.range(0));
  using Word = numeric::LaneWord<U>;
  auto values = Values<U>(width);
  const auto block_words = LaneBlockWords<U>(width);
  constexpr size_t kBlocks = kValues / numeric::kBlockValues;
  std::vector<Word> packed(kBlocks * block_words + kSlack);
  for (auto _ : state) {
    for (size_t b = 0; b < kBlocks; ++b) {
      numeric::Pack<U>(width, values.data() + b * numeric::kBlockValues,
                       packed.data() + b * block_words, U{0});
    }
    benchmark::DoNotOptimize(packed.data());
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
  std::vector<irs::byte_type> packed(kPostingBlocks * block_bytes + kSlack);
  for (size_t b = 0; b < kPostingBlocks; ++b) {
    pack(values.data() + b * postings::kBlock, packed.data() + b * block_bytes);
  }
  std::vector<uint32_t> out(kValues + kSlack);
  for (auto _ : state) {
    for (size_t b = 0; b < kPostingBlocks; ++b) {
      unpack(packed.data() + b * block_bytes,
             out.data() + b * postings::kBlock);
    }
    benchmark::DoNotOptimize(out.data());
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

void BmPostingPack(benchmark::State& state, PostingPack pack) {
  const auto width = static_cast<unsigned>(state.range(0));
  auto values = Values<uint32_t>(width);
  const size_t block_bytes = postings::PackedSize(postings::kBlock, width);
  std::vector<irs::byte_type> packed(kPostingBlocks * block_bytes + kSlack);
  for (auto _ : state) {
    for (size_t b = 0; b < kPostingBlocks; ++b) {
      pack(values.data() + b * postings::kBlock,
           packed.data() + b * block_bytes);
    }
    benchmark::DoNotOptimize(packed.data());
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
  std::vector<U> out(kValues);
  for (auto _ : state) {
    benchmark::DoNotOptimize(numeric::WidenPrefixSum<true, U>(
      reinterpret_cast<const uint8_t*>(values.data()), kValues, sizeof(U), U{0},
      U{1}, out.data()));
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kValues));
}

void BmPostingScanDocs(benchmark::State& state) {
  auto gaps = Values<uint32_t>(16);
  std::vector<irs::doc_id_t> docs(postings::kBlock);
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

}  // namespace

BENCHMARK_TEMPLATE(BmStreamUnpack, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmStreamUnpack, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmStreamUnpack, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmStreamUnpack, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK_TEMPLATE(BmStreamPack, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmStreamPack, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmStreamPack, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmStreamPack, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK_TEMPLATE(BmFastLanesUnpack, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmFastLanesUnpack, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmFastLanesUnpack, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmFastLanesUnpack, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK_TEMPLATE(BmFastLanesPack, uint8_t)->Apply(StreamWidths<uint8_t>);
BENCHMARK_TEMPLATE(BmFastLanesPack, uint16_t)->Apply(StreamWidths<uint16_t>);
BENCHMARK_TEMPLATE(BmFastLanesPack, uint32_t)->Apply(StreamWidths<uint32_t>);
BENCHMARK_TEMPLATE(BmFastLanesPack, uint64_t)->Apply(StreamWidths<uint64_t>);
BENCHMARK(BmPostingVerticalUnpack)->Apply(PostingWidths);
BENCHMARK(BmPostingHorizontalUnpack)->Apply(PostingWidths);
BENCHMARK(BmPostingVerticalPack)->Apply(PostingWidths);
BENCHMARK(BmPostingHorizontalPack)->Apply(PostingWidths);
BENCHMARK_TEMPLATE(BmNumericPrefixSum, uint32_t);
BENCHMARK_TEMPLATE(BmNumericPrefixSum, uint64_t);
BENCHMARK(BmPostingScanDocs);
