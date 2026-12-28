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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/compression/fsst.hpp"
#include "iresearch/utils/compression/fsst12.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

namespace fsst = irs::fsst;
namespace fsst12 = irs::fsst12;

using Strings = std::vector<std::string>;

uint64_t Next(uint64_t& state) {
  state ^= state << 13;
  state ^= state >> 7;
  state ^= state << 17;
  return state;
}

Strings Catalog(size_t count, size_t max_tail, uint64_t state) {
  Strings rows;
  rows.reserve(count + 8);
  for (size_t i = 0; i < count; ++i) {
    auto& row = rows.emplace_back(
      absl::StrCat("https://example.org/catalog/item-", i % 300, "/"));
    const auto tail = Next(state) % max_tail;
    row.reserve(row.size() + tail);
    for (size_t j = 0; j < tail; ++j) {
      row += static_cast<char>(Next(state) % 256);
    }
  }
  return rows;
}

Strings Corpus() {
  auto rows = Catalog(2000, 40, 0x9E3779B97F4A7C15ULL);
  rows.emplace_back();
  rows.emplace_back(1, '\xff');
  rows.emplace_back(200, 'a');
  return rows;
}

Strings MixedLengths() {
  auto corpus = Corpus();
  uint64_t state = 0x6A09E667F3BCC909ULL;
  const auto item = [&](size_t length) {
    std::string text;
    text.reserve(length + 8);
    while (text.size() < length) {
      absl::StrAppend(&text, "/item-", Next(state) % 1000);
    }
    text.resize(length);
    return text;
  };
  Strings rows;
  rows.reserve(corpus.size() + 5);
  auto from = corpus.begin();
  const auto append = [&](size_t end) {
    auto to = corpus.begin() + end;
    std::move(from, to, std::back_inserter(rows));
    from = to;
  };
  append(100);
  rows.push_back(item(512));
  rows.push_back(item(511));
  append(180);
  for (const size_t length : {600, 2000, 5000}) {
    rows.push_back(item(length));
  }
  append(corpus.size());
  return rows;
}

Strings KernelCorpus() {
  auto rows = Catalog(1500, 60, 0xBB67AE8584CAA73BULL);
  rows.emplace_back(511, 'z');
  rows.emplace_back();
  rows.emplace_back(1, 'h');
  return rows;
}

struct Inputs {
  explicit Inputs(std::span<const std::string> rows) {
    sizes.reserve(rows.size());
    data.reserve(rows.size());
    for (const auto& row : rows) {
      sizes.push_back(row.size());
      data.push_back(reinterpret_cast<const uint8_t*>(row.data()));
      total += row.size();
    }
  }

  auto Train8() const {
    return fsst::Train(data.size(), sizes.data(), data.data());
  }
  auto Train12() const {
    return fsst12::Train(data.size(), sizes.data(), data.data());
  }

  std::vector<size_t> sizes;
  std::vector<const uint8_t*> data;
  size_t total = 0;
};

struct Batch {
  Batch(const auto& encoder, const Inputs& source, size_t room)
    : input{source},
      capacity{room},
      bytes{std::make_unique_for_overwrite<uint8_t[]>(capacity)},
      sizes(input.data.size()),
      starts(input.data.size()),
      count{Compress(encoder, input.data.size(), input.sizes.data(),
                     input.data.data(), capacity, bytes.get(), sizes.data(),
                     starts.data())} {}

  std::string_view Row(size_t i) const {
    return {reinterpret_cast<const char*>(starts[i]), sizes[i]};
  }

  const Inputs& input;
  size_t capacity;
  std::unique_ptr<uint8_t[]> bytes;
  irs::ScratchVector<size_t> sizes;
  irs::ScratchVector<uint8_t*> starts;
  size_t count;
};

void ImportTable(const auto& encoder, auto& decoder) {
  std::array<uint8_t, fsst12::kMaxTableSize> table;
  const auto size = Export(encoder, table.data());
  ASSERT_EQ(Import(decoder, table.data(), size), size);
}

void CheckPrefix(const auto& decoder, const Batch& batch, size_t row,
                 std::string_view expected, size_t want, size_t slack) {
  std::array<uint8_t, 1024> buffer;
  ASSERT_LE(want + slack, buffer.size());
  const auto written = DecompressPrefix(decoder, batch.starts[row],
                                        batch.sizes[row], buffer.data(), want);
  ASSERT_LE(written, want + slack);
  const auto have = std::min(written, expected.size());
  ASSERT_GE(have, std::min(want, expected.size()));
  ASSERT_EQ(
    std::string_view(reinterpret_cast<const char*>(buffer.data()), have),
    expected.substr(0, have));
}

TEST(FsstBatchTest, PrefixOfEveryString) {
  const auto rows = Corpus();
  const Inputs input{rows};
  const auto encoder = input.Train8();
  ASSERT_TRUE(encoder);
  const Batch batch{*encoder, input, 1 << 20};
  ASSERT_EQ(batch.count, rows.size());
  fsst::Decoder decoder;
  ASSERT_NO_FATAL_FAILURE(ImportTable(*encoder, decoder));
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto length = rows[i].size();
    const size_t wanted[] = {0, 1, 3, 8, 9, 33, length, length + 5};
    for (const auto want : wanted) {
      ASSERT_NO_FATAL_FAILURE(
        CheckPrefix(decoder, batch, i, rows[i], want, 31));
    }
  }
  const uint8_t escape[] = {255};
  uint8_t out[1024];
  EXPECT_EQ(fsst::DecompressPrefix(decoder, escape, 1, out, 8), fsst::kCorrupt);
}

TEST(FsstBatchTest, IndependentEncodersAndDecodersUseTheSameTwelveBitTable) {
  const auto rows = Corpus();
  const Inputs input{rows};
  const auto encoder = input.Train12();
  ASSERT_TRUE(encoder);
  // SereneDB has no encoder clone API. Training independently on the same
  // corpus must produce codes the original table can still decode.
  const auto second = input.Train12();
  ASSERT_TRUE(second);
  const Batch batch{*second, input, 1 << 20};
  ASSERT_EQ(batch.count, rows.size());
  fsst12::Decoder original;
  fsst12::Decoder other;
  ASSERT_NO_FATAL_FAILURE(ImportTable(*encoder, original));
  ASSERT_NO_FATAL_FAILURE(ImportTable(*second, other));
  uint8_t out[1024];
  for (const auto* decoder : {&original, &other}) {
    for (size_t i = 0; i < rows.size(); ++i) {
      const auto length = rows[i].size();
      ASSERT_EQ(fsst12::Decompress(*decoder, batch.starts[i], batch.sizes[i],
                                   out, sizeof(out)),
                length);
      ASSERT_EQ(std::string_view(reinterpret_cast<const char*>(out), length),
                rows[i]);
      const size_t wanted[] = {1, 7, 16, length, length + 3};
      for (const auto want : wanted) {
        ASSERT_NO_FATAL_FAILURE(
          CheckPrefix(*decoder, batch, i, rows[i], want, 15));
      }
    }
  }
  const uint8_t bad[] = {1};
  EXPECT_EQ(fsst12::Decompress(original, bad, 1, out, sizeof(out)),
            fsst12::kCorrupt);
  EXPECT_EQ(fsst12::DecompressPrefix(original, bad, 1, out, 8),
            fsst12::kCorrupt);
}

TEST(FsstBatchTest, RejectsDamagedTwelveBitTables) {
  const auto rows = Corpus();
  const auto encoder = Inputs{rows}.Train12();
  ASSERT_TRUE(encoder);
  std::array<uint8_t, fsst12::kMaxTableSize> table;
  const auto size = fsst12::Export(*encoder, table.data());
  ASSERT_GT(size, 25);
  fsst12::Decoder decoder;
  for (const auto bytes : {size_t{23}, size_t{25}, size - 1}) {
    EXPECT_EQ(fsst12::Import(decoder, table.data(), bytes),
              fsst12::kOutOfBounds);
  }
  table[4] ^= 1;
  EXPECT_EQ(fsst12::Import(decoder, table.data(), size),
            fsst12::kVersionMismatch);
  table[4] ^= 1;
  const uint16_t too_many = 4097;
  std::memcpy(table.data() + 8, &too_many, sizeof(too_many));
  EXPECT_EQ(fsst12::Import(decoder, table.data(), size), fsst12::kOutOfBounds);
  ASSERT_EQ(fsst12::Export(*encoder, table.data()), size);
  for (const auto bad_length : {0, 9}) {
    table[24] = bad_length;
    EXPECT_EQ(fsst12::Import(decoder, table.data(), size),
              fsst12::kOutOfBounds);
  }
}

TEST(FsstBatchTest, TwelveBitOutputStopsAtCapacity) {
  const auto rows = Corpus();
  const Inputs input{rows};
  auto encoder = input.Train12();
  ASSERT_TRUE(encoder);
  const Batch batch{*encoder, input, 1 << 20};
  ASSERT_EQ(batch.count, rows.size());
  fsst12::Decoder decoder;
  ASSERT_NO_FATAL_FAILURE(ImportTable(*encoder, decoder));
  encoder.reset();
  constexpr uint8_t kCanary = 0xAB;
  std::array<uint8_t, 1024> out;
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto size = rows[i].size();
    ASSERT_LE(size + 16, out.size());
    const size_t limits[] = {0, 1, size / 2, size ? size - 1 : 0, size};
    for (const auto limit : limits) {
      std::fill_n(out.data(), limit + 16, kCanary);
      ASSERT_EQ(fsst12::Decompress(decoder, batch.starts[i], batch.sizes[i],
                                   out.data(), limit),
                size);
      const auto kept = std::min(size, limit);
      ASSERT_EQ(
        std::string_view(reinterpret_cast<const char*>(out.data()), kept),
        std::string_view{rows[i]}.substr(0, kept));
      ASSERT_TRUE(std::all_of(out.begin() + kept, out.begin() + limit + 16,
                              [](auto byte) { return byte == kCanary; }));
    }
  }
}

TEST(FsstBatchTest, RejectsTwelveBitTableEndingAfterHeader) {
  const auto rows = Corpus();
  const auto encoder = Inputs{rows}.Train12();
  ASSERT_TRUE(encoder);
  std::array<uint8_t, fsst12::kMaxTableSize> table;
  ASSERT_GT(fsst12::Export(*encoder, table.data()), 24);
  fsst12::Decoder decoder;
  EXPECT_EQ(fsst12::Import(decoder, table.data(), 24), fsst12::kOutOfBounds);
}

TEST(FsstBatchTest, RejectsEscapeAtEndOfFourCodes) {
  const auto rows = Corpus();
  const auto encoder = Inputs{rows}.Train8();
  ASSERT_TRUE(encoder);
  fsst::Decoder decoder;
  ASSERT_NO_FATAL_FAILURE(ImportTable(*encoder, decoder));
  const uint8_t bad[] = {1, 2, 3, 255};
  uint8_t out[64];
  EXPECT_EQ(fsst::DecompressPrefix(decoder, bad, sizeof(bad), out, 8),
            fsst::kCorrupt);
}

using Encoded = std::vector<std::string>;

void EncodeSeparately(const fsst::Encoder& encoder, const Inputs& input,
                      Encoded& encoded) {
  encoded.reserve(input.sizes.size());
  auto bytes = std::make_unique_for_overwrite<uint8_t[]>(
    2 * std::ranges::max(input.sizes) + 7);
  for (size_t i = 0; i < input.sizes.size(); ++i) {
    const auto capacity = 2 * input.sizes[i] + 7;
    size_t length;
    uint8_t* start;
    ASSERT_EQ(fsst::Compress(encoder, 1, &input.sizes[i], &input.data[i],
                             capacity, bytes.get(), &length, &start),
              1);
    ASSERT_EQ(start, bytes.get());
    ASSERT_LE(length, capacity);
    auto& result =
      encoded.emplace_back(reinterpret_cast<const char*>(start), length);
    ASSERT_EQ(
      fsst::CompressOne(encoder, input.data[i], input.sizes[i], bytes.get()),
      length);
    ASSERT_EQ(
      std::string_view(reinterpret_cast<const char*>(bytes.get()), length),
      result);
  }
}

size_t Fits(const Inputs& input, const Encoded& encoded, size_t capacity) {
  for (size_t i = 0; i < input.sizes.size(); ++i) {
    if (2 * input.sizes[i] + 7 > capacity) {
      return i;
    }
    capacity -= encoded[i].size();
  }
  return input.sizes.size();
}

size_t RoomBefore(const Inputs& input, const Encoded& encoded, size_t stop) {
  size_t room = 2 * input.sizes[stop] + 6;
  for (size_t i = 0; i < stop; ++i) {
    room += encoded[i].size();
  }
  return room;
}

void CheckBatch(const Batch& batch, const Encoded& encoded) {
  ASSERT_EQ(batch.count, Fits(batch.input, encoded, batch.capacity));
  size_t offset = 0;
  for (size_t i = 0; i < batch.count; ++i) {
    ASSERT_EQ(batch.starts[i], batch.bytes.get() + offset);
    offset += batch.sizes[i];
    ASSERT_LE(offset, batch.capacity);
    ASSERT_EQ(batch.Row(i), encoded[i]);
  }
}

void CheckDecoded(const fsst::Encoder& encoder, const Batch& batch,
                  const Strings& rows, size_t buffer_size) {
  ASSERT_EQ(batch.count, rows.size());
  fsst::Decoder decoder;
  ASSERT_NO_FATAL_FAILURE(ImportTable(encoder, decoder));
  auto out = std::make_unique_for_overwrite<uint8_t[]>(buffer_size);
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto size = fsst::Decompress(decoder, batch.starts[i], batch.sizes[i],
                                       out.get(), buffer_size);
    ASSERT_EQ(size, rows[i].size());
    ASSERT_EQ(std::string_view(reinterpret_cast<const char*>(out.get()), size),
              rows[i]);
  }
}

TEST(FsstBatchTest, RunsOfShortAndLongStringsAgreeWithIndividualEncoding) {
  const auto rows = MixedLengths();
  const Inputs input{rows};
  const auto encoder = input.Train8();
  ASSERT_TRUE(encoder);
  Encoded encoded;
  ASSERT_NO_FATAL_FAILURE(EncodeSeparately(*encoder, input, encoded));
  const auto capacity = 2 * input.total + 7;
  const Batch batch{*encoder, input, capacity};
  CheckBatch(batch, encoded);
  CheckDecoded(*encoder, batch, rows, 5000 + 32);
}

TEST(FsstBatchTest, StopsAtTheFirstStringThatMayNotFit) {
  const auto rows = MixedLengths();
  const Inputs input{rows};
  const auto encoder = input.Train8();
  ASSERT_TRUE(encoder);
  Encoded encoded;
  ASSERT_NO_FATAL_FAILURE(EncodeSeparately(*encoder, input, encoded));
  for (size_t stop : {50, 101, 183}) {
    const auto room = RoomBefore(input, encoded, stop);
    ASSERT_EQ(Fits(input, encoded, room), stop);
    ASSERT_GT(Fits(input, encoded, room + 1), stop);
    CheckBatch(Batch{*encoder, input, room}, encoded);
    CheckBatch(Batch{*encoder, input, room + 1}, encoded);
  }
}

TEST(FsstBatchTest, MoreLongStringsThanOneSimdBufferHolds) {
  Strings rows;
  rows.reserve(600);
  uint64_t state = 0x2545F4914F6CDD1DULL;
  for (size_t i = 0; i < 600; ++i) {
    auto& row = rows.emplace_back(absl::StrCat("row-", i, "-"));
    row.reserve(511);
    while (row.size() < 511) {
      row += static_cast<char>('a' + Next(state) % 8);
    }
  }
  const Inputs input{rows};
  const auto encoder = input.Train8();
  ASSERT_TRUE(encoder);
  const Batch batch{*encoder, input, 2 * 600 * 512};
  CheckDecoded(*encoder, batch, rows, 1024);
}

TEST(FsstBatchTest, SparseAndPartialBatchesMatchIndividualStrings) {
  const auto rows = KernelCorpus();
  const Inputs input{rows};
  const auto encoder = input.Train8();
  ASSERT_TRUE(encoder);
  Encoded encoded;
  ASSERT_NO_FATAL_FAILURE(EncodeSeparately(*encoder, input, encoded));
  Strings sparse(600);
  for (size_t i = 0; i < 20; ++i) {
    sparse[i * 29 + 4] = rows[i * 71];
  }
  sparse[511] = rows[1500];
  ASSERT_EQ(sparse[511].size(), 511);
  const Inputs scattered{sparse};
  Encoded sparse_expected;
  ASSERT_NO_FATAL_FAILURE(
    EncodeSeparately(*encoder, scattered, sparse_expected));
  CheckBatch(Batch{*encoder, scattered, 2 * scattered.total + 7},
             sparse_expected);

  // SereneDB selects the SIMD kernel internally. Compare the public batch
  // entry point against scalar output on every CPU, including the long batch.
  const Inputs few{std::span{rows}.first(25)};
  const auto few_stop = Fits(few, encoded, RoomBefore(few, encoded, 10));
  ASSERT_GT(few_stop, 0);
  const auto few_room = RoomBefore(few, encoded, few_stop);
  ASSERT_EQ(Fits(few, encoded, few_room), few_stop);
  CheckBatch(Batch{*encoder, few, few_room}, encoded);
  CheckBatch(Batch{*encoder, few, few_room + 1}, encoded);

  const auto stop = Fits(input, encoded, RoomBefore(input, encoded, 700));
  ASSERT_GT(stop, 512);
  const auto room = RoomBefore(input, encoded, stop);
  ASSERT_EQ(Fits(input, encoded, room), stop);
  CheckBatch(Batch{*encoder, input, 2 * input.total + 7}, encoded);
  CheckBatch(Batch{*encoder, input, room}, encoded);
}

TEST(FsstBatchTest, AutomaticDispatchMatchesSingleStringEncoding) {
  auto rows = KernelCorpus();
  rows.emplace_back(2000, 'q');
  const Inputs input{rows};
  const auto encoder = input.Train8();
  ASSERT_TRUE(encoder);
  Encoded encoded;
  ASSERT_NO_FATAL_FAILURE(EncodeSeparately(*encoder, input, encoded));
  // #4024 replaced libfsst's manual SIMD, suffix and branch flags with
  // automatic dispatch. CompressOne is the independent single-string path.
  const auto full = 2 * input.total + 7;
  EXPECT_EQ(Fits(input, encoded, full), rows.size());
  EXPECT_LT(Fits(input, encoded, 5000), rows.size());
  CheckBatch(Batch{*encoder, input, full}, encoded);
  CheckBatch(Batch{*encoder, input, 5000}, encoded);
}

}  // namespace
