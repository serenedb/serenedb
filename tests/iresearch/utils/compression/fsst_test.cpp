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

#include <array>
#include <cstring>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/compression/fsst.hpp"
#include "iresearch/utils/compression/fsst12.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

struct Rows {
  std::vector<std::string> values;
  std::vector<size_t> lengths;
  std::vector<const uint8_t*> starts;
  size_t total = 0;

  explicit Rows(std::vector<std::string> rows) : values{std::move(rows)} {
    for (const auto& v : values) {
      lengths.push_back(v.size());
      starts.push_back(reinterpret_cast<const uint8_t*>(v.data()));
      total += v.size();
    }
  }
};

std::vector<std::string> Words(uint32_t seed, size_t n, size_t max_len,
                               int alphabet, int first = 'a') {
  std::mt19937 rng{seed};
  std::vector<std::string> rows(n);
  for (auto& r : rows) {
    r.resize(rng() % (max_len + 1));
    for (auto& c : r) {
      c = static_cast<char>(first + static_cast<int>(rng() % alphabet));
    }
  }
  return rows;
}

std::vector<std::string> Phrases(uint32_t seed, size_t n) {
  static const char* kWords[] = {"street", "avenue", "road", "north",
                                 "south",  "city",   "park", "lane"};
  std::mt19937 rng{seed};
  std::vector<std::string> rows(n);
  for (auto& r : rows) {
    const size_t words = 1 + rng() % 6;
    for (size_t w = 0; w < words; ++w) {
      r += kWords[rng() % 8];
      r += ' ';
    }
    r += std::to_string(rng() % 1000);
  }
  return rows;
}

std::vector<std::string> Binary(uint32_t seed, size_t n, size_t max_len) {
  return Words(seed, n, max_len, 256, 0);
}

struct Compressed {
  std::vector<uint8_t> out;
  std::vector<size_t> lengths;
  std::vector<uint8_t*> starts;
  size_t done = 0;
};

Compressed Compress8(const irs::fsst::Encoder& encoder, const Rows& rows,
                     size_t capacity) {
  Compressed c;
  c.out.assign(capacity + 16, 0);
  c.lengths.assign(rows.values.size(), 0);
  c.starts.assign(rows.values.size(), nullptr);
  c.done = irs::fsst::Compress(encoder, rows.values.size(), rows.lengths.data(),
                               rows.starts.data(), capacity, c.out.data(),
                               c.lengths.data(), c.starts.data());
  return c;
}

size_t DecodeInBatches(const irs::fsst::Decoder& decoder, const Rows& rows,
                       const Compressed& c, const std::vector<uint32_t>& gaps) {
  const size_t n = rows.values.size();
  const std::vector<uint32_t> sizes(c.lengths.begin(), c.lengths.end());
  size_t codes = 0;
  size_t capacity = rows.total;
  for (size_t i = 0; i < n; ++i) {
    codes += sizes[i];
    capacity += gaps[i];
  }
  const std::vector<uint8_t> in(c.out.begin(), c.out.begin() + codes);
  std::vector<uint8_t> out(capacity + irs::fsst::kOutputSlack);
  std::vector<uint32_t> ends(n);
  size_t batched = 0;
  size_t read = 0;
  size_t written = 0;
  for (size_t first = 0; first < n;) {
    const auto done = irs::fsst::DecompressStrings(
      decoder, std::span{in}.subspan(read), std::span{sizes}.subspan(first),
      gaps.data() + first, out.data() + written, capacity - written,
      ends.data());
    if (done.strings == 0) {
      read += sizes[first];
      written += gaps[first] + rows.lengths[first];
      ++first;
      continue;
    }
    size_t end = 0;
    for (size_t i = 0; i < done.strings; ++i) {
      const auto& want = rows.values[first + i];
      const size_t begin = end + gaps[first + i];
      end = begin + want.size();
      EXPECT_EQ(ends[i], end);
      EXPECT_EQ(std::string_view(
                  reinterpret_cast<const char*>(out.data()) + written + begin,
                  want.size()),
                want);
    }
    EXPECT_EQ(done.written, end);
    if (testing::Test::HasFailure()) {
      return batched;
    }
    batched += done.strings;
    first += done.strings;
    read += done.read;
    written += done.written;
  }
  EXPECT_EQ(read, codes);
  EXPECT_EQ(written, capacity);
  return batched;
}

std::vector<uint32_t> Gaps(uint32_t seed, size_t n, uint32_t one_in,
                           uint32_t max) {
  std::mt19937 rng{seed};
  std::vector<uint32_t> gaps(n);
  for (auto& gap : gaps) {
    gap = rng() % one_in == 0 ? rng() % (max + 1) : 0;
  }
  return gaps;
}

void RoundTrip8(const std::vector<std::string>& values,
                const std::vector<std::string>& train) {
  const Rows rows{values};
  const Rows sample{train};
  const auto encoder = irs::fsst::Train(
    sample.values.size(), sample.lengths.data(), sample.starts.data());
  uint8_t table[irs::fsst::kMaxTableSize];
  const size_t table_size = irs::fsst::Export(*encoder, table);
  ASSERT_LE(table_size, irs::fsst::kMaxTableSize);
  irs::fsst::Decoder decoder;
  ASSERT_EQ(irs::fsst::Import(decoder, table, table_size), table_size);
  const auto c =
    Compress8(*encoder, rows, 7 + 2 * rows.total + 8 * rows.values.size());
  ASSERT_EQ(c.done, rows.values.size());
  const auto tight = Compress8(*encoder, rows, 7 + 2 * rows.total);
  ASSERT_EQ(tight.done, rows.values.size());
  for (size_t i = 0; i < c.done; ++i) {
    ASSERT_EQ(tight.lengths[i], c.lengths[i]);
    ASSERT_EQ(std::memcmp(tight.starts[i], c.starts[i], c.lengths[i]), 0);
    std::vector<uint8_t> one(7 + 2 * rows.lengths[i]);
    ASSERT_EQ(irs::fsst::CompressOne(*encoder, rows.starts[i], rows.lengths[i],
                                     one.data()),
              c.lengths[i]);
    ASSERT_EQ(std::memcmp(one.data(), c.starts[i], c.lengths[i]), 0);
  }
  std::vector<uint8_t> out(1 << 16);
  for (size_t i = 0; i < c.done; ++i) {
    const auto& want = rows.values[i];
    ASSERT_EQ(irs::fsst::DecodedSize(decoder, c.starts[i], c.lengths[i]),
              want.size());
    for (const size_t room : {want.size() + 64, c.lengths[i] * 8}) {
      const size_t size = irs::fsst::Decompress(decoder, c.starts[i],
                                                c.lengths[i], out.data(), room);
      ASSERT_EQ(size, want.size());
      ASSERT_EQ(std::memcmp(out.data(), want.data(), size), 0);
    }
    for (const size_t capacity : {size_t{0}, size_t{1}, want.size() / 2}) {
      std::fill(out.begin(), out.end(), 0);
      ASSERT_EQ(irs::fsst::Decompress(decoder, c.starts[i], c.lengths[i],
                                      out.data(), capacity),
                want.size());
      ASSERT_EQ(std::memcmp(out.data(), want.data(), capacity), 0);
      ASSERT_EQ(out[capacity], 0);
    }
    for (const size_t bytes : {size_t{0}, size_t{1}, size_t{9}, want.size()}) {
      const size_t got = irs::fsst::DecompressPrefix(
        decoder, c.starts[i], c.lengths[i], out.data(), bytes);
      ASSERT_GE(got, std::min(bytes, want.size()));
      ASSERT_LE(got, std::max(bytes, want.size()) + irs::fsst::kPrefixSlack);
      ASSERT_EQ(
        std::memcmp(out.data(), want.data(), std::min(got, want.size())), 0);
    }
  }
  const size_t n = rows.values.size();
  for (const auto& gaps :
       {std::vector<uint32_t>(n, 0), std::vector<uint32_t>(n, 23),
        Gaps(1, n, 16, 8), Gaps(2, n, 1, 60), Gaps(3, n, 4, 70000)}) {
    DecodeInBatches(decoder, rows, c, gaps);
    ASSERT_FALSE(testing::Test::HasFailure());
  }
}

void RoundTrip8(const std::vector<std::string>& values) {
  RoundTrip8(values, values);
}

TEST(fsst_test, round_trips_every_kind_of_input) {
  RoundTrip8(Phrases(1, 2000));
  RoundTrip8(Phrases(2, 40));
  RoundTrip8(Words(3, 3000, 12, 3));
  RoundTrip8(Words(4, 3000, 40, 26));
  RoundTrip8(Words(5, 500, 2000, 26));
  RoundTrip8(Binary(6, 3000, 64));
  RoundTrip8(Binary(7, 200, 900));
  RoundTrip8(std::vector<std::string>(30, std::string(50, '\0')));
  RoundTrip8(std::vector<std::string>(20));
  RoundTrip8({std::string(1, 'x')});
}

TEST(fsst_test, round_trips_batches_of_long_and_of_empty_strings) {
  std::vector<std::string> long_rows(1100);
  for (auto& row : Words(13, 1100, 510, 26)) {
    long_rows.push_back(row + std::string(510 - row.size(), 'q'));
  }
  RoundTrip8(long_rows);
  auto sparse = std::vector<std::string>(50);
  for (auto& row : Phrases(14, 20)) {
    sparse.push_back(row + row + row + row);
  }
  RoundTrip8(sparse);
}

TEST(fsst_test, round_trips_bytes_the_table_escapes) {
  const auto train = Phrases(15, 500);
  RoundTrip8(Binary(16, 2000, 200), train);
  RoundTrip8(Words(17, 3000, 64, 26, 'A'), train);
  RoundTrip8(Words(18, 30, 20, 26, 'A'), train);
}

TEST(fsst_test, every_compressor_mode_round_trips) {
  for (uint32_t seed = 0; seed < 24; ++seed) {
    RoundTrip8(Words(100 + seed, 2000, 6 + seed, 2 + static_cast<int>(seed)));
    RoundTrip8(Words(200 + seed, 4000, 4, 16 + static_cast<int>(seed) * 4));
  }
}

TEST(fsst_test, compression_stops_where_the_output_ends) {
  const Rows rows{Phrases(9, 300)};
  const auto encoder = irs::fsst::Train(rows.values.size(), rows.lengths.data(),
                                        rows.starts.data());
  const auto full = Compress8(*encoder, rows, 7 + 2 * rows.total + 2400);
  ASSERT_EQ(full.done, rows.values.size());
  size_t coded = 0;
  for (size_t i = 0; i < full.done; ++i) {
    coded += full.lengths[i];
  }
  for (const size_t capacity : {size_t{0}, size_t{7}, coded / 2}) {
    const auto part = Compress8(*encoder, rows, capacity);
    ASSERT_LT(part.done, rows.values.size());
    for (size_t i = 0; i < part.done; ++i) {
      ASSERT_EQ(part.lengths[i], full.lengths[i]);
      ASSERT_EQ(std::memcmp(part.starts[i], full.starts[i], part.lengths[i]),
                0);
    }
  }
}

TEST(fsst_test, a_dangling_escape_is_corrupt) {
  const Rows rows{Phrases(10, 100)};
  const auto encoder = irs::fsst::Train(rows.values.size(), rows.lengths.data(),
                                        rows.starts.data());
  uint8_t table[irs::fsst::kMaxTableSize];
  const size_t table_size = irs::fsst::Export(*encoder, table);
  irs::fsst::Decoder decoder;
  ASSERT_EQ(irs::fsst::Import(decoder, table, table_size), table_size);
  std::vector<uint8_t> in(128, 0);
  std::vector<uint8_t> out(2048);
  for (const size_t at : {0, 3, 9, 39, 63, 64, 127}) {
    in[at] = irs::fsst::kEscape;
    EXPECT_EQ(
      irs::fsst::Decompress(decoder, in.data(), at + 1, out.data(), out.size()),
      irs::fsst::kCorrupt);
    EXPECT_EQ(irs::fsst::Decompress(decoder, in.data(), at + 1, out.data(), 4),
              irs::fsst::kCorrupt);
    EXPECT_EQ(
      irs::fsst::DecompressPrefix(decoder, in.data(), at + 1, out.data(), 1024),
      irs::fsst::kCorrupt);
    EXPECT_EQ(irs::fsst::DecodedSize(decoder, in.data(), at + 1),
              irs::fsst::kCorrupt);
    in[at] = 0;
  }
}

TEST(fsst_test, repeated_strings_decode_in_batches) {
  auto values = Phrases(20, 200);
  for (size_t i = 0; i < values.size(); ++i) {
    if (i % 20 != 0) {
      values[i].clear();
    }
  }
  const Rows rows{values};
  const auto encoder = irs::fsst::Train(rows.values.size(), rows.lengths.data(),
                                        rows.starts.data());
  uint8_t table[irs::fsst::kMaxTableSize];
  const size_t table_size = irs::fsst::Export(*encoder, table);
  irs::fsst::Decoder decoder;
  ASSERT_EQ(irs::fsst::Import(decoder, table, table_size), table_size);
  const auto c = Compress8(*encoder, rows, 7 + 2 * rows.total);
  ASSERT_EQ(c.done, rows.values.size());
  EXPECT_EQ(DecodeInBatches(decoder, rows, c, std::vector<uint32_t>(200, 0)),
            200);
  for (const uint32_t gap : {1, 9, 10, 23, 24, 191, 192, 255, 256}) {
    DecodeInBatches(decoder, rows, c, std::vector<uint32_t>(200, gap));
    ASSERT_FALSE(HasFailure()) << gap;
  }
}

TEST(fsst_test, a_batch_ends_before_a_string_that_does_not_fit) {
  const Rows rows{Phrases(21, 128)};
  const auto encoder = irs::fsst::Train(rows.values.size(), rows.lengths.data(),
                                        rows.starts.data());
  uint8_t table[irs::fsst::kMaxTableSize];
  const size_t table_size = irs::fsst::Export(*encoder, table);
  irs::fsst::Decoder decoder;
  ASSERT_EQ(irs::fsst::Import(decoder, table, table_size), table_size);
  const auto c = Compress8(*encoder, rows, 7 + 2 * rows.total);
  ASSERT_EQ(c.done, rows.values.size());
  std::vector<uint32_t> sizes(c.lengths.begin(), c.lengths.end());
  std::vector<uint32_t> ends(sizes.size());
  std::vector<uint8_t> out(1 << 20);
  const auto decode = [&](size_t strings, const std::vector<uint32_t>& gaps) {
    return irs::fsst::DecompressStrings(
      decoder, c.out, std::span{sizes}.first(strings), gaps.data(), out.data(),
      out.size() - irs::fsst::kOutputSlack, ends.data());
  };
  std::vector<uint32_t> gaps(sizes.size());
  EXPECT_EQ(decode(128, gaps).strings, 128);
  EXPECT_EQ(decode(16, gaps).strings, 16);
  EXPECT_EQ(decode(15, gaps).strings, 0);
  gaps[40] = 192;
  EXPECT_EQ(decode(128, gaps).strings, 40);
  gaps[40] = 191;
  EXPECT_EQ(decode(128, gaps).strings, 128);
  gaps[40] = 0;
  gaps[15] = 192;
  EXPECT_EQ(decode(128, gaps).strings, 0);
  gaps[15] = 0;
  sizes[60] = 5000;
  sizes.resize(512);
  gaps.resize(512);
  ends.resize(512);
  EXPECT_EQ(decode(512, gaps).strings, 60);
}

TEST(fsst_test, a_corrupt_batch_is_reported) {
  const Rows rows{Phrases(22, 64)};
  const auto encoder = irs::fsst::Train(rows.values.size(), rows.lengths.data(),
                                        rows.starts.data());
  uint8_t table[irs::fsst::kMaxTableSize];
  const size_t table_size = irs::fsst::Export(*encoder, table);
  irs::fsst::Decoder decoder;
  ASSERT_EQ(irs::fsst::Import(decoder, table, table_size), table_size);
  std::vector<uint32_t> ends(64);
  const std::vector<uint32_t> sizes(64, 5);
  const std::vector<uint32_t> gaps(64, 0);
  const auto decode = [&](const std::vector<uint8_t>& in, size_t capacity) {
    std::vector<uint8_t> out(capacity + irs::fsst::kOutputSlack);
    return irs::fsst::DecompressStrings(decoder, in, sizes, gaps.data(),
                                        out.data(), capacity, ends.data());
  };
  std::vector<uint8_t> in(320, 0);
  const auto whole = decode(in, 4096);
  ASSERT_EQ(whole.strings, 64);
  ASSERT_LE(whole.written, 4096);
  EXPECT_EQ(decode(in, whole.written).written, whole.written);
  EXPECT_EQ(decode(in, whole.written - 1).written, irs::fsst::kCorrupt);
  in.pop_back();
  EXPECT_EQ(decode(in, 4096).written, irs::fsst::kCorrupt);
  in.push_back(0);
  for (const size_t string : {0, 5, 6, 12, 31, 63}) {
    auto escaped = in;
    escaped[string * 5 + 4] = irs::fsst::kEscape;
    EXPECT_EQ(decode(escaped, 4096).written, irs::fsst::kCorrupt) << string;
    escaped[string * 5 + 3] = irs::fsst::kEscape;
    EXPECT_NE(decode(escaped, 4096).written, irs::fsst::kCorrupt) << string;
    escaped[string * 5 + 2] = irs::fsst::kEscape;
    EXPECT_EQ(decode(escaped, 4096).written, irs::fsst::kCorrupt) << string;
  }
}

TEST(fsst_test, import_rejects_bad_tables) {
  const Rows rows{Phrases(11, 100)};
  const auto encoder = irs::fsst::Train(rows.values.size(), rows.lengths.data(),
                                        rows.starts.data());
  uint8_t table[irs::fsst::kMaxTableSize];
  const size_t table_size = irs::fsst::Export(*encoder, table);
  irs::fsst::Decoder decoder;
  EXPECT_EQ(irs::fsst::Import(decoder, table, 16), irs::fsst::kOutOfBounds);
  EXPECT_EQ(irs::fsst::Import(decoder, table, table_size - 1),
            irs::fsst::kOutOfBounds);
  auto zero_terminated = std::to_array(table);
  zero_terminated[8] = 1;
  EXPECT_EQ(irs::fsst::Import(decoder, zero_terminated.data(), table_size),
            irs::fsst::kOutOfBounds);
  auto old_version = std::to_array(table);
  old_version[7] ^= 1;
  EXPECT_EQ(irs::fsst::Import(decoder, old_version.data(), table_size),
            irs::fsst::kVersionMismatch);
  auto too_many = std::to_array(table);
  std::memset(too_many.data() + 9, 255, 8);
  EXPECT_EQ(irs::fsst::Import(decoder, too_many.data(), too_many.size()),
            irs::fsst::kOutOfBounds);
}

Compressed Compress12(const irs::fsst12::Encoder& encoder, const Rows& rows,
                      size_t capacity) {
  Compressed c;
  c.out.assign(capacity + 16, 0);
  c.lengths.assign(rows.values.size(), 0);
  c.starts.assign(rows.values.size(), nullptr);
  c.done = irs::fsst12::Compress(
    encoder, rows.values.size(), rows.lengths.data(), rows.starts.data(),
    capacity, c.out.data(), c.lengths.data(), c.starts.data());
  return c;
}

void RoundTrip12(const std::vector<std::string>& values) {
  const Rows rows{values};
  const auto encoder = irs::fsst12::Train(
    rows.values.size(), rows.lengths.data(), rows.starts.data());
  std::vector<uint8_t> table(irs::fsst12::kMaxTableSize);
  const size_t table_size = irs::fsst12::Export(*encoder, table.data());
  auto decoder = std::make_unique<irs::fsst12::Decoder>();
  ASSERT_EQ(irs::fsst12::Import(*decoder, table.data(), table_size),
            table_size);
  const auto c =
    Compress12(*encoder, rows, 16 + 2 * rows.total + 8 * rows.values.size());
  ASSERT_EQ(c.done, rows.values.size());
  std::vector<uint8_t> out(1 << 16);
  for (size_t i = 0; i < c.done; ++i) {
    const auto& want = rows.values[i];
    ASSERT_EQ(irs::fsst12::DecodedSize(*decoder, c.starts[i], c.lengths[i]),
              want.size());
    for (const size_t room : {want.size() + 32, c.lengths[i] * 8}) {
      ASSERT_EQ(irs::fsst12::Decompress(*decoder, c.starts[i], c.lengths[i],
                                        out.data(), room),
                want.size());
      ASSERT_EQ(std::memcmp(out.data(), want.data(), want.size()), 0);
    }
    for (const size_t capacity : {size_t{0}, size_t{1}, want.size() / 2}) {
      std::fill(out.begin(), out.end(), 0);
      ASSERT_EQ(irs::fsst12::Decompress(*decoder, c.starts[i], c.lengths[i],
                                        out.data(), capacity),
                want.size());
      ASSERT_EQ(std::memcmp(out.data(), want.data(), capacity), 0);
      ASSERT_EQ(out[capacity], 0);
    }
    for (const size_t bytes : {size_t{0}, size_t{1}, size_t{9}, want.size()}) {
      const size_t got = irs::fsst12::DecompressPrefix(
        *decoder, c.starts[i], c.lengths[i], out.data(), bytes);
      ASSERT_GE(got, std::min(bytes, want.size()));
      ASSERT_EQ(
        std::memcmp(out.data(), want.data(), std::min(got, want.size())), 0);
    }
  }
}

TEST(fsst12_test, round_trips_every_kind_of_input) {
  RoundTrip12(Phrases(21, 3000));
  RoundTrip12(Phrases(22, 3));
  RoundTrip12(Words(23, 40000, 30, 26));
  RoundTrip12(Words(24, 2000, 3000, 26));
  RoundTrip12(Binary(25, 2000, 64));
  RoundTrip12(std::vector<std::string>(30, std::string(50, '\0')));
  RoundTrip12(std::vector<std::string>(20));
}

TEST(fsst12_test, compression_stops_where_the_output_ends) {
  const Rows rows{Phrases(26, 300)};
  const auto encoder = irs::fsst12::Train(
    rows.values.size(), rows.lengths.data(), rows.starts.data());
  const auto full = Compress12(*encoder, rows, 16 + 2 * rows.total + 2400);
  ASSERT_EQ(full.done, rows.values.size());
  size_t coded = 0;
  for (size_t i = 0; i < full.done; ++i) {
    coded += full.lengths[i];
  }
  for (const size_t capacity : {size_t{0}, size_t{7}, coded / 2}) {
    const auto part = Compress12(*encoder, rows, capacity);
    ASSERT_LT(part.done, rows.values.size());
    for (size_t i = 0; i < part.done; ++i) {
      ASSERT_EQ(part.lengths[i], full.lengths[i]);
      ASSERT_EQ(std::memcmp(part.starts[i], full.starts[i], part.lengths[i]),
                0);
    }
  }
}

TEST(fsst12_test, corrupt_codes_and_tables_are_rejected) {
  const Rows rows{Phrases(27, 200)};
  const auto encoder = irs::fsst12::Train(
    rows.values.size(), rows.lengths.data(), rows.starts.data());
  std::vector<uint8_t> table(irs::fsst12::kMaxTableSize);
  const size_t table_size = irs::fsst12::Export(*encoder, table.data());
  auto decoder = std::make_unique<irs::fsst12::Decoder>();
  EXPECT_EQ(irs::fsst12::Import(*decoder, table.data(), 23),
            irs::fsst12::kOutOfBounds);
  EXPECT_EQ(irs::fsst12::Import(*decoder, table.data(), table_size - 1),
            irs::fsst12::kOutOfBounds);
  EXPECT_EQ(irs::fsst12::Import(*decoder, table.data(), 25),
            irs::fsst12::kOutOfBounds);
  auto old_version = table;
  old_version[7] ^= 1;
  EXPECT_EQ(irs::fsst12::Import(*decoder, old_version.data(), table_size),
            irs::fsst12::kVersionMismatch);
  auto too_many = table;
  std::memset(too_many.data() + 8, 255, 16);
  EXPECT_EQ(irs::fsst12::Import(*decoder, too_many.data(), table_size),
            irs::fsst12::kOutOfBounds);
  auto bad_length = table;
  bad_length[24] = 9;
  EXPECT_EQ(irs::fsst12::Import(*decoder, bad_length.data(), table_size),
            irs::fsst12::kOutOfBounds);
  bad_length[24] = 0;
  EXPECT_EQ(irs::fsst12::Import(*decoder, bad_length.data(), table_size),
            irs::fsst12::kOutOfBounds);
  EXPECT_EQ(irs::fsst12::Import(*decoder, table.data(), 25 + table[24]),
            irs::fsst12::kOutOfBounds);
  ASSERT_EQ(irs::fsst12::Import(*decoder, table.data(), table_size),
            table_size);
  const uint8_t codes[4] = {1, 2, 3, 4};
  uint8_t out[64];
  EXPECT_EQ(irs::fsst12::Decompress(*decoder, codes, 1, out, sizeof(out)),
            irs::fsst12::kCorrupt);
  EXPECT_EQ(irs::fsst12::Decompress(*decoder, codes, 4, out, sizeof(out)),
            irs::fsst12::kCorrupt);
  EXPECT_EQ(irs::fsst12::Decompress(*decoder, codes, 4, out, 4),
            irs::fsst12::kCorrupt);
  EXPECT_EQ(irs::fsst12::DecompressPrefix(*decoder, codes, 4, out, 40),
            irs::fsst12::kCorrupt);
  EXPECT_EQ(irs::fsst12::DecodedSize(*decoder, codes, 4),
            irs::fsst12::kCorrupt);
}

}  // namespace
