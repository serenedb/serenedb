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
#include <cstdint>
#include <cstring>
#include <iresearch/utils/bitpack.hpp>
#include <iresearch/utils/cpu_features.hpp>
#include <random>
#include <type_traits>
#include <utility>
#include <vector>

#include "guarded_memory.hpp"
#include "tests_shared.hpp"

namespace {

namespace bitpack = irs::bitpack;

using tests::GuardedMemory;

template<typename T>
std::vector<T> RandomValues(size_t count, unsigned width, uint64_t seed) {
  std::mt19937_64 rng{seed};
  const uint64_t mask = width >= 64 ? ~uint64_t{0} : (uint64_t{1} << width) - 1;
  std::vector<T> values(count);
  for (auto& value : values) {
    value = static_cast<T>(rng() & mask);
  }
  return values;
}

void SetBit(std::vector<irs::byte_type>& bytes, size_t at, bool bit) {
  bytes[at / 8] |= static_cast<irs::byte_type>(bit) << (at % 8);
}

template<typename T>
std::vector<irs::byte_type> PackStream(const std::vector<T>& values,
                                       uint32_t width) {
  std::vector<irs::byte_type> bytes((values.size() * width + 7) / 8);
  for (size_t i = 0; i != values.size(); ++i) {
    for (uint32_t bit = 0; bit != width; ++bit) {
      SetBit(bytes, i * width + bit, (uint64_t{values[i]} >> bit) & 1);
    }
  }
  return bytes;
}

template<typename Word, size_t kLanes, unsigned W>
void CheckRows() {
  constexpr unsigned kRows = bitpack::kWordBits<Word>;
  constexpr size_t kValues = kRows * kLanes;
  SCOPED_TRACE(testing::Message() << "word bits " << kRows << ", lanes "
                                  << kLanes << ", width " << W);
  const auto values = RandomValues<Word>(kValues, W, W);
  std::vector<irs::byte_type> expected(W * kLanes * sizeof(Word));
  for (size_t i = 0; i != kValues; ++i) {
    const size_t row = i / kLanes;
    const size_t lane = i % kLanes;
    for (unsigned bit = 0; bit != W; ++bit) {
      const size_t at = row * W + bit;
      const size_t word = at / kRows * kLanes + lane;
      SetBit(expected, word * kRows + at % kRows, (values[i] >> bit) & 1);
    }
  }
  std::vector<irs::byte_type> packed(expected.size() + 1, 0xa5);
  bitpack::PackRows<Word, kLanes, W>(
    packed.data(),
    [&]<unsigned J>(bitpack::Row<Word, kLanes>& row) IRS_FORCE_INLINE {
      std::memcpy(&row, values.data() + J * kLanes, sizeof(row));
    });
  ASSERT_EQ(0, std::memcmp(expected.data(), packed.data(), expected.size()));
  ASSERT_EQ(0xa5, packed.back());
  std::vector<Word> unpacked(kValues);
  bitpack::UnpackRows<Word, kLanes, W>(
    expected.data(),
    [&]<unsigned J>(const bitpack::Row<Word, kLanes>& row) IRS_FORCE_INLINE {
      irs::simd::Store(unpacked.data() + J * kLanes, row);
    });
  ASSERT_EQ(values, unpacked);
}

template<typename Word, size_t kLanes>
void CheckRowsOfEveryWidth() {
  [&]<unsigned... W>(std::integer_sequence<unsigned, W...>) {
    (CheckRows<Word, kLanes, W>(), ...);
  }(std::make_integer_sequence<unsigned, bitpack::kWordBits<Word> + 1>{});
}

template<typename T, uint32_t W>
void CheckWindow() {
  SCOPED_TRACE(testing::Message()
               << "value bits " << 8 * sizeof(T) << ", width " << W);
  const auto values = RandomValues<T>(bitpack::kWindow, W, W);
  const auto expected = PackStream(values, W);
  GuardedMemory guarded{W};
  auto* window = guarded.Last(W);
  bitpack::PackWindow<W>(values.data(), window);
  ASSERT_EQ(0, std::memcmp(expected.data(), window, W));
  {
    GuardedMemory wide{bitpack::kPackWindowWrites<W>};
    auto* at = wide.Last(bitpack::kPackWindowWrites<W>);
    bitpack::PackWindow<W, T, false>(values.data(), at);
    ASSERT_EQ(0, std::memcmp(expected.data(), at, W));
  }
  [&]<uint32_t... K>(std::integer_sequence<uint32_t, K...>) {
    (
      [&] {
        EXPECT_EQ(uint64_t{values[K]},
                  (bitpack::ExtractWindowValue<W, K>(window)))
          << "value " << K;
      }(),
      ...);
  }(std::make_integer_sequence<uint32_t, bitpack::kWindow>{});
  if constexpr (W <= bitpack::kMaxWindowBits) {
    GuardedMemory padded{bitpack::kWindowReads<W>};
    auto* in = padded.Last(bitpack::kWindowReads<W>);
    std::memcpy(in, expected.data(), W);
    const auto unpacked = bitpack::UnpackWindow<W>(in);
    for (size_t i = 0; i != bitpack::kWindow; ++i) {
      EXPECT_EQ(uint64_t{values[i]}, unpacked[i]) << "value " << i;
    }
  }
  if constexpr (W <= bitpack::kMaxWindowBits) {
    constexpr uint32_t kBefore = bitpack::kWindowTailBefore<W>;
    GuardedMemory tail{kBefore + W};
    auto* in = tail.Last(W);
    std::memcpy(in, expected.data(), W);
    const auto unpacked = bitpack::UnpackWindow<W, true>(in);
    for (size_t i = 0; i != bitpack::kWindow; ++i) {
      EXPECT_EQ(uint64_t{values[i]}, unpacked[i]) << "tail value " << i;
    }
  }
  if constexpr (bitpack::kMaxWindowBits < W &&
                W < bitpack::kWordBits<uint64_t>) {
    constexpr uint32_t kHalf = bitpack::kWindow / 2;
    GuardedMemory padded{bitpack::kWordsReads<W>};
    auto* in = padded.Last(bitpack::kWordsReads<W>);
    std::memset(in, 0xFF, bitpack::kWordsReads<W>);
    std::memcpy(in, expected.data(), W);
    const auto low = bitpack::UnpackWords<W, 0>(in);
    const auto high = bitpack::UnpackWords<W, kHalf>(in);
    for (size_t i = 0; i != kHalf; ++i) {
      EXPECT_EQ(uint64_t{values[i]}, low[i]) << "word value " << i;
      EXPECT_EQ(uint64_t{values[kHalf + i]}, high[i])
        << "word value " << kHalf + i;
    }
  }
}

template<typename T>
void CheckWindowsOfEveryWidth() {
  [&]<uint32_t... W>(std::integer_sequence<uint32_t, W...>) {
    (CheckWindow<T, W + 1>(), ...);
  }(std::make_integer_sequence<uint32_t, 8 * sizeof(T)>{});
}

static_assert(bitpack::kLanesFit<15, uint16_t>);
static_assert(bitpack::kLanesFit<31, uint32_t>);
static_assert(bitpack::kLanesFit<62, uint64_t> &&
              bitpack::kLanesFit<62, uint64_t, bitpack::kWindow / 2>);

template<typename L, uint32_t kFirst, uint32_t W>
void CheckLanes() {
  if constexpr (bitpack::kLanesFit<W, L, kFirst>) {
    constexpr uint32_t kCount = bitpack::kLaneCount<L>;
    constexpr uint32_t kReads = bitpack::kLanesReads<W, L, kFirst>;
    SCOPED_TRACE(testing::Message() << "lane bits " << 8 * sizeof(L)
                                    << ", first " << kFirst << ", width " << W);
    const auto values = RandomValues<L>(kFirst + kCount, W, W);
    const auto packed = PackStream(values, W);
    ASSERT_LE(packed.size(), kReads);
    GuardedMemory guarded{kReads};
    auto* in = guarded.Last(kReads);
    std::memcpy(in, packed.data(), packed.size());
    const auto unpacked = bitpack::UnpackLanes<W, L, kFirst>(in);
    for (size_t i = 0; i != kCount; ++i) {
      EXPECT_EQ(values[kFirst + i], unpacked[i]) << "value " << i;
    }
    constexpr uint32_t kBefore = bitpack::kLanesTailBefore<W, L, kFirst>;
    GuardedMemory tail{kBefore + packed.size()};
    auto* at = tail.Last(packed.size());
    std::memcpy(at, packed.data(), packed.size());
    const auto read = bitpack::UnpackLanes<W, L, kFirst, true>(at);
    for (size_t i = 0; i != kCount; ++i) {
      EXPECT_EQ(values[kFirst + i], read[i]) << "tail value " << i;
    }
  }
}

template<typename L, uint32_t kFirst>
void CheckLanesOfEveryWidth() {
  [&]<uint32_t... W>(std::integer_sequence<uint32_t, W...>) {
    (CheckLanes<L, kFirst, W + 1>(), ...);
  }(std::make_integer_sequence<uint32_t, bitpack::kWordBits<L> - 1>{});
}

template<uint32_t W>
void CheckSubBytes() {
  SCOPED_TRACE(testing::Message() << "sub-byte width " << W);
  const auto values = RandomValues<uint8_t>(bitpack::kSubByteGroup, W, W);
  const auto packed = PackStream(values, W);
  GuardedMemory guarded{packed.size()};
  auto* in = guarded.Last(packed.size());
  std::memcpy(in, packed.data(), packed.size());
  const auto unpacked = bitpack::UnpackSubBytes<W>(in);
  for (size_t i = 0; i != bitpack::kSubByteGroup; ++i) {
    EXPECT_EQ(values[i], unpacked[i]) << "value " << i;
  }
}

#if defined(__x86_64__)
template<typename L, uint32_t W>
IRS_TARGET_AVX512_VBMI2 void CheckWideLanes() {
  constexpr uint32_t kCount = bitpack::kLaneCount<L, bitpack::kWideBytes>;
  SCOPED_TRACE(testing::Message()
               << "lane bits " << 8 * sizeof(L) << ", width " << W);
  const auto values = RandomValues<L>(kCount, W, W);
  const auto packed = PackStream(values, W);
  GuardedMemory guarded{packed.size()};
  auto* in = guarded.Last(packed.size());
  std::memcpy(in, packed.data(), packed.size());
  const auto unpacked = bitpack::UnpackWideLanes<W, L>(in);
  for (size_t i = 0; i != kCount; ++i) {
    EXPECT_EQ(values[i], unpacked[i]) << "value " << i;
  }
  if constexpr (std::is_same_v<L, uint8_t>) {
    constexpr uint32_t kHalf = kCount / 2;
    GuardedMemory half{kHalf * W / 8};
    auto* from = half.Last(kHalf * W / 8);
    std::memcpy(from, packed.data(), kHalf * W / 8);
    const auto first = bitpack::UnpackWideLanes<W, L, kHalf>(from);
    for (size_t i = 0; i != kHalf; ++i) {
      EXPECT_EQ(values[i], first[i]) << "half value " << i;
    }
  }
}

template<uint32_t W>
void CheckDeposit() {
  SCOPED_TRACE(testing::Message() << "width " << W);
  const auto values = RandomValues<uint8_t>(bitpack::kWindow, W, W);
  const auto packed = PackStream(values, W);
  std::array<irs::byte_type, sizeof(uint64_t)> window;
  window.fill(0xFF);
  std::memcpy(window.data(), packed.data(), W);
  const uint64_t deposited = bitpack::DepositByteWindow<W>(window.data());
  std::array<uint8_t, bitpack::kWindow> unpacked;
  std::memcpy(unpacked.data(), &deposited, sizeof(deposited));
  for (size_t i = 0; i != bitpack::kWindow; ++i) {
    EXPECT_EQ(values[i], unpacked[i]) << "value " << i;
  }
}

template<typename L>
void CheckWideLanesOfEveryWidth() {
  [&]<uint32_t... W>(std::integer_sequence<uint32_t, W...>) {
    (CheckWideLanes<L, W + 1>(), ...);
  }(std::make_integer_sequence<uint32_t, bitpack::kWordBits<L> - 1>{});
}
#endif

}  // namespace

TEST(bitpack_test, rows_pack_into_interleaved_words_and_back) {
  ASSERT_NO_FATAL_FAILURE((CheckRowsOfEveryWidth<uint32_t, 8>()));
  ASSERT_NO_FATAL_FAILURE((CheckRowsOfEveryWidth<uint32_t, 32>()));
  ASSERT_NO_FATAL_FAILURE((CheckRowsOfEveryWidth<uint64_t, 16>()));
}

TEST(bitpack_test, windows_pack_into_the_bit_stream_and_read_only_it) {
  ASSERT_NO_FATAL_FAILURE(CheckWindowsOfEveryWidth<uint8_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWindowsOfEveryWidth<uint16_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWindowsOfEveryWidth<uint32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWindowsOfEveryWidth<uint64_t>());
}

TEST(bitpack_test, sub_byte_groups_read_only_their_values) {
  ASSERT_NO_FATAL_FAILURE(CheckSubBytes<1>());
  ASSERT_NO_FATAL_FAILURE(CheckSubBytes<2>());
  ASSERT_NO_FATAL_FAILURE(CheckSubBytes<4>());
}

TEST(bitpack_test, lanes_read_only_their_values) {
  ASSERT_NO_FATAL_FAILURE((CheckLanesOfEveryWidth<uint16_t, 0>()));
  ASSERT_NO_FATAL_FAILURE((CheckLanesOfEveryWidth<uint32_t, 0>()));
  ASSERT_NO_FATAL_FAILURE((CheckLanesOfEveryWidth<uint64_t, 0>()));
  ASSERT_NO_FATAL_FAILURE(
    (CheckLanesOfEveryWidth<uint64_t, bitpack::kWindow / 2>()));
}

#if defined(__x86_64__)
TEST(bitpack_test, avx512_lanes_read_only_their_values) {
  if (!irs::HasAvx512Vbmi2()) {
    GTEST_SKIP() << "no AVX-512 VBMI2";
  }
  ASSERT_NO_FATAL_FAILURE(CheckWideLanesOfEveryWidth<uint8_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWideLanesOfEveryWidth<uint16_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWideLanesOfEveryWidth<uint32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWideLanesOfEveryWidth<uint64_t>());
}

TEST(bitpack_test, deposited_windows_unpack_to_bytes) {
  ASSERT_NO_FATAL_FAILURE(CheckDeposit<1>());
  ASSERT_NO_FATAL_FAILURE(CheckDeposit<2>());
  ASSERT_NO_FATAL_FAILURE(CheckDeposit<3>());
  ASSERT_NO_FATAL_FAILURE(CheckDeposit<4>());
  ASSERT_NO_FATAL_FAILURE(CheckDeposit<5>());
  ASSERT_NO_FATAL_FAILURE(CheckDeposit<6>());
  ASSERT_NO_FATAL_FAILURE(CheckDeposit<7>());
}
#endif
