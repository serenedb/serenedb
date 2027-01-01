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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <random>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/bitpack.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "tests/iresearch/guarded_memory.hpp"
#include "tests/iresearch/tests_shared.hpp"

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
  ASSERT_TRUE(
    absl::c_equal(expected, std::span{packed}.first(expected.size())));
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

template<typename T, typename Unpack>
void ExpectReads(const std::vector<T>& values,
                 const std::vector<irs::byte_type>& bytes,
                 bitpack::StepReach reach, Unpack&& unpack) {
  const size_t size = reach.before + bytes.size() + reach.past;
  GuardedMemory guarded{size};
  for (auto* from : {guarded.First(), guarded.Last(size)}) {
    std::memset(from, 0xFF, size);
    std::memcpy(from + reach.before, bytes.data(), bytes.size());
    std::vector<T> unpacked(values.size());
    unpack(from + reach.before, unpacked.data());
    EXPECT_EQ(values, unpacked);
  }
}

template<typename Pack>
void ExpectWrites(const std::vector<irs::byte_type>& bytes, size_t touched,
                  Pack&& pack) {
  GuardedMemory guarded{touched};
  auto* out = guarded.Last(touched);
  std::memset(out, 0xA5, touched);
  pack(out);
  EXPECT_EQ(0, std::memcmp(bytes.data(), out, bytes.size()));
}

template<typename T, uint32_t W, bitpack::Reads kReads, uint32_t kValues>
void CheckUnpackStep() {
  SCOPED_TRACE(testing::Message() << "reads " << static_cast<int>(kReads)
                                  << ", values " << kValues);
  const auto values = RandomValues<T>(kValues, W, W);
  ExpectReads(
    values, PackStream(values, W), bitpack::ReachOf<W, T, kReads, kValues>(),
    [](const irs::byte_type* in, T* out) {
      bitpack::UnpackStep<W, T, kReads, kValues>(
        in, [&]<uint32_t kFirst>(const auto& lanes) IRS_FORCE_INLINE {
          constexpr size_t kLanes = sizeof(lanes) / sizeof(T);
          std::memcpy(out + kFirst, &lanes,
                      std::min<size_t>(kLanes, kValues - kFirst) * sizeof(T));
        });
    });
}

template<typename T, uint32_t W, bitpack::Reads kReads>
void CheckUnpackSteps() {
  CheckUnpackStep<T, W, kReads, bitpack::kWindow>();
  CheckUnpackStep<T, W, kReads, bitpack::kGroup>();
}

template<typename T, uint32_t W>
void CheckPackStep() {
  auto values = RandomValues<T>(bitpack::kPackValues<W>, W, W);
  const auto expected = PackStream(values, W);
  ASSERT_EQ(bitpack::kPackBytes<W>, expected.size());
  std::mt19937_64 rng{W};
  for (auto& value : values) {
    value |= static_cast<T>(static_cast<T>(rng() << (W - 1)) << 1);
  }
  ExpectWrites(expected, expected.size(), [&](irs::byte_type* out) {
    bitpack::PackStep<W, T, true>(values.data(), out);
  });
  ExpectWrites(expected, expected.size() + bitpack::kPackPast<W>,
               [&](irs::byte_type* out) {
                 bitpack::PackStep<W, T, false>(values.data(), out);
               });
}

template<uint32_t W>
void CheckPackWindow() {
  const auto values = RandomValues<uint32_t>(bitpack::kWindow, W, W);
  const auto expected = PackStream(values, W);
  ExpectWrites(expected, W, [&](irs::byte_type* out) {
    bitpack::PackWindow<W>(values.data(), out);
  });
}

template<typename T, typename Check>
void ForEveryPackedWidth(Check&& check) {
  [&]<uint32_t... W>(std::integer_sequence<uint32_t, W...>) {
    (
      [&] {
        SCOPED_TRACE(testing::Message()
                     << "value bits " << 8 * sizeof(T) << ", width " << W + 1);
        check.template operator()<W + 1>();
      }(),
      ...);
  }(std::make_integer_sequence<uint32_t, bitpack::kWordBits<T> - 1>{});
}

template<typename T>
void CheckSteps() {
  ForEveryPackedWidth<T>([]<uint32_t W> {
    CheckUnpackSteps<T, W, bitpack::Reads::kOwn>();
    CheckUnpackSteps<T, W, bitpack::Reads::kPast>();
    CheckUnpackSteps<T, W, bitpack::Reads::kAround>();
    CheckPackStep<T, W>();
  });
}

#if defined(__x86_64__)
template<typename T, uint32_t W, uint32_t kValues, bool kExact>
IRS_TARGET_AVX512_VBMI2 void UnpackWide(const irs::byte_type* in, T* out) {
  bitpack::UnpackWideStep<W, T, kValues, kExact>(
    in, [&]<uint32_t kFirst>(const bitpack::WideLanes<T>& lanes)
          IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
            constexpr size_t kLanes = sizeof(lanes) / sizeof(T);
            std::memcpy(out + kFirst, &lanes,
                        std::min<size_t>(kLanes, kValues - kFirst) * sizeof(T));
          });
}

template<typename T, uint32_t W>
IRS_TARGET_AVX512_VBMI2 void PackWide(const T* in, irs::byte_type* out) {
  bitpack::PackWideStep<W, T>(in, out);
}

template<typename T, uint32_t W, uint32_t kValues>
void CheckUnpackWide() {
  SCOPED_TRACE(testing::Message() << "values " << kValues);
  const auto values = RandomValues<T>(kValues, W, W);
  const auto packed = PackStream(values, W);
  ExpectReads(values, packed, {}, &UnpackWide<T, W, kValues, true>);
  ExpectReads(values, packed, {.past = bitpack::kWidePast<W, T, kValues>},
              &UnpackWide<T, W, kValues, false>);
}

template<typename T>
void CheckWideSteps() {
  ForEveryPackedWidth<T>([]<uint32_t W> {
    CheckUnpackWide<T, W, bitpack::kWideStep<T>>();
    CheckUnpackWide<T, W, bitpack::kGroup>();
    const auto values = RandomValues<T>(bitpack::kPackWideValues<W>, W, W);
    const auto expected = PackStream(values, W);
    ExpectWrites(
      expected, bitpack::kPackWideBytes<W>,
      [&](irs::byte_type* out) { PackWide<T, W>(values.data(), out); });
  });
}
#endif

}  // namespace

TEST(bitpack_test, rows_pack_into_interleaved_words_and_back) {
  ASSERT_NO_FATAL_FAILURE((CheckRowsOfEveryWidth<uint32_t, 8>()));
  ASSERT_NO_FATAL_FAILURE((CheckRowsOfEveryWidth<uint32_t, 32>()));
  ASSERT_NO_FATAL_FAILURE((CheckRowsOfEveryWidth<uint64_t, 16>()));
}

TEST(bitpack_test, steps_touch_only_the_bytes_they_declare) {
  ASSERT_NO_FATAL_FAILURE(CheckSteps<uint8_t>());
  ASSERT_NO_FATAL_FAILURE(CheckSteps<uint16_t>());
  ASSERT_NO_FATAL_FAILURE(CheckSteps<uint32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckSteps<uint64_t>());
}

TEST(bitpack_test, windows_pack_into_their_own_bytes) {
  ForEveryPackedWidth<uint32_t>([]<uint32_t W> { CheckPackWindow<W>(); });
}

#if defined(__x86_64__)
TEST(bitpack_test, avx512_steps_touch_only_the_bytes_they_declare) {
  if (!irs::HasAvx512Vbmi2()) {
    GTEST_SKIP() << "no AVX-512 VBMI2";
  }
  ASSERT_NO_FATAL_FAILURE(CheckWideSteps<uint8_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWideSteps<uint16_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWideSteps<uint32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWideSteps<uint64_t>());
}
#endif
