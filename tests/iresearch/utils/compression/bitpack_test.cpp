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
#include <array>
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

template<typename T>
using Pack = void (*)(const T*, irs::byte_type*);

template<typename T>
using Unpack = void (*)(const irs::byte_type*, T*);

template<typename T, bool kIncludeEnds = false, typename Make>
constexpr auto Widths(Make make) {
  constexpr uint32_t kCount =
    kIncludeEnds ? bitpack::kWordBits<T> + 1 : bitpack::kWordBits<T> - 1;
  return [&]<uint32_t... I>(std::integer_sequence<uint32_t, I...>) {
    return std::array{make.template operator()<I + !kIncludeEnds>()...};
  }(std::make_integer_sequence<uint32_t, kCount>{});
}

template<typename Word, size_t kLanes>
void CheckRowsOfEveryWidth() {
  struct Rows {
    Pack<Word> pack;
    Unpack<Word> unpack;
  };
  static constexpr auto kWidths = Widths<Word, true>([]<unsigned W> {
    return Rows{
      [](const Word* in, irs::byte_type* out) {
        bitpack::PackRows<Word, kLanes, W>(
          out,
          [&]<unsigned J>(bitpack::Row<Word, kLanes>& row) IRS_FORCE_INLINE {
            std::memcpy(&row, in + J * kLanes, sizeof(row));
          });
      },
      [](const irs::byte_type* in, Word* out) {
        bitpack::UnpackRows<Word, kLanes, W>(
          in, [&]<unsigned J>(const bitpack::Row<Word, kLanes>& row)
                IRS_FORCE_INLINE { irs::simd::Store(out + J * kLanes, row); });
      },
    };
  });
  constexpr unsigned kRows = bitpack::kWordBits<Word>;
  constexpr size_t kValues = kRows * kLanes;
  for (unsigned width = 0; width < kWidths.size(); ++width) {
    SCOPED_TRACE(testing::Message() << "word bits " << kRows << ", lanes "
                                    << kLanes << ", width " << width);
    const auto values = RandomValues<Word>(kValues, width, width);
    std::vector<irs::byte_type> expected(width * kLanes * sizeof(Word));
    for (size_t i = 0; i != kValues; ++i) {
      const size_t row = i / kLanes;
      const size_t lane = i % kLanes;
      for (unsigned bit = 0; bit != width; ++bit) {
        const size_t at = row * width + bit;
        const size_t word = at / kRows * kLanes + lane;
        SetBit(expected, word * kRows + at % kRows, (values[i] >> bit) & 1);
      }
    }
    std::vector<irs::byte_type> packed(expected.size() + 1, 0xa5);
    kWidths[width].pack(values.data(), packed.data());
    ASSERT_TRUE(
      absl::c_equal(expected, std::span{packed}.first(expected.size())));
    ASSERT_EQ(0xa5, packed.back());
    std::vector<Word> unpacked(kValues);
    kWidths[width].unpack(expected.data(), unpacked.data());
    ASSERT_EQ(values, unpacked);
  }
}

template<typename T>
struct Read {
  uint32_t count;
  bitpack::StepReach reach;
  Unpack<T> unpack;
};

template<typename T>
void ExpectReads(uint32_t width, Read<T> read) {
  SCOPED_TRACE(testing::Message()
               << "values " << read.count << ", before " << read.reach.before
               << ", past " << read.reach.past);
  const auto values = RandomValues<T>(read.count, width, width);
  const auto bytes = PackStream(values, width);
  const auto size = read.reach.before + bytes.size() + read.reach.past;
  GuardedMemory guarded{size};
  for (auto* from : {guarded.First(), guarded.Last(size)}) {
    std::memset(from, 0xFF, size);
    std::memcpy(from + read.reach.before, bytes.data(), bytes.size());
    std::vector<T> unpacked(values.size());
    read.unpack(from + read.reach.before, unpacked.data());
    EXPECT_EQ(values, unpacked);
  }
}

template<typename T>
void ExpectWrites(const std::vector<T>& values,
                  const std::vector<irs::byte_type>& bytes, size_t touched,
                  Pack<T> pack) {
  GuardedMemory guarded{touched};
  auto* out = guarded.Last(touched);
  std::memset(out, 0xA5, touched);
  pack(values.data(), out);
  EXPECT_EQ(0, std::memcmp(bytes.data(), out, bytes.size()));
}

template<typename T, uint32_t W, bitpack::Reads kReads, uint32_t kValues>
constexpr Read<T> UnpackStep() {
  return {kValues, bitpack::ReachOf<W, T, kReads, kValues>(),
          [](const irs::byte_type* in, T* out) {
            bitpack::UnpackStep<W, T, kReads, kValues>(
              in, [&]<uint32_t kFirst>(const auto& lanes) IRS_FORCE_INLINE {
                constexpr size_t kLanes = sizeof(lanes) / sizeof(T);
                std::memcpy(
                  out + kFirst, &lanes,
                  std::min<size_t>(kLanes, kValues - kFirst) * sizeof(T));
              });
          }};
}

template<typename T>
void CheckSteps() {
  struct Step {
    std::array<Read<T>, 6> reads;
    uint32_t count;
    uint32_t bytes;
    uint32_t past;
    Pack<T> exact;
    Pack<T> padded;
  };
  static constexpr auto kWidths = Widths<T>([]<uint32_t W> {
    return Step{{UnpackStep<T, W, bitpack::Reads::kOwn, bitpack::kWindow>(),
                 UnpackStep<T, W, bitpack::Reads::kOwn, bitpack::kGroup>(),
                 UnpackStep<T, W, bitpack::Reads::kPast, bitpack::kWindow>(),
                 UnpackStep<T, W, bitpack::Reads::kPast, bitpack::kGroup>(),
                 UnpackStep<T, W, bitpack::Reads::kAround, bitpack::kWindow>(),
                 UnpackStep<T, W, bitpack::Reads::kAround, bitpack::kGroup>()},
                bitpack::kPackValues<W>,
                bitpack::kPackBytes<W>,
                bitpack::kPackPast<W>,
                &bitpack::PackStep<W, T, true>,
                &bitpack::PackStep<W, T, false>};
  });
  for (uint32_t width = 1; width <= kWidths.size(); ++width) {
    SCOPED_TRACE(testing::Message()
                 << "value bits " << 8 * sizeof(T) << ", width " << width);
    const auto& step = kWidths[width - 1];
    for (const auto& read : step.reads) {
      ExpectReads(width, read);
    }
    auto values = RandomValues<T>(step.count, width, width);
    const auto expected = PackStream(values, width);
    ASSERT_EQ(step.bytes, expected.size());
    std::mt19937_64 rng{width};
    for (auto& value : values) {
      value |= static_cast<T>(static_cast<T>(rng() << (width - 1)) << 1);
    }
    ExpectWrites(values, expected, step.bytes, step.exact);
    ExpectWrites(values, expected, step.bytes + step.past, step.padded);
  }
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

template<typename T>
void CheckWideSteps() {
  struct Step {
    std::array<Read<T>, 4> reads;
    uint32_t count;
    uint32_t bytes;
    Pack<T> pack;
  };
  static constexpr auto kWidths = Widths<T>([]<uint32_t W> {
    constexpr auto kStep = bitpack::kWideStep<T>;
    constexpr auto kGroup = bitpack::kGroup;
    return Step{{Read<T>{kStep, {}, &UnpackWide<T, W, kStep, true>},
                 Read<T>{kStep,
                         {.past = bitpack::kWidePast<W, T, kStep>},
                         &UnpackWide<T, W, kStep, false>},
                 Read<T>{kGroup, {}, &UnpackWide<T, W, kGroup, true>},
                 Read<T>{kGroup,
                         {.past = bitpack::kWidePast<W, T, kGroup>},
                         &UnpackWide<T, W, kGroup, false>}},
                bitpack::kPackWideValues<W>,
                bitpack::kPackWideBytes<W>,
                &PackWide<T, W>};
  });
  for (uint32_t width = 1; width <= kWidths.size(); ++width) {
    SCOPED_TRACE(testing::Message()
                 << "value bits " << 8 * sizeof(T) << ", width " << width);
    const auto& step = kWidths[width - 1];
    for (const auto& read : step.reads) {
      ExpectReads(width, read);
    }
    const auto values = RandomValues<T>(step.count, width, width);
    ExpectWrites(values, PackStream(values, width), step.bytes, step.pack);
  }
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
  static constexpr auto kWindows =
    Widths<uint32_t>([]<uint32_t W> { return &bitpack::PackWindow<W>; });
  for (uint32_t width = 1; width <= kWindows.size(); ++width) {
    SCOPED_TRACE(width);
    const auto values = RandomValues<uint32_t>(bitpack::kWindow, width, width);
    ExpectWrites(values, PackStream(values, width), width, kWindows[width - 1]);
  }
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
