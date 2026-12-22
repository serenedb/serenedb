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

#include <cstdint>
#include <cstring>
#include <iresearch/common/bitpacking.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/helper.hpp>
#include <iresearch/utils/cpu_features.hpp>
#include <random>
#include <span>
#include <string_view>
#include <type_traits>
#include <vector>

#include "guarded_memory.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::bitpacking_width_t;
using duckdb::BitpackingPrimitives;
using duckdb::idx_t;

constexpr idx_t kGroup = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
constexpr uint8_t kCanary = 0xa5;
constexpr idx_t kCounts[] = {
  32,     2 * 32,  3 * 32,  4 * 32,  5 * 32,   6 * 32,   7 * 32, 8 * 32,
  9 * 32, 10 * 32, 63 * 32, 64 * 32, 65 * 32,  1,        2,      31,
  33,     63,      65,      100,     1000 + 7, 2048 + 31};

template<typename T>
constexpr unsigned kBits = 8 * sizeof(T);

template<typename T>
using Unsigned = std::make_unsigned_t<T>;

template<typename T>
Unsigned<T> LowBits(T value, unsigned width) {
  const auto bits = static_cast<Unsigned<T>>(value);
  if (width == kBits<T>) {
    return bits;
  }
  return static_cast<Unsigned<T>>(bits & ((uint64_t{1} << width) - 1));
}

template<typename T>
std::vector<uint8_t> Reference(const std::vector<T>& values, unsigned width) {
  std::vector<uint8_t> bytes(
    BitpackingPrimitives::GetRequiredSize(values.size(), width));
  for (idx_t i = 0; i < values.size(); ++i) {
    const uint64_t value = LowBits(values[i], width);
    for (unsigned bit = 0; bit < width; ++bit) {
      const idx_t at = i * width + bit;
      bytes[at / 8] |= static_cast<uint8_t>(((value >> bit) & 1) << (at % 8));
    }
  }
  return bytes;
}

template<typename T>
T Framed(T value, unsigned width, T frame) {
  return static_cast<T>(LowBits(value, width) +
                        static_cast<Unsigned<T>>(frame));
}

template<typename T>
struct Level {
  std::string_view name;
  const duckdb::bitpacking::Kernels<Unsigned<T>>* kernels;
};

template<typename T>
std::vector<Level<T>> Levels() {
  using U = Unsigned<T>;
  std::vector<Level<T>> levels{
    {"baseline", duckdb::bitpacking::KERNELS_OF<U, false>.data()}};
  if (irs::HasAvx512Vbmi2()) {
    levels.push_back(
      {"avx512", duckdb::bitpacking::KERNELS_OF<U, true>.data()});
  }
  return levels;
}

template<typename T>
void CheckLayout(std::mt19937_64& rng, idx_t count) {
  const idx_t padded = BitpackingPrimitives::RoundUpToAlgorithmGroupSize(count);
  for (unsigned width = 0; width <= kBits<T>; ++width) {
    SCOPED_TRACE(testing::Message() << "bits " << kBits<T> << ", width "
                                    << width << ", count " << count);
    std::vector<T> values(count);
    for (auto& value : values) {
      value = static_cast<T>(rng());
    }
    const auto expected = Reference(values, width);
    const auto size = expected.size();
    std::vector<uint8_t> packed(size + 2, kCanary);
    BitpackingPrimitives::PackBuffer<T>(packed.data() + 1, values.data(), count,
                                        static_cast<bitpacking_width_t>(width));
    ASSERT_EQ(kCanary, packed.front());
    ASSERT_EQ(kCanary, packed.back());
    ASSERT_TRUE(absl::c_equal(expected, std::span{packed}.subspan(1, size)));

    tests::GuardedMemory guarded{size};
    auto* input = guarded.Last(size);
    absl::c_copy(expected, input);
    std::vector<T> decoded(padded);
    const auto frame = static_cast<T>(rng());
    BitpackingPrimitives::UnPackBufferWithFrame<T>(
      reinterpret_cast<duckdb::data_ptr_t>(decoded.data()), input, count,
      static_cast<bitpacking_width_t>(width), frame);
    for (idx_t i = 0; i < padded; ++i) {
      const T value = i < count ? values[i] : T{0};
      ASSERT_EQ(Framed(value, width, frame), decoded[i]) << "value " << i;
    }

    std::vector<Unsigned<T>> source(padded);
    for (idx_t i = 0; i < count; ++i) {
      source[i] = static_cast<Unsigned<T>>(values[i]);
    }
    for (const auto& [level, kernels] : Levels<T>()) {
      std::vector<Unsigned<T>> unpacked(padded);
      kernels[width].unpack(input, unpacked.data(), padded,
                            static_cast<Unsigned<T>>(frame));
      for (idx_t i = 0; i < padded; ++i) {
        const T value = i < count ? values[i] : T{0};
        ASSERT_EQ(Framed(value, width, frame), static_cast<T>(unpacked[i]))
          << level << " value " << i;
      }
      tests::GuardedMemory written{size};
      auto* output = written.Last(size);
      kernels[width].pack(source.data(), output, padded);
      ASSERT_TRUE(absl::c_equal(expected, std::span{output, size})) << level;
      const auto group_bytes = kGroup * width / 8;
      for (idx_t i = 0; i < padded; i += kGroup) {
        tests::GuardedMemory one{group_bytes + 1};
        auto* group = one.Last(group_bytes);
        std::memcpy(group, input + i / kGroup * group_bytes, group_bytes);
        std::vector<Unsigned<T>> values_of_group(kGroup);
        kernels[width].unpack_group(group, values_of_group.data());
        for (idx_t k = 0; k < kGroup; ++k) {
          ASSERT_EQ(LowBits(static_cast<T>(source[i + k]), width),
                    values_of_group[k])
            << level << " value " << i + k;
        }
      }
    }

    std::vector<T> block(kGroup);
    for (idx_t group = 0; group < padded / kGroup; ++group) {
      BitpackingPrimitives::UnPackBlock<T>(
        reinterpret_cast<duckdb::data_ptr_t>(block.data()),
        input + group * kGroup * width / 8,
        static_cast<bitpacking_width_t>(width), true);
      for (idx_t i = 0; i < kGroup; ++i) {
        const idx_t row = group * kGroup + i;
        const T value = row < count ? values[row] : T{0};
        ASSERT_EQ(Framed(value, width, T{0}), block[i]) << "value " << row;
      }
    }
  }
}

template<typename T>
void CheckLayouts() {
  std::mt19937_64 rng{kBits<T>};
  for (const auto count : kCounts) {
    ASSERT_NO_FATAL_FAILURE(CheckLayout<T>(rng, count));
  }
}

template<typename T>
void CheckWholeSteps() {
  constexpr idx_t kStep = irs::bitpack::kWindow;
  std::mt19937_64 rng{kBits<T>};
  for (unsigned width = 0; width <= kBits<T>; ++width) {
    for (idx_t steps = 0; steps <= 17; ++steps) {
      SCOPED_TRACE(testing::Message() << "bits " << kBits<T> << ", width "
                                      << width << ", steps " << steps);
      std::vector<T> values(steps * kStep);
      for (auto& value : values) {
        value = LowBits(static_cast<T>(rng()), width);
      }
      const auto size = values.size() * width / 8;
      const auto packed = Reference(values, width);
      tests::GuardedMemory guarded{size + 1};
      auto* input = guarded.Last(size);
      absl::c_copy(std::span{packed}.first(size), input);
      for (const auto& [level, kernels] : Levels<T>()) {
        std::vector<T> unpacked(values.size() + 1, static_cast<T>(kCanary));
        kernels[width].unpack(input, unpacked.data(), values.size(), T{0});
        ASSERT_EQ(static_cast<T>(kCanary), unpacked.back()) << level;
        unpacked.pop_back();
        ASSERT_EQ(values, unpacked) << level;
      }
    }
  }
}

template<typename T>
void CheckSignedRoundTrip() {
  static_assert(std::is_signed_v<T>);
  std::mt19937_64 rng{kBits<T>};
  for (const auto count : kCounts) {
    const idx_t padded =
      BitpackingPrimitives::RoundUpToAlgorithmGroupSize(count);
    for (unsigned width = 1; width <= kBits<T>; ++width) {
      SCOPED_TRACE(testing::Message() << "bits " << kBits<T> << ", width "
                                      << width << ", count " << count);
      std::vector<T> values(count);
      for (auto& value : values) {
        value = static_cast<T>(static_cast<T>(rng()) >> (kBits<T> - width));
      }
      std::vector<uint8_t> packed(
        BitpackingPrimitives::GetRequiredSize(count, width));
      BitpackingPrimitives::PackBuffer<T>(
        packed.data(), values.data(), count,
        static_cast<bitpacking_width_t>(width));
      std::vector<T> decoded(padded);
      BitpackingPrimitives::UnPackBuffer<T>(
        reinterpret_cast<duckdb::data_ptr_t>(decoded.data()), packed.data(),
        count, static_cast<bitpacking_width_t>(width));
      for (idx_t i = 0; i < count; ++i) {
        ASSERT_EQ(values[i], decoded[i]) << "value " << i;
      }
      BitpackingPrimitives::UnPackBuffer<T>(
        reinterpret_cast<duckdb::data_ptr_t>(decoded.data()), packed.data(),
        count, static_cast<bitpacking_width_t>(width), true);
      for (idx_t i = 0; i < count; ++i) {
        ASSERT_EQ(static_cast<T>(LowBits(values[i], width)), decoded[i])
          << "value " << i;
      }
    }
  }
}

template<typename T>
void CheckValuesFromAnyBit() {
  std::mt19937_64 rng{kBits<T> + 1};
  constexpr idx_t kFirsts[] = {0, 1, 2, 3, 5, 7, 8, 13, 31, 32, 33, 40};
  constexpr idx_t kSizes[] = {0, 1, 2, 7, 8, 9, 24, 31, 32, 33, 64, 71, 200};
  for (unsigned width = 1; width <= kBits<T>; ++width) {
    std::vector<T> values(256);
    for (auto& value : values) {
      value = static_cast<T>(rng());
    }
    const auto stream = Reference(values, width);
    for (const auto first : kFirsts) {
      for (const auto count : kSizes) {
        if (first + count > values.size()) {
          continue;
        }
        SCOPED_TRACE(testing::Message()
                     << "bits " << kBits<T> << ", width " << width << ", first "
                     << first << ", count " << count);
        const idx_t begin = first * width;
        const idx_t bytes = (begin % 8 + count * width + 7) / 8;
        tests::GuardedMemory guarded{bytes + 1};
        auto* input = guarded.Last(bytes);
        std::memcpy(input, stream.data() + begin / 8, bytes);
        for (const auto frame : {T{0}, static_cast<T>(rng())}) {
          std::vector<T> decoded(count + 1, static_cast<T>(kCanary));
          duckdb::bitpacking::UnpackValues<T>(input, begin % 8, decoded.data(),
                                              count, width, frame);
          for (idx_t i = 0; i < count; ++i) {
            ASSERT_EQ(static_cast<T>(LowBits(values[first + i], width) + frame),
                      decoded[i])
              << "value " << i;
          }
          ASSERT_EQ(static_cast<T>(kCanary), decoded[count]);
        }
      }
    }
  }
}

}  // namespace

TEST(bitpacking_test, values_unpack_from_any_bit_and_read_only_their_bytes) {
  ASSERT_NO_FATAL_FAILURE(CheckValuesFromAnyBit<uint8_t>());
  ASSERT_NO_FATAL_FAILURE(CheckValuesFromAnyBit<uint16_t>());
  ASSERT_NO_FATAL_FAILURE(CheckValuesFromAnyBit<uint32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckValuesFromAnyBit<uint64_t>());
}

TEST(bitpacking_test, kernels_unpack_any_number_of_steps) {
  ASSERT_NO_FATAL_FAILURE(CheckWholeSteps<uint8_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWholeSteps<uint16_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWholeSteps<uint32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWholeSteps<uint64_t>());
}

TEST(bitpacking_test, unsigned_values_pack_into_the_reference_bit_stream) {
  ASSERT_NO_FATAL_FAILURE(CheckLayouts<uint8_t>());
  ASSERT_NO_FATAL_FAILURE(CheckLayouts<uint16_t>());
  ASSERT_NO_FATAL_FAILURE(CheckLayouts<uint32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckLayouts<uint64_t>());
}

TEST(bitpacking_test, signed_values_pack_into_the_reference_bit_stream) {
  ASSERT_NO_FATAL_FAILURE(CheckLayouts<int8_t>());
  ASSERT_NO_FATAL_FAILURE(CheckLayouts<int16_t>());
  ASSERT_NO_FATAL_FAILURE(CheckLayouts<int32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckLayouts<int64_t>());
}

TEST(bitpacking_test, signed_values_round_trip_with_sign_extension) {
  ASSERT_NO_FATAL_FAILURE(CheckSignedRoundTrip<int8_t>());
  ASSERT_NO_FATAL_FAILURE(CheckSignedRoundTrip<int16_t>());
  ASSERT_NO_FATAL_FAILURE(CheckSignedRoundTrip<int32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckSignedRoundTrip<int64_t>());
}

TEST(bitpacking_test, a_width_wider_than_the_type_is_an_error) {
  std::vector<uint8_t> values(kGroup);
  std::vector<uint8_t> packed(BitpackingPrimitives::GetRequiredSize(kGroup, 9));
  EXPECT_THROW(BitpackingPrimitives::PackBuffer<uint8_t>(
                 packed.data(), values.data(), kGroup, 9),
               duckdb::InternalException);
  EXPECT_THROW(BitpackingPrimitives::UnPackBuffer<uint8_t>(
                 values.data(), packed.data(), kGroup, 9),
               duckdb::InternalException);
}
