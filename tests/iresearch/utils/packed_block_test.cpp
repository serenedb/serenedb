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

#include <array>
#include <cstdint>
#include <cstring>
#include <iresearch/utils/packed_block.hpp>
#include <random>
#include <span>
#include <vector>

#include "gtest/gtest.h"
#include "guarded_memory.hpp"

namespace {

namespace bitpack = irs::bitpack;

using bitpack::kBlockLanes;
using bitpack::kBlockRows;
using bitpack::kBlockValues;

constexpr uint8_t kUntouched = 0xC3;

template<typename T = uint8_t>
T* LastUntouched(tests::GuardedMemory& memory, size_t count) {
  std::memset(memory.First(), kUntouched, memory.Last(0) - memory.First());
  return memory.Last<T>(count);
}

bool UntouchedBefore(tests::GuardedMemory& memory, const void* at) {
  return absl::c_all_of(
    std::span{memory.First<const uint8_t>(), static_cast<const uint8_t*>(at)},
    [](uint8_t byte) { return byte == kUntouched; });
}

uint64_t StreamBits(const uint8_t* packed, unsigned bits, size_t index) {
  uint64_t value = 0;
  for (unsigned b = 0; b != bits; ++b) {
    const size_t bit = index * bits + b;
    value |= uint64_t{packed[bit / 8] >> (bit % 8) & 1U} << b;
  }
  return value;
}

template<typename T>
uint64_t LaneBits(const uint8_t* packed, unsigned bits, size_t lane,
                  size_t row) {
  constexpr size_t kWordBits = 8 * sizeof(T);
  uint64_t value = 0;
  for (unsigned b = 0; b != bits; ++b) {
    const size_t bit = row * bits + b;
    const size_t byte = bit / kWordBits * (kBlockValues / 8) +
                        lane * sizeof(T) + bit % kWordBits / 8;
    value |= uint64_t{packed[byte] >> (bit % 8) & 1U} << b;
  }
  return value;
}

std::vector<size_t> Lengths() {
  std::vector<size_t> lengths;
  for (size_t values = 1; values != 70; ++values) {
    lengths.push_back(values);
  }
  lengths.insert(lengths.end(), {255, 256, 999, 1023, kBlockValues});
  return lengths;
}

template<typename T, typename Check>
void ForEachBlock(Check&& check) {
  std::mt19937_64 rng{sizeof(T)};
  for (unsigned bits = 0; bits <= kBlockRows<T>; ++bits) {
    const uint64_t mask = bits == 0 ? 0 : ~uint64_t{0} >> (64 - bits);
    for (const size_t values : Lengths()) {
      SCOPED_TRACE(testing::Message() << 8 * sizeof(T) << "-bit values, width "
                                      << bits << ", " << values << " values");
      check(rng, bits, mask, values);
      if (testing::Test::HasFatalFailure()) {
        return;
      }
    }
  }
}

template<typename Check>
void ForEachType(Check&& check) {
  check.template operator()<uint8_t>();
  check.template operator()<uint16_t>();
  check.template operator()<uint32_t>();
  check.template operator()<uint64_t>();
}

TEST(PackedBlockTest, ValuesLieInTheirLanesOrInOneStream) {
  ForEachType([]<typename T>() {
    tests::GuardedMemory input{sizeof(T) * kBlockValues};
    tests::GuardedMemory packed{sizeof(T) * kBlockValues};
    tests::GuardedMemory output{sizeof(T) * kBlockValues};
    ForEachBlock<T>([&](auto& rng, unsigned bits, uint64_t mask, size_t count) {
      const auto base = static_cast<T>(rng());
      auto* values = input.Last<T>(count);
      for (size_t i = 0; i != count; ++i) {
        values[i] = static_cast<T>(base + static_cast<T>(rng() & mask));
      }
      auto* bytes = LastUntouched(packed, bitpack::PackedBytes(count, bits));
      bitpack::PackBlock<T>(values, count, bits, base, bytes);
      ASSERT_TRUE(UntouchedBefore(packed, bytes));
      for (size_t i = 0; i != count; ++i) {
        const auto stored =
          count == kBlockValues
            ? LaneBits<T>(bytes, bits, i % kBlockLanes<T>, i / kBlockLanes<T>)
            : StreamBits(bytes, bits, i);
        ASSERT_EQ(static_cast<T>(base + static_cast<T>(stored)), values[i])
          << i;
      }
      auto* unpacked = LastUntouched<T>(output, count);
      bitpack::UnpackBlock<T>(bytes, count, bits, base, unpacked);
      ASSERT_TRUE(UntouchedBefore(output, unpacked));
      ASSERT_EQ(std::memcmp(unpacked, values, count * sizeof(T)), 0);
    });
  });
}

TEST(PackedBlockTest, OneValueReadsOnlyBytesBeforeTheEnd) {
  ForEachType([]<typename T>() {
    tests::GuardedMemory packed{sizeof(T) * kBlockValues +
                                bitpack::kValueReach};
    std::vector<T> values;
    ForEachBlock<T>([&](auto& rng, unsigned bits, uint64_t mask, size_t count) {
      values.resize(count);
      for (auto& value : values) {
        value = static_cast<T>(rng() & mask);
      }
      auto* bytes = packed.Last(bitpack::PackedBytes(count, bits));
      bitpack::PackBlock<T>(values.data(), count, bits, 0, bytes);
      for (size_t i = 0; i != count; ++i) {
        ASSERT_EQ(bitpack::BlockValue<T>(bytes, count, bits, i), values[i])
          << i;
      }
    });
  });
}

TEST(PackedBlockTest, StepsOfNeighboursShareALane) {
  ForEachType([]<typename T>() {
    tests::GuardedMemory packed{sizeof(T) * kBlockValues};
    tests::GuardedMemory output{sizeof(T) * kBlockValues};
    std::vector<T> values;
    ForEachBlock<T>([&](auto& rng, unsigned bits, uint64_t mask, size_t count) {
      const auto first = static_cast<T>(rng());
      const auto least = static_cast<T>(bits % 2 == 0 ? rng() : T{3} - T{5});
      values.resize(count);
      values[0] = first;
      for (size_t i = 1; i != count; ++i) {
        values[i] =
          static_cast<T>(values[i - 1] + least + static_cast<T>(rng() & mask));
      }
      auto* bytes = LastUntouched(packed, bitpack::PackedBytes(count, bits));
      bitpack::PackSteps<T>(values.data(), count, bits, least, bytes);
      ASSERT_TRUE(UntouchedBefore(packed, bytes));
      for (size_t i = 0; i != count && bits != 0; ++i) {
        const auto step =
          i == 0 ? T{0} : static_cast<T>(values[i] - values[i - 1] - least);
        const auto stored =
          count == kBlockValues
            ? LaneBits<T>(bytes, bits, i / kBlockRows<T>, i % kBlockRows<T>)
            : StreamBits(bytes, bits, i);
        ASSERT_EQ(static_cast<T>(stored), step) << i;
      }
      auto* unpacked = LastUntouched<T>(output, count);
      bitpack::UnpackSteps<T>(bytes, count, bits, first, least, unpacked);
      ASSERT_TRUE(UntouchedBefore(output, unpacked));
      ASSERT_EQ(std::memcmp(unpacked, values.data(), count * sizeof(T)), 0);
      if (count != kBlockValues) {
        return;
      }
      bitpack::StepLanes<T> lanes;
      bitpack::SumSteps(bytes, bits, first, least, lanes);
      for (size_t i = 0; i != count; ++i) {
        ASSERT_EQ(bitpack::StepValue(lanes, i), values[i]) << i;
      }
    });
  });
}

TEST(PackedBlockTest, BlocksUseTheBestKernelsOfTheCpu) {
  ForEachType([]<typename T>() {
    EXPECT_EQ(&bitpack::kBestBlockKernels<T>,
              &bitpack::BlockKernelsOf<T>(bitpack::BestBlockLevel()));
  });
}

TEST(PackedBlockTest, EveryInstructionSetReadsAndWritesTheSameBytes) {
  for (const auto level :
       {bitpack::BlockLevel::Baseline, bitpack::BlockLevel::Avx512}) {
    if (level > bitpack::BestBlockLevel()) {
      continue;
    }
    SCOPED_TRACE(level == bitpack::BlockLevel::Avx512 ? "avx512" : "baseline");
    ForEachType([&]<typename T>() {
      const auto& kernels = bitpack::BlockKernelsOf<T>(level);
      std::mt19937_64 rng{sizeof(T)};
      std::array<T, kBlockValues> values;
      std::array<T, kBlockValues> sums;
      std::array<T, kBlockLanes<T>> starts;
      tests::GuardedMemory packed{sizeof(T) * kBlockValues};
      tests::GuardedMemory output{sizeof(T) * kBlockValues};
      for (unsigned bits = 0; bits <= kBlockRows<T>; ++bits) {
        SCOPED_TRACE(testing::Message()
                     << 8 * sizeof(T) << "-bit values, width " << bits);
        const uint64_t mask = bits == 0 ? 0 : ~uint64_t{0} >> (64 - bits);
        const auto base = static_cast<T>(rng());
        for (auto& value : values) {
          value = static_cast<T>(base + static_cast<T>(rng() & mask));
        }
        auto* bytes = packed.Last(bitpack::PackedBytes(kBlockValues, bits));
        kernels.pack[bits](values.data(), bytes, base);
        for (size_t i = 0; i != kBlockValues; ++i) {
          const auto stored =
            LaneBits<T>(bytes, bits, i % kBlockLanes<T>, i / kBlockLanes<T>);
          ASSERT_EQ(static_cast<T>(base + static_cast<T>(stored)), values[i])
            << i;
        }
        auto* unpacked = output.Last<T>(kBlockValues);
        kernels.unpack[bits](bytes, unpacked, base);
        ASSERT_EQ(std::memcmp(unpacked, values.data(), sizeof(values)), 0);

        const auto least = static_cast<T>(rng());
        kernels.sum[bits](bytes, sums.data(), least, base, starts.data());
        kernels.order(sums.data(), starts.data(), unpacked);
        auto sum = static_cast<T>(base - least);
        for (size_t i = 0; i != kBlockValues; ++i) {
          const auto step =
            LaneBits<T>(bytes, bits, i / kBlockRows<T>, i % kBlockRows<T>);
          sum = static_cast<T>(sum + static_cast<T>(step) + least);
          ASSERT_EQ(unpacked[i], sum) << i;
        }
      }
    });
  }
}

}  // namespace
