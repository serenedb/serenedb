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
#include <vector>

#include "iresearch/utils/encoding/packed_block.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using namespace irs;

template<typename T>
class PackedBlockTest : public ::testing::Test {};

using Words = ::testing::Types<uint8_t, uint16_t, uint32_t, uint64_t>;
TYPED_TEST_SUITE(PackedBlockTest, Words);

template<typename T>
T MaskOf(unsigned bits) {
  return bits == 0 ? T{0} : static_cast<T>(~uint64_t{0} >> (64 - bits));
}

template<typename T>
std::vector<T> Values(size_t count, unsigned bits, T base,
                      std::mt19937_64& gen) {
  std::vector<T> values(count);
  for (auto& value : values) {
    value = static_cast<T>(base + (static_cast<T>(gen()) & MaskOf<T>(bits)));
  }
  return values;
}

TYPED_TEST(PackedBlockTest, EveryWidthAndCountComesBack) {
  using T = TypeParam;
  std::mt19937_64 gen{1};
  for (unsigned bits = 0; bits <= 8 * sizeof(T); ++bits) {
    for (const size_t count : {size_t{1}, size_t{7}, size_t{64}, size_t{129},
                               size_t{1000}, size_t{1023}, size_t{1024}}) {
      const T base = bits == 8 * sizeof(T) ? T{0} : static_cast<T>(gen());
      const auto values = Values<T>(count, bits, base, gen);
      std::vector<byte_type> packed(bitpack::PackedBytes(count, bits) + 8);
      bitpack::PackBlock<T>(values.data(), count, bits, base, packed.data());
      packed.resize(bitpack::PackedBytes(count, bits));
      const tests::GuardedPart part{packed};
      std::vector<T> read(bitpack::kBlockValues, T{0x5A});
      bitpack::UnpackBlock<T>(part.Data(), count, bits, base, read.data());
      read.resize(count);
      ASSERT_EQ(values, read) << bits << " bits, " << count << " values";
    }
  }
}

TYPED_TEST(PackedBlockTest, RangesOfEveryWidthComeBack) {
  using T = TypeParam;
  std::mt19937_64 gen{3};
  constexpr size_t kRoom = 32 / sizeof(T);
  for (unsigned bits = 0; bits <= 8 * sizeof(T); ++bits) {
    for (const size_t count : {size_t{1}, size_t{129}, size_t{1024}}) {
      const auto values = Values<T>(count, bits, T{0}, gen);
      std::vector<byte_type> packed(bitpack::PackedBytes(count, bits) + 8);
      bitpack::PackBlock<T>(values.data(), count, bits, T{0}, packed.data());
      packed.resize(bitpack::PackedBytes(count, bits));
      const tests::GuardedPart part{packed};
      for (size_t i = 0; i != 40; ++i) {
        const size_t first = gen() % count;
        const size_t some = 1 + gen() % std::min<size_t>(count - first, 200);
        std::vector<T> read(some + kRoom);
        bitpack::UnpackRange<T>(part.Data(), count, bits, first, some,
                                read.data());
        read.resize(some);
        ASSERT_TRUE(
          std::equal(read.begin(), read.end(), values.begin() + first))
          << bits << " bits, " << some << " of " << count << " from " << first;
      }
    }
  }
}

TYPED_TEST(PackedBlockTest, StepsOfEveryWidthComeBack) {
  using T = TypeParam;
  std::mt19937_64 gen{2};
  for (unsigned bits = 0; bits <= 8 * sizeof(T); ++bits) {
    for (const size_t count :
         {size_t{1}, size_t{2}, size_t{65}, size_t{1000}, size_t{1024}}) {
      const auto least = static_cast<T>(gen());
      std::vector<T> values(count);
      values[0] = 0;
      for (size_t i = 1; i != count; ++i) {
        values[i] = static_cast<T>(values[i - 1] + least +
                                   (static_cast<T>(gen()) & MaskOf<T>(bits)));
      }
      std::vector<byte_type> packed(bitpack::PackedBytes(count, bits) + 8);
      bitpack::PackSteps<T>(values.data(), count, bits, least, packed.data());
      packed.resize(bitpack::PackedBytes(count, bits));
      const tests::GuardedPart part{packed};
      const auto first = static_cast<T>(gen());
      std::vector<T> read(bitpack::kBlockValues);
      bitpack::UnpackSteps<T>(part.Data(), count, bits, first, least,
                              read.data());
      for (size_t i = 0; i != count; ++i) {
        ASSERT_EQ(static_cast<T>(first + values[i]), read[i])
          << bits << " bits, value " << i << " of " << count;
      }
    }
  }
}

TYPED_TEST(PackedBlockTest, BothLevelsWriteAndReadTheSameBytes) {
  using T = TypeParam;
  if (bitpack::BestBlockLevel() == bitpack::BlockLevel::Baseline) {
    GTEST_SKIP() << "this CPU has only the baseline kernels";
  }
  const auto& plain = bitpack::BlockKernelsOf<T>(bitpack::BlockLevel::Baseline);
  const auto& wide = bitpack::BlockKernelsOf<T>(bitpack::BlockLevel::Avx512);
  std::mt19937_64 gen{3};
  for (unsigned bits = 0; bits <= 8 * sizeof(T); ++bits) {
    const T base = bits == 8 * sizeof(T) ? T{0} : static_cast<T>(gen());
    const auto values = Values<T>(bitpack::kBlockValues, bits, base, gen);
    const size_t size = bitpack::PackedBytes(bitpack::kBlockValues, bits);
    std::vector<byte_type> a(size + 64, 0x11);
    std::vector<byte_type> b(size + 64, 0x11);
    plain.pack[bits](values.data(), a.data(), base);
    wide.pack[bits](values.data(), b.data(), base);
    ASSERT_EQ(a, b) << bits << " bits";
    std::vector<T> read_a(bitpack::kBlockValues);
    std::vector<T> read_b(bitpack::kBlockValues);
    plain.unpack[bits](a.data(), read_a.data(), base);
    wide.unpack[bits](a.data(), read_b.data(), base);
    ASSERT_EQ(values, read_a) << bits << " bits";
    ASSERT_EQ(values, read_b) << bits << " bits";
  }
}

TYPED_TEST(PackedBlockTest, ASingleValueIsReadWithoutItsBlock) {
  using T = TypeParam;
  std::mt19937_64 gen{4};
  for (unsigned bits = 0; bits <= 8 * sizeof(T); ++bits) {
    const auto values = Values<T>(bitpack::kBlockValues, bits, T{0}, gen);
    std::vector<byte_type> packed(
      bitpack::PackedBytes(bitpack::kBlockValues, bits) + 8);
    bitpack::PackBlock<T>(values.data(), values.size(), bits, T{0},
                          packed.data());
    packed.resize(packed.size() - 8);
    const tests::GuardedPart part{packed};
    for (size_t i = 0; i != values.size(); ++i) {
      ASSERT_EQ(values[i], bitpack::LaneValue<T>(part.Data(), bits, i))
        << bits << " bits, value " << i;
    }
  }
}

}  // namespace
