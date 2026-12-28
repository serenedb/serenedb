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

#include <absl/numeric/int128.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/bignum.hpp>
#include <iresearch/common/types/bignum.hpp>
#include <iresearch/common/types/string_heap.hpp>
#include <iresearch/storage/arena_allocator.hpp>
#include <vector>

namespace {

using duckdb::BignumIntermediate;

BignumIntermediate Number(duckdb::ArenaAllocator& arena, absl::int128 value,
                          uint32_t spare_bytes) {
  const absl::uint128 absolute{value < 0 ? -value : value};
  uint32_t bytes = 1;
  while ((absolute >> (8 * bytes)) != 0) {
    ++bytes;
  }
  BignumIntermediate number;
  number.is_negative = value < 0;
  number.size = bytes + spare_bytes;
  number.data = arena.Allocate(number.size);
  for (uint32_t i = 0; i != number.size; ++i) {
    const auto byte =
      i < bytes ? static_cast<uint8_t>(absl::Uint128Low64(absolute >> (8 * i)))
                : uint8_t{0};
    number.data[number.size - 1 - i] =
      number.is_negative ? static_cast<uint8_t>(~byte) : byte;
  }
  return number;
}

absl::int128 ValueOf(const BignumIntermediate& number) {
  absl::int128 absolute = 0;
  for (uint32_t i = 0; i != number.size; ++i) {
    absolute = absolute * 256 + number.GetAbsoluteByte(i);
  }
  return number.is_negative ? -absolute : absolute;
}

TEST(BignumTest, SumsKeepTheirCarryWhateverRoomTheirNumbersHave) {
  std::vector<absl::int128> values{0, 1, 2};
  for (int bytes = 1; bytes <= 9; ++bytes) {
    for (const int bits : {8 * bytes - 1, 8 * bytes}) {
      const auto power = absl::int128{1} << bits;
      values.insert(values.end(), {power - 2, power - 1, power, power + 1});
    }
  }
  const auto positive = values.size();
  for (size_t i = 0; i != positive; ++i) {
    values.push_back(-values[i]);
  }
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  duckdb::StringHeap heap;
  for (const uint32_t spare : {0, 1, 8}) {
    for (const uint32_t other_spare : {0, 1, 8}) {
      for (const auto& value : values) {
        for (const auto& other : values) {
          const auto added = Number(arena, other, other_spare);
          auto sum = Number(arena, value, spare);
          const duckdb::bignum_t both{
            BignumIntermediate::Add(heap, sum, added)};
          sum.AddInPlace(arena, added);
          ASSERT_EQ(value + other, ValueOf(sum))
            << value << " + " << other << ", " << spare << " and "
            << other_spare << " spare bytes";
          ASSERT_EQ(value + other, ValueOf(BignumIntermediate{both}));
        }
      }
      arena.Reset();
      heap.Destroy();
    }
  }
}

}  // namespace
