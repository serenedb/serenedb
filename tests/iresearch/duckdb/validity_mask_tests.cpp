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
#include <bit>
#include <iresearch/common/swar.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/validity_mask.hpp>
#include <iresearch/common/types/validity_range.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/function/table/arrow.hpp>
#include <iresearch/main/connection.hpp>
#include <memory>
#include <random>
#include <vector>

#include "guarded_memory.hpp"
#include "tests_shared.hpp"

namespace {

constexpr duckdb::idx_t kBits = 4 * duckdb::ValidityMask::BITS_PER_VALUE;
constexpr duckdb::idx_t kOffsets = 2 * duckdb::ValidityMask::BITS_PER_VALUE + 2;
constexpr duckdb::idx_t kCounts[] = {0,  1,  2,  3,  7,  8,   31, 32,
                                     33, 63, 64, 65, 66, 100, 126};

std::vector<bool> Snapshot(const duckdb::ValidityMask& mask) {
  std::vector<bool> bits(kBits);
  for (duckdb::idx_t i = 0; i < kBits; ++i) {
    bits[i] = mask.RowIsValid(i);
  }
  return bits;
}

void Randomize(duckdb::ValidityMask& mask, std::mt19937& rng) {
  mask.Initialize(kBits);
  for (duckdb::idx_t i = 0; i < kBits; ++i) {
    if (rng() & 1) {
      mask.SetInvalid(i);
    }
  }
}

int64_t FirstMismatch(const duckdb::ValidityMask& after,
                      const std::vector<bool>& before,
                      const std::vector<bool>& source,
                      duckdb::idx_t target_offset, duckdb::idx_t source_offset,
                      duckdb::idx_t count) {
  for (duckdb::idx_t i = 0; i < kBits; ++i) {
    const bool in_window = i >= target_offset && i < target_offset + count;
    const bool expected =
      in_window ? source[source_offset + i - target_offset] : before[i];
    if (after.RowIsValid(i) != expected) {
      return static_cast<int64_t>(i);
    }
  }
  return -1;
}

enum class SelectionOrder : uint8_t {
  Random,
  Reversed,
  Repeated,
};

void CheckSelectedCopy(std::mt19937_64& rng, bool source_allocated,
                       bool target_allocated, uint64_t nulls_per_eight,
                       duckdb::idx_t source_offset, duckdb::idx_t target_offset,
                       duckdb::idx_t count, SelectionOrder order) {
  constexpr auto kRows = 5 * duckdb::ValidityMask::BITS_PER_VALUE + 9;
  const auto make_mask = [&](bool allocated, uint64_t nulls) {
    duckdb::ValidityMask mask{kRows};
    if (allocated) {
      mask.Initialize(kRows);
      for (duckdb::idx_t row = 0; row < kRows; ++row) {
        if (rng() % 8 < nulls) {
          mask.SetInvalid(row);
        }
      }
    }
    return mask;
  };
  const auto source = make_mask(source_allocated, nulls_per_eight);
  auto target = make_mask(target_allocated, 3);
  duckdb::ValidityMask expected{target, kRows};
  duckdb::SelectionVector selected{kRows};
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    const auto index = order == SelectionOrder::Random     ? rng() % kRows
                       : order == SelectionOrder::Reversed ? kRows - 1 - i
                                                           : i / 3 * 3;
    selected.set_index(i, index);
  }
  for (duckdb::idx_t i = 0; i < count; ++i) {
    expected.Set(target_offset + i,
                 source.RowIsValid(selected.get_index(source_offset + i)));
  }
  target.CopySel(source, selected, source_offset, target_offset, count);
  ASSERT_EQ(target.IsMaskSet(), expected.IsMaskSet());
  for (duckdb::idx_t row = 0; row < kRows; ++row) {
    ASSERT_EQ(target.RowIsValid(row), expected.RowIsValid(row))
      << "source_offset=" << source_offset << " target_offset=" << target_offset
      << " count=" << count << " row=" << row;
  }
}

}  // namespace

TEST(validity_mask_test, flags_follow_byte_order_in_memory) {
  for (uint32_t flags = 0; flags < 256; ++flags) {
    std::array<uint8_t, 8> bytes;
    for (size_t i = 0; i < bytes.size(); ++i) {
      bytes[i] = flags & (1u << i) ? 0x80 : 0;
    }
    const auto mask = std::bit_cast<uint64_t>(bytes);
    EXPECT_EQ(duckdb::SwarWord::FirstFlagged(mask),
              std::countr_zero(static_cast<uint8_t>(flags)));
    EXPECT_EQ(duckdb::SwarWord::PackFlags(mask), flags);
  }
}

TEST(validity_mask_test, arrow_slice_reads_only_its_bitmap_bytes) {
  tests::GuardedMemory memory{kBits / 8};
  auto* bytes = memory.Last<uint8_t>(kBits / 8);
  for (size_t i = 0; i < kBits / 8; ++i) {
    bytes[i] = static_cast<uint8_t>(0x35 + 73 * i);
  }
  duckdb::Vector vector{duckdb::LogicalType::INTEGER, kBits};
  for (int64_t offset = 0; offset < 16; ++offset) {
    for (const auto count : kCounts) {
      const auto* bitmap = memory.Last<uint8_t>((offset + count + 7) / 8);
      const void* buffers[] = {bitmap, nullptr};
      ArrowArray array{
        .length = static_cast<int64_t>(count),
        .null_count = -1,
        .offset = offset,
        .n_buffers = 2,
        .buffers = buffers,
      };
      duckdb::ArrowToDuckDBConversion::SetValidityMask(vector, array, 0, count,
                                                       0, -1);
      const auto& mask = duckdb::FlatVector::Validity(vector);
      for (size_t i = 0; i < count; ++i) {
        const auto bit = offset + i;
        const bool valid = bitmap[bit / 8] & (1u << (bit % 8));
        ASSERT_EQ(mask.RowIsValid(i), valid)
          << "offset=" << offset << " count=" << count << " row=" << i;
      }
    }
  }
}

TEST(validity_mask_test, arrow_dictionary_with_unknown_null_count) {
  duckdb::Connection connection;
  duckdb::ArrowArrayScanState state{*connection.context};
  state.owned_data = std::make_shared<duckdb::ArrowArrayWrapper>();
  const int32_t values[] = {10, 20, 30};
  const void* dictionary_buffers[] = {nullptr, values};
  ArrowArray dictionary{
    .length = 3,
    .n_buffers = 2,
    .buffers = dictionary_buffers,
  };
  const uint8_t validity = 0b1101;
  const int32_t indices[] = {0, 1, 2, 1};
  const void* buffers[] = {&validity, indices};
  ArrowArray array{
    .length = 4,
    .null_count = -1,
    .n_buffers = 2,
    .buffers = buffers,
    .dictionary = &dictionary,
  };
  duckdb::ArrowType type{duckdb::LogicalType::INTEGER};
  type.SetDictionary(
    std::make_unique<duckdb::ArrowType>(duckdb::LogicalType::INTEGER));
  duckdb::Vector vector{duckdb::LogicalType::INTEGER};
  duckdb::ArrowToDuckDBConversion::ColumnArrowToDuckDBDictionary(
    vector, array, 0, state, array.length, type);
  EXPECT_EQ(vector.GetValue(0).GetValue<int32_t>(), 10);
  EXPECT_TRUE(vector.GetValue(1).IsNull());
  EXPECT_EQ(vector.GetValue(2).GetValue<int32_t>(), 30);
  EXPECT_EQ(vector.GetValue(3).GetValue<int32_t>(), 20);
}

TEST(validity_mask_test, slice_in_place_matches_bitwise_copy) {
  std::mt19937 rng(42);
  for (int source_has_mask = 0; source_has_mask < 2; ++source_has_mask) {
    for (int target_has_mask = 0; target_has_mask < 2; ++target_has_mask) {
      for (duckdb::idx_t source_offset = 0; source_offset < kOffsets;
           ++source_offset) {
        for (duckdb::idx_t target_offset = 0; target_offset < kOffsets;
             ++target_offset) {
          for (const auto count : kCounts) {
            ASSERT_LE(source_offset + count, kBits);
            ASSERT_LE(target_offset + count, kBits);
            duckdb::ValidityMask source(kBits);
            if (source_has_mask) {
              Randomize(source, rng);
            }
            duckdb::ValidityMask target(kBits);
            if (target_has_mask) {
              Randomize(target, rng);
            }
            const auto source_bits = Snapshot(source);
            const auto before = Snapshot(target);
            target.SliceInPlace(source, target_offset, source_offset, count);
            const auto mismatch = FirstMismatch(
              target, before, source_bits, target_offset, source_offset, count);
            ASSERT_EQ(-1, mismatch)
              << "source_has_mask=" << source_has_mask
              << " target_has_mask=" << target_has_mask
              << " source_offset=" << source_offset
              << " target_offset=" << target_offset << " count=" << count;
          }
        }
      }
    }
  }
}

TEST(validity_mask_test, copy_sel_without_selection_takes_word_path) {
  std::mt19937 rng(7);
  for (duckdb::idx_t source_offset = 0; source_offset < 70;
       source_offset += 3) {
    for (duckdb::idx_t target_offset = 0; target_offset < 70;
         target_offset += 5) {
      for (const auto count : kCounts) {
        duckdb::ValidityMask source(kBits);
        Randomize(source, rng);
        duckdb::ValidityMask target(kBits);
        Randomize(target, rng);
        const auto source_bits = Snapshot(source);
        const auto before = Snapshot(target);
        target.CopySel(source,
                       *duckdb::FlatVector::IncrementalSelectionVector(),
                       source_offset, target_offset, count);
        const auto mismatch = FirstMismatch(
          target, before, source_bits, target_offset, source_offset, count);
        ASSERT_EQ(-1, mismatch)
          << "source_offset=" << source_offset
          << " target_offset=" << target_offset << " count=" << count;
      }
    }
  }
}

TEST(validity_mask_test, copy_sel_matches_selected_rows_and_mask_allocation) {
  std::mt19937_64 rng{42};
  for (const bool source_allocated : {false, true}) {
    for (const bool target_allocated : {false, true}) {
      for (const uint64_t nulls : {0, 1, 4, 8}) {
        for (const duckdb::idx_t source_offset : {0, 5, 64}) {
          for (const duckdb::idx_t target_offset : {0, 1, 63, 64, 70}) {
            for (const duckdb::idx_t count : {0, 1, 63, 64, 65, 200}) {
              for (const auto order :
                   {SelectionOrder::Random, SelectionOrder::Reversed,
                    SelectionOrder::Repeated}) {
                CheckSelectedCopy(rng, source_allocated, target_allocated,
                                  nulls, source_offset, target_offset, count,
                                  order);
              }
            }
          }
        }
      }
    }
  }
}

TEST(validity_mask_test, counts_every_prefix_and_range) {
  constexpr auto kWord = duckdb::ValidityMask::BITS_PER_VALUE;
  constexpr auto kRows = 3 * kWord + 17;
  const duckdb::ValidityMask unallocated{kRows};
  EXPECT_EQ(unallocated.CountValid(kRows), kRows);
  EXPECT_EQ(duckdb::CountValid(unallocated, 5, kRows), kRows - 5);

  // Both APIs must agree on the same masks, including partial words.
  const auto check = [](bool (*invalid)(duckdb::idx_t)) {
    duckdb::ValidityMask mask{kRows};
    mask.Initialize(kRows);
    std::array<duckdb::idx_t, kRows + 1> prefix;
    prefix[0] = 0;
    for (duckdb::idx_t row = 0; row < kRows; ++row) {
      const bool valid = !invalid(row);
      mask.Set(row, valid);
      prefix[row + 1] = prefix[row] + valid;
    }
    for (duckdb::idx_t to = 0; to <= kRows; ++to) {
      ASSERT_EQ(mask.CountValid(to), prefix[to]);
      ASSERT_EQ(mask.CheckAllValid(to), prefix[to] == to);
      ASSERT_EQ(mask.CheckAllInvalid(to), prefix[to] == 0);
      for (duckdb::idx_t from = 0; from <= to; ++from) {
        ASSERT_EQ(duckdb::CountValid(mask, from, to), prefix[to] - prefix[from])
          << "from=" << from << " to=" << to;
        ASSERT_EQ(mask.CheckAllValid(to, from),
                  prefix[to] - prefix[from] == to - from)
          << "from=" << from << " to=" << to;
      }
    }
  };
  check([](duckdb::idx_t) { return false; });
  check([](duckdb::idx_t) { return true; });
  check([](duckdb::idx_t row) { return row % 7 == 3; });
  check([](duckdb::idx_t row) { return row % 7 != 3; });
  check([](duckdb::idx_t row) { return row < kWord; });
  check([](duckdb::idx_t row) { return row / kWord == 1; });
  check([](duckdb::idx_t row) { return row + 1 == kRows; });
  check([](duckdb::idx_t row) { return row % kWord == kWord - 1; });
  check([](duckdb::idx_t row) { return row == 0 || row % kWord == kWord - 1; });
}

TEST(validity_mask_test, all_valid_slice_spans_more_than_one_vector) {
  constexpr duckdb::idx_t kTotal = STANDARD_VECTOR_SIZE * 3;
  constexpr duckdb::idx_t kOffset = 100;
  constexpr auto kCount = kTotal - kOffset;
  duckdb::Vector source{duckdb::LogicalType::INTEGER, kTotal};
  auto* data = duckdb::FlatVector::GetDataMutable<int32_t>(source);
  for (duckdb::idx_t i = 0; i < kTotal; ++i) {
    data[i] = static_cast<int32_t>(i);
  }
  duckdb::FlatVector::SetSize(source, kTotal);

  duckdb::Vector slice{source, kOffset, kTotal};
  const auto& validity = duckdb::FlatVector::Validity(slice);
  ASSERT_GE(validity.Capacity(), kCount);
  ASSERT_TRUE(validity.RowIsValid(kCount - 1));
  duckdb::FlatVector::SetNull(slice, kCount - 1, true);
  EXPECT_FALSE(validity.RowIsValid(kCount - 1));
  EXPECT_TRUE(validity.RowIsValid(kCount - 2));
  EXPECT_EQ(duckdb::FlatVector::GetData<int32_t>(slice)[kCount - 2],
            static_cast<int32_t>(kTotal - 2));
}
