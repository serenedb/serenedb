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
#include <bit>
#include <memory>
#include <random>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/size.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/bits/swar.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/guarded_memory.hpp"
#include "tests/iresearch/tests_shared.hpp"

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

constexpr uint64_t kOneNull = 9;

duckdb::ValidityMask DrawMask(std::mt19937_64& rng, duckdb::idx_t rows,
                              uint64_t nulls_per_eight) {
  duckdb::ValidityMask mask{rows};
  mask.Initialize(rows);
  if (nulls_per_eight == kOneNull) {
    mask.SetInvalid(rng() % rows);
    return mask;
  }
  for (duckdb::idx_t row = 0; row < rows; ++row) {
    if (rng() % 8 < nulls_per_eight) {
      mask.SetInvalid(row);
    }
  }
  return mask;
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
    return allocated ? DrawMask(rng, kRows, nulls)
                     : duckdb::ValidityMask{kRows};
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
      for (const uint64_t nulls :
           {uint64_t{0}, kOneNull, uint64_t{1}, uint64_t{4}, uint64_t{8}}) {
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

TEST(validity_mask_test, selects_the_valid_rows) {
  constexpr duckdb::idx_t kRows = STANDARD_VECTOR_SIZE;
  std::mt19937_64 rng{42};
  const auto draw_rows = [&] {
    std::vector<duckdb::sel_t> rows(kRows);
    absl::c_generate(rows, [&] { return rng() % kRows; });
    return rows;
  };
  auto selected = draw_rows();
  const auto listed = draw_rows();
  const std::array selections{
    duckdb::SelectionVector{},
    duckdb::SelectionVector{selected.data(), kRows},
  };
  const std::array<const duckdb::sel_t*, 2> lists{nullptr, listed.data()};
  for (const uint64_t nulls :
       {uint64_t{0}, kOneNull, uint64_t{1}, uint64_t{4}, uint64_t{8}}) {
    for (const auto& mask :
         {DrawMask(rng, kRows, nulls), duckdb::ValidityMask{kRows}}) {
      for (const auto& selection : selections) {
        for (const auto* const rows : lists) {
          for (const duckdb::idx_t begin : {0, 5, 64}) {
            for (const duckdb::idx_t count : {0, 1, 63, 64, 65, 1984}) {
              std::vector<duckdb::sel_t> expected;
              for (auto row = begin; row != begin + count; ++row) {
                const auto at = selection.get_index(rows ? rows[row] : row);
                if (mask.RowIsValid(at)) {
                  expected.push_back(at);
                }
              }
              std::vector<duckdb::sel_t> valid(kRows);
              valid.resize(
                mask.SelectValid(rows, selection, begin, count, valid.data()));
              ASSERT_EQ(expected, valid)
                << "nulls=" << nulls << " begin=" << begin
                << " count=" << count;
            }
          }
        }
      }
    }
  }
}

TEST(validity_mask_test, combines_the_nulls_of_every_vector_type) {
  constexpr auto kRows = 3 * duckdb::ValidityMask::BITS_PER_VALUE + 17;
  std::mt19937_64 rng{42};
  const auto make_vector = [&](uint64_t nulls_per_eight) {
    duckdb::Vector vector{duckdb::LogicalType::INTEGER, kRows};
    duckdb::FlatVector::SetSize(vector, kRows);
    for (duckdb::idx_t row = 0; row < kRows; ++row) {
      if (rng() % 8 < nulls_per_eight) {
        duckdb::FlatVector::SetNull(vector, row, true);
      }
    }
    return vector;
  };
  duckdb::SelectionVector selected{kRows};
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    selected.set_index(i, rng() % kRows);
  }

  std::vector<duckdb::Vector> others;
  for (const uint64_t nulls : {0, 3, 8}) {
    others.push_back(make_vector(nulls));
    others.emplace_back(make_vector(nulls), selected, kRows);
  }
  const duckdb::count_t rows{kRows};
  others.emplace_back(duckdb::Value::INTEGER(1), rows);
  others.emplace_back(duckdb::Value{duckdb::LogicalType::INTEGER}, rows);

  for (const auto& other : others) {
    const auto other_validity = other.Validity();
    for (const uint64_t nulls : {0, 3, 8}) {
      const auto vector = make_vector(nulls);
      const auto& validity = duckdb::FlatVector::Validity(vector);
      duckdb::ValidityMask combined{validity, kRows};
      combined.Combine(other, kRows);
      for (duckdb::idx_t row = 0; row < kRows; ++row) {
        ASSERT_EQ(combined.RowIsValid(row),
                  validity.RowIsValid(row) && other_validity.IsValid(row))
          << "other=" << &other - others.data() << " nulls=" << nulls
          << " row=" << row;
      }
    }
  }
}

TEST(validity_mask_test, counts_every_prefix_and_range) {
  constexpr auto kWord = duckdb::ValidityMask::BITS_PER_VALUE;
  constexpr auto kRows = 3 * kWord + 17;
  const duckdb::ValidityMask unallocated{kRows};
  EXPECT_EQ(unallocated.CountValid(kRows), kRows);
  EXPECT_EQ(unallocated.CountValid(5, kRows), kRows - 5);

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
        ASSERT_EQ(mask.CountValid(from, to), prefix[to] - prefix[from])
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

TEST(validity_mask_test, invalid_range_leaves_the_rest) {
  std::mt19937 rng(3);
  for (const bool allocated : {false, true}) {
    for (duckdb::idx_t from = 0; from <= kOffsets; ++from) {
      for (const auto count : kCounts) {
        duckdb::ValidityMask mask(kBits);
        if (allocated) {
          Randomize(mask, rng);
        }
        auto expected = Snapshot(mask);
        std::fill_n(expected.begin() + from, count, false);
        mask.SetInvalidRange(from, from + count);
        ASSERT_EQ(Snapshot(mask), expected) << from << " " << count;
        ASSERT_EQ(mask.IsMaskSet(), allocated || count != 0);
      }
    }
  }
}

TEST(validity_mask_test, intersection_does_not_share_words) {
  std::mt19937 rng(5);
  for (const bool allocated : {false, true}) {
    for (const auto count : kCounts) {
      duckdb::ValidityMask other(kBits);
      Randomize(other, rng);
      duckdb::ValidityMask mask(kBits);
      if (allocated) {
        Randomize(mask, rng);
      }
      const auto others = Snapshot(other);
      auto expected = Snapshot(mask);
      for (duckdb::idx_t row = 0; row < count; ++row) {
        expected[row] = expected[row] && others[row];
      }
      mask.IntersectWith(other, count);
      ASSERT_EQ(Snapshot(mask), expected) << count;
      mask.SetInvalidRange(0, kBits);
      ASSERT_EQ(Snapshot(other), others);
    }
  }
  duckdb::ValidityMask mask(kBits);
  mask.IntersectWith(duckdb::ValidityMask(kBits), kBits);
  EXPECT_FALSE(mask.IsMaskSet());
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
