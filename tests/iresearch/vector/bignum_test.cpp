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
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <numeric>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "iresearch/vector/bignum.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/wide_number.hpp"

namespace tests {
namespace {

namespace bignum = duckdb::bignum;

using duckdb::ArenaAllocator;
using duckdb::sel_t;

enum class Order : uint8_t {
  InOrder,
  Selected,
  Decoded,
};

uint32_t BitsOf(const Wide& number) {
  const auto magnitude = MagnitudeOf(number);
  for (auto i = magnitude.size(); i != 0; --i) {
    if (magnitude[i - 1] != 0) {
      return 64 * i - std::countl_zero(magnitude[i - 1]);
    }
  }
  return 0;
}

Wide LowBits(Wide number, uint32_t bits) {
  for (uint32_t i = 0; i != number.size(); ++i) {
    const auto kept = std::max(bits, 64 * i) - 64 * i;
    number[i] &= kept < 64 ? (uint64_t{1} << kept) - 1 : ~uint64_t{0};
  }
  return number;
}

Wide NumberOf(const bignum::Operand& operand, size_t row) {
  const auto columns = operand.Words();
  const auto sign = uint64_t{0} - (columns.back()[row] >> 63);
  Wide magnitude{};
  for (size_t i = 0; i != columns.size(); ++i) {
    magnitude[i] = columns[i][row] ^ sign;
  }
  return sign != 0 ? Negated(magnitude) : magnitude;
}

class Side {
 public:
  Side(ArenaAllocator& arena, std::vector<Wide> numbers,
       std::vector<sel_t> rows, Order order)
    : _numbers{std::move(numbers)},
      _rows{std::move(rows)},
      _validity{_numbers.size()},
      _order{order} {
    for (const auto& number : _numbers) {
      _values.push_back(Stored(arena, number));
    }
  }

  void SetNull(size_t index) { _validity.SetInvalid(index); }

  size_t Size() const { return _rows.size(); }
  const Wide& operator[](size_t row) const { return _numbers[_rows[row]]; }

  void Load(bignum::Operand& operand) const {
    if (_order == Order::Decoded) {
      bignum::Numbers numbers;
      numbers.Decode(_values, _validity);
      operand.Load(numbers, _rows);
    } else {
      operand.Load(_values.data(), Rows(), Begin(), Size());
    }
    for (size_t row = 0; row != Size(); ++row) {
      const auto& number = (*this)[row];
      const auto bits = BitsOf(number);
      if (!_validity.RowIsValid(_rows[row]) || bits > bignum::kRunBits) {
        ASSERT_TRUE(operand.IsLeftOut(row));
      } else if (bits < 256) {
        ASSERT_FALSE(operand.IsLeftOut(row));
      }
      if (operand.IsLeftOut(row)) {
        ASSERT_TRUE(operand.HasLong() || !_validity.RowIsValid(_rows[row]));
      } else {
        ASSERT_EQ(number, NumberOf(operand, row));
        ASSERT_EQ(number == Wide{}, operand.IsZero(row));
        ASSERT_LE(bits, operand.Bits());
      }
    }
  }

  void Sum(ArenaAllocator& arena, bignum::Sum& sum) const {
    if (_order == Order::Decoded) {
      bignum::Addends addends;
      addends.Decode(_values, _validity);
      if (!addends.HasLong()) {
        addends.AddTo(arena, sum, _rows.data(), nullptr, Size());
        return;
      }
    }
    bignum::SumRun(arena, _values.data(), Rows(), Begin(), Size(), sum);
  }

 private:
  size_t Begin() const { return _order == Order::InOrder ? _rows.front() : 0; }

  const sel_t* Rows() const {
    return _order == Order::InOrder ? nullptr : _rows.data();
  }

  std::vector<Wide> _numbers;
  std::vector<sel_t> _rows;
  std::vector<duckdb::bignum_t> _values;
  duckdb::ValidityMask _validity;
  Order _order;
};

enum class Cpu : uint8_t {
  Baseline,
  Avx512,
  Avx512Ifma,
};

class BignumRunTest : public ::testing::TestWithParam<Cpu> {
 protected:
  void SetUp() final {
    const bool avx512 = GetParam() != Cpu::Baseline;
    const bool ifma = GetParam() == Cpu::Avx512Ifma;
    if (avx512 > _features.avx512 || ifma > _features.avx512_ifma) {
      GTEST_SKIP() << "not on this CPU";
    }
    irs::gCpuFeatures = {.avx512 = avx512, .avx512_ifma = ifma};
  }

  void TearDown() final { irs::gCpuFeatures = _features; }

  size_t PickOne(std::span<const size_t> choices) {
    return choices[numbers.Below(choices.size())];
  }

  Side Draw(size_t size, size_t longest) {
    const auto order = static_cast<Order>(numbers.Below(3));
    const auto count = size + numbers.Below(2 * bignum::kRunRows);
    const auto zeros = PickOne(std::array<size_t, 3>{1, 16, 1000});
    const auto longs = PickOne(std::array<size_t, 4>{1, 16, 1000, 1000});
    std::vector<Wide> values(count);
    for (auto& value : values) {
      if (numbers.Below(longs) == 0) {
        value = numbers.Next(32 + numbers.Below(110));
      } else if (numbers.Below(zeros) != 0) {
        value =
          numbers.Next(longest - numbers.Below(longest) * numbers.Below(2));
      }
    }
    std::vector<sel_t> rows(size);
    if (order == Order::InOrder) {
      absl::c_iota(rows, numbers.Below(count - size + 1));
    } else {
      absl::c_generate(rows, [&] { return numbers.Below(count); });
    }
    return {arena, std::move(values), std::move(rows), order};
  }

  std::vector<Wide> DrawBits(size_t size, uint32_t bits) {
    std::vector<Wide> values(size);
    for (size_t row = 0; row != size; ++row) {
      const auto kind = row == 0 ? 0 : numbers.Below(4);
      const auto value = LowBits(
        kind == 0 ? WideOf(-1) : MagnitudeOf(numbers.Next(sizeof(Wide))), bits);
      values[row] = numbers.Below(2) == 0 ? Negated(value) : value;
    }
    return values;
  }

  Side InOrder(std::vector<Wide> values) {
    std::vector<sel_t> rows(values.size());
    absl::c_iota(rows, 0);
    return {arena, std::move(values), std::move(rows), Order::InOrder};
  }

  void Check(const Side& left, const Side& right) {
    const auto size = left.Size();
    ASSERT_EQ(size, right.Size());
    const auto load = [&] {
      ASSERT_NO_FATAL_FAILURE(left.Load(_left));
      ASSERT_NO_FATAL_FAILURE(right.Load(_right));
    };
    const auto leave_out_long = [&](uint32_t most_bits) {
      if (most_bits > bignum::kRunBits) {
        _left.LeaveOutLong(size);
        _right.LeaveOutLong(size);
      }
    };
    const auto check = [&](const auto& expected) {
      ASSERT_NO_FATAL_FAILURE(ReadResults(size, false));
      for (const auto row : _known) {
        ASSERT_EQ(expected(row), _computed[row]) << "row=" << row;
      }
    };

    ASSERT_NO_FATAL_FAILURE(load());
    bignum::NegateRun(_left, size, _results);
    ASSERT_NO_FATAL_FAILURE(
      check([&](size_t row) { return Negated(left[row]); }));

    leave_out_long(std::max(_left.Bits(), _right.Bits()) + 1);
    bignum::AddRun(_left, _right, false, size, _results);
    ASSERT_NO_FATAL_FAILURE(
      check([&](size_t row) { return Plus(left[row], right[row]); }));
    bignum::AddRun(_left, _right, true, size, _results);
    ASSERT_NO_FATAL_FAILURE(
      check([&](size_t row) { return Plus(left[row], Negated(right[row])); }));

    leave_out_long(_left.Bits() + _right.Bits());
    bignum::MultiplyRun(_left, _right, size, _results);
    ASSERT_NO_FATAL_FAILURE(
      check([&](size_t row) { return Times(left[row], right[row]); }));

    ASSERT_NO_FATAL_FAILURE(load());
    _right.LeaveOutLong(size);
    _divisor.Load(_right, size);
    const bool has_zero = [&] {
      for (size_t row = 0; row != size; ++row) {
        if (_right.IsZero(row) || _right.IsLeftOut(row)) {
          return true;
        }
      }
      return false;
    }();
    ASSERT_EQ(has_zero, _divisor.HasZero());
    bignum::DivideRun(_left, _divisor, false, size, _results);
    ASSERT_NO_FATAL_FAILURE(ReadResults(size, true));
    std::vector<Wide> remainders(size);
    for (const auto row : _known) {
      remainders[row] =
        Plus(left[row], Negated(Times(_computed[row], right[row])));
      ASSERT_TRUE(IsRemainder(remainders[row], left[row], right[row]));
    }
    bignum::DivideRun(_left, _divisor, true, size, _results);
    ASSERT_NO_FATAL_FAILURE(ReadResults(size, true));
    for (const auto row : _known) {
      ASSERT_EQ(remainders[row], _computed[row]);
    }
    arena.Reset();
  }

  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  WideNumbers numbers{11};

 private:
  void ReadResults(size_t size, bool is_division) {
    bignum::Operand loaded;
    loaded.Load(_results, size);
    std::array<duckdb::bignum_t, bignum::kRunRows> texts;
    bignum::WriteRun(arena, _results, size, texts.data());
    _known.clear();
    _computed.resize(size);
    for (size_t row = 0; row != size; ++row) {
      const bool is_by_zero = is_division && _right.IsZero(row);
      if (!_left.IsLeftOut(row) && !_right.IsLeftOut(row) && !is_by_zero) {
        _known.push_back(row);
        _computed[row] = NumberOf(loaded, row);
        ASSERT_NO_FATAL_FAILURE(Expect(_computed[row], texts[row]));
        ASSERT_LE(BitsOf(_computed[row]), loaded.Bits());
        ASSERT_FALSE(loaded.IsLeftOut(row));
      }
    }
  }

  const irs::CpuFeatures _features = irs::gCpuFeatures;
  bignum::Operand _left;
  bignum::Operand _right;
  bignum::Divisor _divisor;
  bignum::Results _results;
  std::vector<size_t> _known;
  std::vector<Wide> _computed;
};

INSTANTIATE_TEST_SUITE_P(Simd, BignumRunTest,
                         ::testing::Values(Cpu::Baseline, Cpu::Avx512,
                                           Cpu::Avx512Ifma),
                         [](const auto& info) {
                           switch (info.param) {
                             case Cpu::Baseline:
                               return "Baseline";
                             case Cpu::Avx512:
                               return "Avx512";
                             case Cpu::Avx512Ifma:
                               return "Avx512Ifma";
                           }
                         });

TEST_P(BignumRunTest, ComputesRunsOfEverySize) {
  constexpr std::array<size_t, 19> kLongest{
    1, 7, 8, 9, 15, 16, 17, 23, 24, 25, 31, 32, 48, 63, 64, 65, 96, 127, 128,
  };
  for (size_t size = 1; size <= bignum::kRunRows; ++size) {
    for (int round = 0; round != 20; ++round) {
      const auto left = Draw(size, PickOne(kLongest));
      const auto right = Draw(size, PickOne(kLongest));
      ASSERT_NO_FATAL_FAILURE(Check(left, right)) << size;
    }
  }
}

TEST_P(BignumRunTest, ComputesRunsOfEveryWidth) {
  std::vector<uint32_t> widths{1, 7, 160, 304, 416, 640, 768, 960, 1022, 1023};
  for (const uint32_t bits : {52, 64, 104, 128, 208, 256, 512}) {
    for (uint32_t width = bits - 2; width != bits + 2; ++width) {
      widths.push_back(width);
    }
  }
  for (const auto left : widths) {
    for (const auto right : widths) {
      for (int round = 0; round != 6; ++round) {
        const auto size = 1 + numbers.Below(20);
        ASSERT_NO_FATAL_FAILURE(
          Check(InOrder(DrawBits(size, left)), InOrder(DrawBits(size, right))))
          << left << " and " << right << " bits";
      }
    }
  }
}

TEST_P(BignumRunTest, ComputesNumbersAroundByteBoundaries) {
  const auto values = WideNumbersAroundByteBoundaries();
  for (size_t distance = 0; distance != values.size(); ++distance) {
    for (size_t begin = 0; begin < values.size(); begin += bignum::kRunRows) {
      const auto size = std::min(bignum::kRunRows, values.size() - begin);
      std::vector<Wide> left(size);
      std::vector<Wide> right(size);
      for (size_t row = 0; row != size; ++row) {
        left[row] = values[begin + row];
        right[row] = values[(begin + row + distance) % values.size()];
      }
      ASSERT_NO_FATAL_FAILURE(
        Check(InOrder(std::move(left)), InOrder(std::move(right))));
    }
  }
}

TEST_P(BignumRunTest, DividesNumbersNextToMultiplesOfTheDivisor) {
  constexpr int kDigitBits = 48;
  constexpr auto kDigit = uint64_t{1} << kDigitBits;
  const auto draw = [&](size_t digits) {
    constexpr std::array<uint64_t, 6> kDigits{
      0, 1, kDigit / 2 - 1, kDigit / 2, kDigit / 2 + 1, kDigit - 1,
    };
    Wide number{};
    const auto shape = numbers.Below(4);
    if (shape == 0) {
      const auto bit = numbers.Below(kDigitBits * digits);
      number[bit / 64] = uint64_t{1} << (bit % 64);
      return number;
    }
    const auto repeated = numbers.Below(2) == 0
                            ? numbers.Below(kDigit)
                            : kDigit - 1 - numbers.Below(32);
    for (size_t i = 0; i != digits; ++i) {
      const auto kind = numbers.Below(kDigits.size() + 2);
      const auto digit = shape == 1              ? repeated
                         : kind < kDigits.size() ? kDigits[kind]
                                                 : numbers.Below(kDigit);
      number = Plus(Times(number, WideOf(kDigit)), WideOf(digit));
    }
    return number;
  };
  for (int round = 0; round != 8000; ++round) {
    const auto divisor_digits = 1 + numbers.Below(bignum::kDivisorDigits);
    const auto quotient_digits = 1 + numbers.Below(22 - divisor_digits);
    const auto size =
      numbers.Below(2) == 0 ? 1 + numbers.Below(3) : bignum::kRunRows;
    const bool is_shared = numbers.Below(2) == 0;
    const auto shared = draw(quotient_digits);
    std::vector<Wide> left;
    std::vector<Wide> right;
    while (left.size() != size) {
      const auto drawn = LowBits(draw(divisor_digits), bignum::kDivisorBits);
      const auto divisor = drawn == Wide{} ? WideOf(1) : drawn;
      const auto quotient = LowBits(is_shared ? shared : draw(quotient_digits),
                                    bignum::kRunBits - BitsOf(divisor));
      const auto multiple = Times(divisor, quotient);
      const auto below = Plus(multiple, WideOf(-1));
      const auto number = std::array{
        multiple,
        below,
        Plus(multiple, WideOf(1)),
        Plus(below, divisor),
      }[numbers.Below(4)];
      left.push_back(numbers.Below(2) == 0 ? number : Negated(number));
      right.push_back(numbers.Below(2) == 0 ? divisor : Negated(divisor));
    }
    ASSERT_NO_FATAL_FAILURE(
      Check(InOrder(std::move(left)), InOrder(std::move(right))));
  }
}

TEST_P(BignumRunTest, LeavesOutLongNumbersOnlyWhereTheyAreFew) {
  constexpr size_t kFew = bignum::kRunRows / 8;
  for (const size_t bytes : {33, 64, 65, 127, 129}) {
    for (const size_t longs : {size_t{1}, kFew, kFew + 1, bignum::kRunRows}) {
      for (const auto order : {Order::InOrder, Order::Decoded}) {
        std::vector<Wide> values(bignum::kRunRows);
        for (size_t row = 0; row != values.size(); ++row) {
          values[row] = numbers.Next(row < longs ? bytes : 31);
        }
        std::vector<sel_t> rows(values.size());
        absl::c_iota(rows, 0);
        bignum::Operand operand;
        ASSERT_NO_FATAL_FAILURE(
          Side(arena, std::move(values), std::move(rows), order).Load(operand));
        const bool is_left_out = longs <= kFew || bytes > 127;
        ASSERT_EQ(is_left_out, operand.HasLong());
        for (size_t row = 0; row != bignum::kRunRows; ++row) {
          ASSERT_EQ(is_left_out && row < longs, operand.IsLeftOut(row))
            << longs << " numbers of " << bytes << " bytes, row " << row;
        }
        arena.Reset();
      }
    }
  }
}

TEST_P(BignumRunTest, LeavesOutTheNullsOfADictionary) {
  for (int round = 0; round != 300; ++round) {
    const auto size = 1 + numbers.Below(bignum::kRunRows);
    const auto count = 1 + numbers.Below(3 * bignum::kRunRows);
    std::vector<Wide> values(count);
    absl::c_generate(values,
                     [&] { return numbers.Next(1 + numbers.Below(140)); });
    std::vector<sel_t> rows(size);
    absl::c_generate(rows, [&] { return numbers.Below(count); });
    Side side{arena, std::move(values), std::move(rows), Order::Decoded};
    const auto nulls = PickOne(std::array<size_t, 3>{1, 4, 1000});
    side.SetNull(0);
    for (size_t index = 1; index != count; ++index) {
      if (numbers.Below(nulls) == 0) {
        side.SetNull(index);
      }
    }
    bignum::Operand operand;
    ASSERT_NO_FATAL_FAILURE(side.Load(operand));
    arena.Reset();
  }
}

TEST_P(BignumRunTest, SumsRunsOfEverySize) {
  constexpr std::array<size_t, 11> kLongest{1,  8,  9,  16, 17, 32,
                                            33, 64, 65, 90, 130};
  for (int round = 0; round != 3000; ++round) {
    bignum::Sum sum;
    Wide expected{};
    for (auto runs = 1 + numbers.Below(3); runs != 0; --runs) {
      const auto side =
        Draw(1 + numbers.Below(bignum::kRunRows), PickOne(kLongest));
      side.Sum(arena, sum);
      for (size_t row = 0; row != side.Size(); ++row) {
        expected = Plus(expected, side[row]);
      }
      ASSERT_TRUE(sum.is_set);
      ASSERT_NO_FATAL_FAILURE(Expect(expected, bignum::Total(arena, sum)));
    }
    arena.Reset();
  }
}

TEST_P(BignumRunTest, SumsBillionsOfRows) {
  for (const uint32_t bits : {55, 63, 112, 128, 224, 255, 448, 511}) {
    const auto largest = LowBits(WideOf(-1), bits);
    for (const auto& value : {largest, Negated(largest)}) {
      bignum::Sum sum;
      InOrder(std::vector(bignum::kRunRows, value)).Sum(arena, sum);
      auto expected = Times(value, WideOf(bignum::kRunRows));
      for (auto rows = bignum::kRunRows; rows < size_t{1} << 62; rows *= 2) {
        bignum::Sum half;
        bignum::Merge(arena, half, sum);
        bignum::Merge(arena, sum, half);
        expected = Plus(expected, expected);
        ASSERT_NO_FATAL_FAILURE(Expect(expected, bignum::Total(arena, sum)))
          << 2 * rows << " numbers of " << bits << " bits";
      }
      arena.Reset();
    }
  }
}

TEST_P(BignumRunTest, SumsTheEntriesOfADictionary) {
  constexpr size_t kRows = STANDARD_VECTOR_SIZE;
  size_t summed = 0;
  for (const uint32_t bits : {1, 55, 56, 57, 63, 64, 111, 112, 113, 127, 223,
                              224, 225, 255, 256, 447, 448, 449, 511}) {
    for (int round = 0; round != 40; ++round) {
      const auto size = PickOne(std::array<size_t, 3>{1, 2, 300});
      auto values = DrawBits(size, bits);
      std::vector<duckdb::bignum_t> stored;
      for (const auto& value : values) {
        stored.push_back(Stored(arena, value));
      }
      duckdb::ValidityMask validity{size};
      const auto nulls = PickOne(std::array<size_t, 4>{1, 4, 1000, 1000});
      for (size_t entry = 0; entry != size; ++entry) {
        if (numbers.Below(nulls) == 0) {
          validity.SetInvalid(entry);
          values[entry] = {};
        }
      }
      bignum::Addends addends;
      addends.Decode(stored, validity);
      if (addends.HasLong()) {
        continue;
      }

      std::vector<sel_t> entries(kRows);
      absl::c_generate(entries, [&] { return numbers.Below(size); });
      const bool is_selected = numbers.Below(2) == 0;
      std::vector<sel_t> rows(
        PickOne(std::array<size_t, 6>{1, 127, 128, 129, 1000, kRows}));
      absl::c_iota(rows, 0);
      if (is_selected) {
        absl::c_generate(rows, [&] { return numbers.Below(kRows); });
      }
      bignum::Sum sum;
      auto expected = numbers.Next(1 + numbers.Below(70));
      bignum::Add(arena, sum, Stored(arena, expected));
      for (int run = 0; run != 2; ++run) {
        addends.AddTo(arena, sum, entries.data(),
                      is_selected ? rows.data() : nullptr, rows.size());
        for (const auto row : rows) {
          expected = Plus(expected, values[entries[row]]);
        }
        ASSERT_NO_FATAL_FAILURE(Expect(expected, bignum::Total(arena, sum)))
          << bits << " bits, " << rows.size() << " rows";
      }
      ++summed;
      arena.Reset();
    }
  }
  ASSERT_GT(summed, size_t{500});
}

TEST(StoredBignumTest, DecodesEachDictionaryOnce) {
  constexpr size_t kFewRows = STANDARD_VECTOR_SIZE / 2;
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  WideNumbers numbers{3};
  const auto draw = [&](size_t size) {
    auto dictionary = duckdb::DictionaryVector::CreateReusableDictionary(
      duckdb::LogicalType::BIGNUM, size);
    auto* const values =
      duckdb::FlatVector::GetDataMutable<duckdb::bignum_t>(dictionary->data);
    duckdb::FlatVector::ValidityMutable(dictionary->data).SetInvalid(0);
    values[0] = duckdb::bignum_t{duckdb::string_t{"", 0}};
    for (size_t entry = 1; entry != size; ++entry) {
      values[entry] = Stored(arena, numbers.Next(1 + numbers.Below(30)));
    }
    return dictionary;
  };
  bignum::Stored<bignum::Numbers> stored;
  const auto decode = [&](const std::shared_ptr<duckdb::DictionaryEntry>& entry,
                          size_t count) {
    const auto size = entry->data.size();
    duckdb::SelectionVector rows{count};
    rows.set_index(0, 0);
    for (size_t row = 1; row != count; ++row) {
      rows.set_index(row, numbers.Below(size));
    }
    duckdb::Vector vector{duckdb::LogicalType::BIGNUM, nullptr, 0};
    vector.Dictionary(entry, rows, count);
    duckdb::UnifiedVectorFormat format;
    vector.ToUnifiedFormat(format);
    if (!stored.Decode(vector, format, count)) {
      EXPECT_FALSE(stored.IsNew());
      return false;
    }
    EXPECT_EQ(size, stored.Size());
    EXPECT_FALSE(stored.Entries().HasLong());
    const auto run = std::min(count, bignum::kRunRows);
    bignum::Operand operand;
    operand.Load(stored.Entries(), {rows.data(), run});
    const auto* const values =
      duckdb::UnifiedVectorFormat::GetData<duckdb::bignum_t>(format);
    for (size_t row = 0; row != run; ++row) {
      const auto entry = rows.get_index(row);
      EXPECT_EQ(entry == 0, operand.IsLeftOut(row));
      if (entry != 0) {
        EXPECT_EQ(WideOf(values[entry]), NumberOf(operand, row));
      }
    }
    return true;
  };

  const auto small = draw(100);
  EXPECT_TRUE(decode(small, 10));
  EXPECT_TRUE(stored.IsNew());
  EXPECT_TRUE(decode(small, STANDARD_VECTOR_SIZE));
  EXPECT_FALSE(stored.IsNew());

  const auto unnamed = draw(100);
  unnamed->id.clear();
  EXPECT_FALSE(decode(unnamed, STANDARD_VECTOR_SIZE));
  EXPECT_TRUE(decode(small, 10));
  EXPECT_FALSE(stored.IsNew());

  const auto large = draw(5 * kFewRows);
  for (int chunk = 0; chunk != 9; ++chunk) {
    EXPECT_FALSE(decode(large, kFewRows));
  }
  EXPECT_TRUE(decode(large, kFewRows));
  EXPECT_TRUE(stored.IsNew());
  EXPECT_TRUE(decode(large, 1));
  EXPECT_FALSE(stored.IsNew());

  EXPECT_TRUE(decode(small, 10));
  EXPECT_TRUE(stored.IsNew());
  EXPECT_TRUE(decode(draw(5 * kFewRows), STANDARD_VECTOR_SIZE));
  EXPECT_TRUE(stored.IsNew());
}

}  // namespace
}  // namespace tests
