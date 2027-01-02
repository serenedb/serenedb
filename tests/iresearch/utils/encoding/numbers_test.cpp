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
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <functional>
#include <limits>
#include <random>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/encoding/expand_runs.hpp"
#include "iresearch/utils/encoding/number_writer.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using namespace irs;
using namespace irs::encoding;

using Random = std::mt19937_64;

constexpr NumberConfig kThoroughNumbers{
  .bit_price = kSizeOnly,
  .sampled_blocks = 4,
  .looks_twice = true,
};

template<typename U>
struct Pattern {
  std::string_view name;
  std::vector<U> (*make)(size_t, Random&);
};

template<typename U>
U Any(Random& gen) {
  return static_cast<U>(gen());
}

template<typename U>
std::vector<U> Fill(size_t count, auto&& value_at) {
  std::vector<U> values(count);
  for (size_t i = 0; i != count; ++i) {
    values[i] = static_cast<U>(value_at(i));
  }
  return values;
}

template<typename U>
std::vector<Pattern<U>> Patterns() {
  return {
    {"random",
     [](size_t n, Random& gen) {
       return Fill<U>(n, [&](size_t) { return gen(); });
     }},
    {"equal",
     [](size_t n, Random& gen) {
       const auto value = gen();
       return Fill<U>(n, [&](size_t) { return value; });
     }},
    {"even steps",
     [](size_t n, Random& gen) {
       const auto first = gen();
       const auto step = gen() % 1000;
       return Fill<U>(n, [&](size_t i) { return first + i * step; });
     }},
    {"narrow",
     [](size_t n, Random& gen) {
       const auto base = gen();
       return Fill<U>(n, [&](size_t) { return base + gen() % 11; });
     }},
    {"narrow with outliers",
     [](size_t n, Random& gen) {
       const auto base = gen();
       return Fill<U>(n, [&](size_t) {
         return gen() % 150 == 0 ? gen() : base + gen() % 60;
       });
     }},
    {"narrow above a few low values",
     [](size_t n, Random& gen) {
       const auto base = uint64_t{std::numeric_limits<U>::max()} / 5 * 4;
       return Fill<U>(n, [&](size_t) {
         return gen() % 150 == 0 ? gen() % 9 : base + gen() % 12;
       });
     }},
    {"outliers that differ from block to block",
     [](size_t n, Random& gen) {
       const auto base = gen();
       return Fill<U>(n, [&](size_t i) {
         const auto wide = i / kBlockRows % (8 * sizeof(U));
         return gen() % 100 == 0 ? base - (gen() >> (63 - wide))
                                 : base + gen() % 5;
       });
     }},
    {"one bit in some blocks",
     [](size_t n, Random& gen) {
       return Fill<U>(n, [&](size_t i) {
         return i / kBlockRows % 6 == 4 && gen() % 300 == 0 ? 0 : 1;
       });
     }},
    {"scattered values in some blocks",
     [](size_t n, Random& gen) {
       const auto usual = gen();
       return Fill<U>(n, [&](size_t i) {
         return i / kBlockRows % 6 == 1 ? gen() % 7 * 1234567 : usual;
       });
     }},
    {"ids with breaks",
     [](size_t n, Random& gen) {
       uint64_t at = gen();
       return Fill<U>(
         n, [&](size_t) { return at = gen() % 600 == 0 ? gen() : at + 1; });
     }},
    {"stretches of one step each",
     [](size_t n, Random& gen) {
       constexpr std::array<uint64_t, 3> kSteps{60, 600, 15};
       uint64_t at = 0;
       return Fill<U>(n, [&](size_t i) { return at += kSteps[i / 3700 % 3]; });
     }},
    {"few steps, one of them often",
     [](size_t n, Random& gen) {
       uint64_t at = gen();
       return Fill<U>(n, [&](size_t i) {
         return at += gen() % 4 != 0 ? 0 : gen() % 8 == 0 ? 25 : 1;
       });
     }},
    {"rising",
     [](size_t n, Random& gen) {
       uint64_t at = gen() % 1000;
       return Fill<U>(n, [&](size_t) { return at += gen() % 5; });
     }},
    {"rising and wrapping",
     [](size_t n, Random& gen) {
       uint64_t at = uint64_t{std::numeric_limits<U>::max()} - 100;
       return Fill<U>(n, [&](size_t) { return at += gen() % 3; });
     }},
    {"skewed",
     [](size_t n, Random& gen) {
       return Fill<U>(
         n, [&](size_t) { return gen() >> (63 - gen() % (8 * sizeof(U))); });
     }},
    {"mostly narrow",
     [](size_t n, Random& gen) {
       return Fill<U>(n, [&](size_t) {
         const auto bits =
           std::min<size_t>(8 * sizeof(U), 1 + 3 * std::countr_zero(gen()));
         return gen() >> (64 - bits);
       });
     }},
    {"high ones and a few from the other end",
     [](size_t n, Random& gen) {
       constexpr uint64_t kHalf = uint64_t{1} << (8 * sizeof(U) - 1);
       constexpr uint64_t kFew = kHalf / 10;
       return Fill<U>(n, [&](size_t) {
         return gen() % 10 == 0 ? gen() % kFew
                                : kHalf + kFew + gen() % (kHalf - kFew);
       });
     }},
    {"mostly one value",
     [](size_t n, Random& gen) {
       const auto usual = gen();
       return Fill<U>(
         n, [&](size_t) { return gen() % 50 == 0 ? gen() % 1000 : usual; });
     }},
    {"few scattered values",
     [](size_t n, Random& gen) {
       std::array<uint64_t, 40> known;
       for (auto& value : known) {
         value = gen();
       }
       return Fill<U>(n,
                      [&](size_t) { return known[gen() % 40 * gen() % 40]; });
     }},
    {"many scattered values",
     [](size_t n, Random& gen) {
       std::vector<uint64_t> known(3000);
       for (auto& value : known) {
         value = gen();
       }
       return Fill<U>(n, [&](size_t) { return known[gen() % known.size()]; });
     }},
    {"long runs",
     [](size_t n, Random& gen) {
       uint64_t value = gen();
       return Fill<U>(n, [&](size_t) {
         value = gen() % 90 == 0 ? gen() : value;
         return value;
       });
     }},
    {"runs of few values",
     [](size_t n, Random& gen) {
       uint64_t value = 3;
       return Fill<U>(n, [&](size_t) {
         value = gen() % 12 == 0 ? gen() % 6 * 41 : value;
         return value;
       });
     }},
    {"a repeating pattern",
     [](size_t n, Random& gen) {
       std::array<uint64_t, 7> steps;
       for (auto& step : steps) {
         step = gen() % 100000;
       }
       return Fill<U>(n, [&](size_t i) { return i / 7 * 100 + steps[i % 7]; });
     }},
    {"multiples",
     [](size_t n, Random& gen) {
       return Fill<U>(n, [&](size_t) { return 17 + gen() % 900 * 1000; });
     }},
    {"days and seconds",
     [](size_t n, Random& gen) {
       return Fill<U>(n, [&](size_t i) {
         return (15000 + i / 3000) * 86400 + gen() % 86400;
       });
     }},
    {"high and low halves",
     [](size_t n, Random& gen) {
       return Fill<U>(n, [&](size_t i) {
         return (i / 500 % 9) << (4 * sizeof(U)) |
                (gen() & ((uint64_t{1} << 4 * sizeof(U)) - 1));
       });
     }},
    {"few values per block",
     [](size_t n, Random& gen) {
       std::array<uint64_t, 30> here;
       return Fill<U>(n, [&](size_t i) {
         if (i % kBlockRows == 0) {
           for (auto& value : here) {
             value = gen();
           }
         }
         return here[gen() % here.size()];
       });
     }},
    {"tuples",
     [](size_t n, Random& gen) {
       uint64_t tuple = 0;
       return Fill<U>(n, [&](size_t i) {
         tuple = i % 4 == 0 ? gen() % 5 * 0x1032 + 0x0123 : tuple;
         return tuple >> 4 * (i % 4) & 0xF;
       });
     }},
    {"bits",
     [](size_t n, Random& gen) {
       return Fill<U>(n, [&](size_t) { return gen() % 3 == 0 ? 1 : 0; });
     }},
    {"the ends of the type",
     [](size_t n, Random& gen) {
       return Fill<U>(n, [&](size_t) {
         return gen() % 2 == 0 ? uint64_t{0} : ~uint64_t{0} - gen() % 2;
       });
     }},
  };
}

enum class Missing {
  None,
  Few,
  Half,
  First,
  Last,
  AllButOne,
};

std::vector<uint8_t> MissingRows(Missing missing, size_t rows, Random& gen) {
  std::vector<uint8_t> any;
  if (missing == Missing::None) {
    return any;
  }
  any.resize(rows);
  for (size_t row = 0; row != rows; ++row) {
    const bool gone = missing == Missing::Few     ? gen() % 100 == 0
                      : missing == Missing::Half  ? gen() % 2 == 0
                      : missing == Missing::First ? row < rows / 3
                      : missing == Missing::Last  ? row > rows / 2
                                                  : row != rows / 2;
    any[row] = gone ? 1 : 0;
  }
  return any;
}

template<typename U>
void FillMissing(std::vector<U>& values, const std::vector<uint8_t>& any) {
  const auto first = std::find(any.begin(), any.end(), 0);
  if (any.empty() || first == any.end()) {
    return;
  }
  U last = values[static_cast<size_t>(first - any.begin())];
  for (size_t i = 0; i != values.size(); ++i) {
    last = any[i] != 0 ? last : values[i];
    values[i] = last;
  }
}

template<typename U>
std::vector<U> Different(std::vector<U> values) {
  absl::c_sort(values);
  values.erase(std::unique(values.begin(), values.end()), values.end());
  return values;
}

template<typename U>
void Check(const std::vector<U>& values, const std::vector<uint8_t>& any,
           const NumberConfig& config, bool floats, Random& gen,
           std::string* described = nullptr) {
  constexpr byte_type kOther = 0xEE;
  const size_t rows = values.size();
  const auto is_any = [&](size_t row) { return !any.empty() && any[row] != 0; };
  NumberWriter writer{config};
  Buffer bytes(3, kOther);
  const auto written =
    writer.Write<U>({.values = values,
                     .any = any,
                     .any_bits = any.empty() ? 0.0 : 100.0 * 8,
                     .floats = floats},
                    bytes);
  const size_t size = bytes.size();
  bytes.insert(bytes.end(), 5, kOther);
  const tests::GuardedPart part{{bytes.data(), size}};
  PartCursor in{part.Bytes()};
  in.Advance(3);
  const auto numbers = OpenNumbers<U>(in, rows);
  ASSERT_TRUE(in.AtEnd());
  ASSERT_EQ(rows, numbers->Size());
  std::string text;
  numbers->Describe(text);
  SCOPED_TRACE(text);
  if (described) {
    *described = text;
  }
  constexpr U kCanary = static_cast<U>(0x5A5A5A5A5A5A5A5A);
  std::vector<U> read(kBlockRows + 16);
  const auto check_block = [&](size_t block) {
    std::fill(read.begin(), read.end(), kCanary);
    numbers->Read(block, read.data());
    for (size_t i = 0; i != RowsOf(block, rows); ++i) {
      const size_t row = block * kBlockRows + i;
      if (!is_any(row)) {
        ASSERT_EQ(values[row], read[i]) << "row " << row;
      }
    }
    for (size_t i = kBlockRows; i != read.size(); ++i) {
      ASSERT_EQ(kCanary, read[i]) << "written behind the block";
    }
  };
  const size_t blocks = BlocksOf(rows);
  for (size_t block = 0; block != blocks; ++block) {
    ASSERT_NO_FATAL_FAILURE(check_block(block));
  }
  ASSERT_NO_FATAL_FAILURE(check_block(gen() % blocks));
  for (size_t i = 0; i != std::min<size_t>(rows, 300); ++i) {
    const size_t row = rows <= 300 ? i : gen() % rows;
    if (!is_any(row)) {
      ASSERT_EQ(values[row], numbers->At(row)) << "row " << row;
    }
  }
  const auto check_some = [&](size_t block) {
    const size_t begin = block * kBlockRows;
    const size_t size = RowsOf(block, rows);
    const size_t step = std::array<size_t, 3>{1, 40, 400}[gen() % 3];
    std::vector<uint16_t> places;
    for (size_t at = gen() % 9; at < size && places.size() != kFewRows;
         at += 1 + gen() % step) {
      places.push_back(static_cast<uint16_t>(at));
    }
    if (gen() % 4 == 0) {
      std::shuffle(places.begin(), places.end(), gen);
    }
    std::vector<U> some(places.size() + 1, kCanary);
    if (numbers->ReadFew(block, places, some.data())) {
      for (size_t i = 0; i != places.size(); ++i) {
        if (!is_any(begin + places[i])) {
          ASSERT_EQ(values[begin + places[i]], some[i])
            << "row " << begin + places[i];
        }
      }
      ASSERT_EQ(kCanary, some.back()) << "written behind the rows";
    }
  };
  for (size_t block = 0; block != blocks; ++block) {
    ASSERT_NO_FATAL_FAILURE(check_some(block));
  }
  ASSERT_NO_FATAL_FAILURE(check_some(gen() % blocks));
  const auto check_within = [&](Numbers<U>& tested, U bias) {
    for (size_t turn = 0; turn != 9; ++turn) {
      U least = values[gen() % rows];
      U most = turn % 3 == 0 ? least : values[gen() % rows];
      if (turn % 3 == 2) {
        least = static_cast<U>(least - gen() % 3);
        most = static_cast<U>(most + gen() % 3);
      }
      if (least > most) {
        std::swap(least, most);
      }
      SCOPED_TRACE(absl::StrCat("from ", uint64_t{least}, " to ",
                                uint64_t{most}, ", bias ", uint64_t{bias}));
      for (size_t block = 0; block != blocks; ++block) {
        std::array<uint64_t, kMaskWords> mask;
        mask.fill(~uint64_t{0});
        if (!tested.Within(
              block,
              {static_cast<U>(least + bias), static_cast<U>(most + bias)},
              mask.data())) {
          continue;
        }
        for (size_t i = 0; i != kBlockRows; ++i) {
          const size_t row = block * kBlockRows + i;
          const bool kept = (mask[i / 64] >> i % 64 & 1) != 0;
          if (row >= rows) {
            ASSERT_FALSE(kept) << "row " << row << " is behind the last one";
          } else if (!is_any(row)) {
            ASSERT_EQ(values[row] >= least && values[row] <= most, kept)
              << "row " << row;
          }
        }
      }
    }
  };
  ASSERT_NO_FATAL_FAILURE(check_within(*numbers, 0));
  if (!floats) {
    for (const U bias : {U{1}, static_cast<U>(U{1} << (8 * sizeof(U) - 1))}) {
      PartCursor again{part.Bytes()};
      again.Advance(3);
      const auto biased = OpenNumbers<U>(again, rows, bias);
      ASSERT_NO_FATAL_FAILURE(check_within(*biased, bias));
    }
  }
  const auto check_list = [&](Numbers<U>& listing, U bias) {
    const auto list = listing.List();
    if (list.size == 0) {
      return;
    }
    std::vector<U> expected;
    for (size_t row = 0; row != rows; ++row) {
      if (!is_any(row)) {
        expected.push_back(static_cast<U>(values[row] + bias));
      }
    }
    std::vector<U> listed(list.size + 1, kCanary);
    listing.ReadList(listed.data());
    ASSERT_EQ(kCanary, listed.back()) << "written behind the list";
    listed.pop_back();
    ASSERT_EQ(Different(std::move(expected)), Different(listed));
    if (list.begin != 0) {
      PartCursor at{part.Bytes()};
      at.Advance(list.begin);
      const auto stored = OpenNumbers<U>(at, list.size, bias);
      ASSERT_EQ(list.end, at.Position());
      for (size_t i = 0; i != list.size; ++i) {
        ASSERT_EQ(listed[i], stored->At(i)) << "value " << i << " of the list";
      }
    }
  };
  ASSERT_NO_FATAL_FAILURE(check_list(*numbers, 0));
  if (!floats) {
    PartCursor again{part.Bytes()};
    again.Advance(3);
    ASSERT_NO_FATAL_FAILURE(
      check_list(*OpenNumbers<U>(again, rows, U{77}), U{77}));
  }
  for (size_t block = 0; block != blocks; ++block) {
    std::array<uint64_t, kMaskWords + 1> starts;
    std::vector<U> of_runs(kBlockRows + kRunsRoom);
    const size_t runs = numbers->Runs(block, starts.data(), of_runs.data());
    ASSERT_EQ(0, starts[0] & 1) << "block " << block;
    size_t run = 0;
    for (size_t i = 0; i != RowsOf(block, rows); ++i) {
      const size_t row = block * kBlockRows + i;
      run += starts[i / 64] >> i % 64 & 1;
      if (!is_any(row)) {
        ASSERT_EQ(values[row], of_runs[run]) << "row " << row << " as a run";
      }
    }
    ASSERT_EQ(runs, run + 1) << "block " << block;
  }
  for (size_t turn = 0; turn != 30; ++turn) {
    const size_t row = gen() % rows;
    const size_t until = numbers->SameUntil(row);
    ASSERT_LT(row, until);
    ASSERT_LE(until, rows);
    for (size_t at = row; at != until && !is_any(row); ++at) {
      ASSERT_TRUE(is_any(at) || values[at] == values[row])
        << "row " << at << " ends the run of row " << row;
    }
  }
  const U pivot = values[gen() % rows];
  for (size_t block = 0; block != blocks; ++block) {
    const size_t begin = block * kBlockRows;
    ValueRange<U> range;
    if (numbers->Bounds(block, range)) {
      for (size_t i = 0; i != RowsOf(block, rows); ++i) {
        if (!is_any(begin + i)) {
          ASSERT_LE(range.least, values[begin + i]) << "row " << begin + i;
          ASSERT_GE(range.most, values[begin + i]) << "row " << begin + i;
        }
      }
    }
    std::array<uint64_t, kMaskWords> mask{};
    const auto keep = [&](const U* from, size_t count, uint64_t* kept) {
      for (size_t i = 0; i != count; ++i) {
        const uint64_t bit = from[i] <= pivot ? 1 : 0;
        kept[i / 64] = (i % 64 == 0 ? 0 : kept[i / 64]) | bit << i % 64;
      }
    };
    if (numbers->Filter(block, numbers->Size(), keep, mask.data())) {
      for (size_t i = 0; i != RowsOf(block, rows); ++i) {
        if (!is_any(begin + i)) {
          ASSERT_EQ(values[begin + i] <= pivot,
                    (mask[i / 64] >> i % 64 & 1) != 0)
            << "row " << begin + i;
        }
      }
    }
    if (KeptRuns<U> kept; numbers->FilterRuns(block, keep, kept)) {
      std::vector<uint8_t> covered(RowsOf(block, rows));
      size_t last = 0;
      for (size_t run = 0; run != kept.size; ++run) {
        ASSERT_LE(last, kept.begin[run]);
        last = kept.end[run];
        ASSERT_LE(last, covered.size());
        for (size_t i = kept.begin[run]; i != last; ++i) {
          covered[i] = 1;
          if (!is_any(begin + i)) {
            ASSERT_EQ(values[begin + i], kept.values[run])
              << "row " << begin + i;
          }
        }
      }
      for (size_t i = 0; i != covered.size(); ++i) {
        if (!is_any(begin + i)) {
          ASSERT_EQ(values[begin + i] <= pivot, covered[i] != 0)
            << "row " << begin + i;
        }
      }
    }
    if (U usual; numbers->Usual(block, usual)) {
      std::array<uint64_t, kMaskWords> places{};
      std::vector<U> others(kBlockRows + 128);
      const size_t count = numbers->Others(block, places.data(), others.data());
      size_t other = 0;
      for (size_t i = 0; i != kBlockRows; ++i) {
        const bool listed = (places[i / 64] >> i % 64 & 1) != 0;
        if (i < RowsOf(block, rows) && !is_any(begin + i)) {
          ASSERT_EQ(values[begin + i], listed ? others[other] : usual)
            << "row " << begin + i;
        }
        other += listed ? 1 : 0;
      }
      ASSERT_EQ(count, other);
    }
    if (written.holds_any) {
      numbers->Nulls(block, mask.data());
      for (size_t i = 0; i != RowsOf(block, rows); ++i) {
        ASSERT_EQ(is_any(begin + i), (mask[i / 64] >> i % 64 & 1) != 0)
          << "row " << begin + i;
      }
    }
  }
}

template<typename U>
class WrittenNumbers {
 public:
  WrittenNumbers(const std::vector<U>& values, const NumberConfig& config)
    : _part{Write(values, config)} {
    PartCursor in{_part.Bytes()};
    numbers = OpenNumbers<U>(in, values.size());
    numbers->Describe(text);
  }

  NumbersPtr<U> numbers;
  std::string text;

 private:
  static Buffer Write(const std::vector<U>& values,
                      const NumberConfig& config) {
    NumberWriter writer{config};
    Buffer bytes;
    writer.Write<U>({.values = values}, bytes);
    return bytes;
  }

  tests::GuardedPart _part;
};

constexpr std::array<Missing, 6> kMissing{Missing::None, Missing::Few,
                                          Missing::Half, Missing::First,
                                          Missing::Last, Missing::AllButOne};

template<typename U>
class NumbersTest : public ::testing::Test {};

using Stored = ::testing::Types<uint8_t, uint16_t, uint32_t, uint64_t>;
TYPED_TEST_SUITE(NumbersTest, Stored);

TYPED_TEST(NumbersTest, EveryPatternAndSizeComesBack) {
  using U = TypeParam;
  Random gen{9};
  const std::array configs{NumberConfig{}, kThoroughNumbers};
  for (const auto& pattern : Patterns<U>()) {
    for (const size_t rows :
         {size_t{1}, size_t{2}, size_t{33}, size_t{1023}, size_t{1024},
          size_t{1025}, size_t{4096}, size_t{20011}}) {
      const auto values = pattern.make(rows, gen);
      for (const auto& config : configs) {
        SCOPED_TRACE(testing::Message() << pattern.name << ", " << rows
                                        << " rows, price " << config.bit_price);
        ASSERT_NO_FATAL_FAILURE(Check(values, {}, config, false, gen));
      }
    }
  }
}

TYPED_TEST(NumbersTest, MissingRowsAreFreeOrRemembered) {
  using U = TypeParam;
  Random gen{10};
  for (const auto& pattern : Patterns<U>()) {
    for (const size_t rows : {size_t{3}, size_t{1024}, size_t{5000}}) {
      for (const auto missing : kMissing) {
        auto values = pattern.make(rows, gen);
        const auto any = MissingRows(missing, rows, gen);
        FillMissing(values, any);
        SCOPED_TRACE(testing::Message()
                     << pattern.name << ", " << rows << " rows, missing "
                     << static_cast<int>(missing));
        ASSERT_NO_FATAL_FAILURE(Check(values, any, {}, false, gen));
      }
    }
  }
}

TYPED_TEST(NumbersTest, AnySetOfKindsComesBack) {
  using U = TypeParam;
  Random gen{11};
  const auto patterns = Patterns<U>();
  for (int i = 0; i != 1500; ++i) {
    const auto& pattern = patterns[gen() % patterns.size()];
    const size_t rows = 1 + gen() % 9000;
    auto values = pattern.make(rows, gen);
    const auto any = MissingRows(kMissing[gen() % 6], rows, gen);
    FillMissing(values, any);
    const NumberConfig config{
      .bit_price = gen() % 2 == 0 ? kSizeOnly : 0.2,
      .slack = 100,
      .off = static_cast<uint32_t>(gen() & gen()) &
             ~(1U << static_cast<unsigned>(NumberKind::Packed)),
    };
    SCOPED_TRACE(testing::Message() << pattern.name << ", " << rows
                                    << " rows, off " << config.off);
    ASSERT_NO_FATAL_FAILURE(Check(values, any, config, false, gen));
  }
}

TYPED_TEST(NumbersTest, EveryKindIsChosenForItsPattern) {
  using U = TypeParam;
  Random gen{12};
  const auto patterns = Patterns<U>();
  const auto describe = [&](std::string_view name, NumberConfig config = {}) {
    const auto pattern =
      std::find_if(patterns.begin(), patterns.end(),
                   [&](const auto& one) { return one.name == name; });
    EXPECT_NE(patterns.end(), pattern);
    Random of_values{12};
    std::string text;
    Check(pattern->make(40000, of_values), {}, config, false, gen, &text);
    return text;
  };
  const NumberConfig small{.bit_price = kSizeOnly, .slack = 1.2};
  const auto expect = [&](std::string_view name, std::string_view kind,
                          const NumberConfig& config = {}) {
    const auto text = describe(name, config);
    EXPECT_TRUE(absl::StrContains(text, kind)) << name << ": " << text;
  };
  expect("equal", "line");
  expect("narrow", "packed");
  expect("rising", "delta");
  expect("long runs", "runs");
  expect("mostly one value", "usual");
  expect("ids with breaks", "stride1(");
  expect("one bit in some blocks", "runs(");
  expect("mostly narrow", "coded", small);
  expect("bits", "tuples", small);
  if (sizeof(U) >= 4) {
    expect("narrow with outliers", "patch");
    expect("few values per block", "lists");
    expect("many scattered values", "dict");
    expect("multiples", "scale");
    expect("a repeating pattern", "stride");
    expect("stretches of one step each", "stride1(runs(");
    expect("few steps, one of them often", "stride1(tuples", small);
    expect("high and low halves", "cut", small);
  }
}

TYPED_TEST(NumbersTest, DamagedStreamsOpenInsideTheirBytes) {
  using U = TypeParam;
  Random gen{15};
  const auto patterns = Patterns<U>();
  for (int i = 0; i != 1500; ++i) {
    const auto& pattern = patterns[gen() % patterns.size()];
    const size_t rows = 1 + gen() % 9000;
    const auto values = pattern.make(rows, gen);
    NumberWriter writer{{
      .slack = 100,
      .off = static_cast<uint32_t>(gen() & gen()) &
             ~(1U << static_cast<unsigned>(NumberKind::Packed)),
    }};
    Buffer bytes;
    writer.Write<U>({.values = values}, bytes);
    tests::GuardedPart part{bytes};
    const auto open = [&](size_t size) {
      PartCursor in{part.Bytes()};
      OpenNumbers<U>(in, size);
    };
    tests::OpenOtherRows(rows, open);
    tests::OpenFlippedBits(part, gen, [&] { open(rows); });
  }
}

TYPED_TEST(NumbersTest, FewOutliersCostNextToNothing) {
  using U = TypeParam;
  Random gen{16};
  const auto patterns = Patterns<U>();
  const auto bits = [&](std::string_view name) {
    const auto pattern =
      std::find_if(patterns.begin(), patterns.end(),
                   [&](const auto& one) { return one.name == name; });
    EXPECT_NE(patterns.end(), pattern);
    constexpr size_t kRows = 40 * kBlockRows;
    const auto values = pattern->make(kRows, gen);
    NumberWriter writer;
    Buffer bytes;
    writer.Write<U>({.values = values}, bytes);
    return 8.0 * static_cast<double>(bytes.size()) / kRows;
  };
  constexpr double kOutlier = 8 * sizeof(U) + 10;
  EXPECT_LT(bits("narrow above a few low values"), 4.1 + kOutlier / 150);
  EXPECT_LT(bits("ids with breaks"), 0.2 + kOutlier / 600);
  EXPECT_LT(bits("one bit in some blocks"), 0.05);
  if (sizeof(U) >= 4) {
    EXPECT_LT(bits("stretches of one step each"), 0.1);
  }
}

TYPED_TEST(NumbersTest, EveryBlockOfRisingValuesHasBounds) {
  using U = TypeParam;
  Random gen{18};
  constexpr size_t kRows = 30 * kBlockRows + 77;
  constexpr uint64_t kMost = std::numeric_limits<U>::max();
  for (const uint64_t rare : {40, 700, 5000}) {
    for (const auto& config : {NumberConfig{}, kThoroughNumbers}) {
      uint64_t at = 0;
      const auto values = Fill<U>(kRows, [&](size_t) {
        at += gen() % rare == 0 ? gen() % (kMost / (2 * kRows / rare) + 1)
              : sizeof(U) >= 4  ? 1
                                : 0;
        return at = std::min(at, kMost);
      });
      const WrittenNumbers<U> written{values, config};
      SCOPED_TRACE(testing::Message() << written.text << ", one in " << rare);
      if (!absl::StartsWith(written.text, "stride1") &&
          !absl::StartsWith(written.text, "delta")) {
        continue;
      }
      size_t found = 0;
      for (size_t block = 0; block != BlocksOf(kRows); ++block) {
        ValueRange<U> range;
        if (!written.numbers->Bounds(block, range)) {
          continue;
        }
        ++found;
        const size_t begin = block * kBlockRows;
        ASSERT_LE(range.least, values[begin]);
        ASSERT_GE(range.most, values[begin + RowsOf(block, kRows) - 1]);
      }
      EXPECT_LE(BlocksOf(kRows) - 1, found);
    }
  }
}

TYPED_TEST(NumbersTest, ARunFromTheFirstRowOfABlockToItsLastIsKnown) {
  using U = TypeParam;
  Random gen{19};
  constexpr size_t kRows = 60 * kBlockRows + 77;
  size_t checked = 0;
  for (const uint64_t longest : {2, 9, 40}) {
    for (const auto& config : {NumberConfig{}, kThoroughNumbers}) {
      std::vector<U> values;
      while (values.size() < kRows) {
        const size_t quarters = 1 + gen() % longest;
        values.insert(values.end(), quarters * kBlockRows / 4, Any<U>(gen));
      }
      values.resize(kRows);
      const WrittenNumbers<U> written{values, config};
      SCOPED_TRACE(written.text);
      if (!absl::StartsWith(written.text, "runs(")) {
        continue;
      }
      ++checked;
      for (size_t block = 0; block != BlocksOf(kRows); ++block) {
        const auto first = values.begin() + block * kBlockRows;
        const bool same = std::all_of(first, first + RowsOf(block, kRows),
                                      [&](U value) { return value == *first; });
        ValueRange<U> range;
        ASSERT_EQ(same, written.numbers->Bounds(block, range));
        if (same) {
          ASSERT_EQ(*first, range.least);
          ASSERT_EQ(*first, range.most);
        }
      }
    }
  }
  if (sizeof(U) >= 4) {
    EXPECT_LT(0, checked);
  }
}

TYPED_TEST(NumbersTest, OnlyBlocksWithExceptionsHaveNoBounds) {
  using U = TypeParam;
  Random gen{20};
  constexpr size_t kRows = 40 * kBlockRows + 77;
  constexpr U kUsual = 32;
  size_t checked = 0;
  for (const auto& config : {NumberConfig{}, kThoroughNumbers}) {
    auto values =
      Fill<U>(kRows, [&](size_t) { return kUsual + gen() % kUsual; });
    for (size_t block = 0; block < BlocksOf(kRows); block += 3) {
      values[block * kBlockRows + gen() % 77] =
        std::numeric_limits<U>::max() - static_cast<U>(gen() % 8);
    }
    const WrittenNumbers<U> written{values, config};
    SCOPED_TRACE(written.text);
    if (written.text != "packed+patch") {
      continue;
    }
    ++checked;
    for (size_t block = 0; block != BlocksOf(kRows); ++block) {
      ValueRange<U> range;
      ASSERT_EQ(block % 3 != 0, written.numbers->Bounds(block, range));
      if (block % 3 != 0) {
        ASSERT_LE(kUsual, range.least);
        ASSERT_GE(3 * kUsual, range.most);
      }
    }
  }
  EXPECT_LT(0, checked);
}

TEST(NumberIdsTest, TimeMachineAndCounterOfAnIdStandApart) {
  Random gen{17};
  constexpr size_t kRows = 40 * kBlockRows;
  const auto bits = [&](const std::vector<uint64_t>& values) {
    double least = 64;
    for (const auto& config : {NumberConfig{}, kThoroughNumbers}) {
      NumberWriter writer{config};
      Buffer bytes;
      writer.Write<uint64_t>({.values = values}, bytes);
      Check(values, {}, config, false, gen);
      least = std::min(least, 8.0 * static_cast<double>(bytes.size()) / kRows);
    }
    return least;
  };
  std::vector<uint64_t> snowflakes(kRows);
  std::vector<uint64_t> uuids(kRows);
  uint64_t time = 478'000'000'000;
  for (size_t i = 0; i != kRows; ++i) {
    time += gen() % 128;
    snowflakes[i] = time << 22 | (gen() % 32 * 7 + 3) << 12;
    uuids[i] = time << 16 | 7 << 12 | gen() % 4096;
  }
  EXPECT_LT(bits(snowflakes), 7 + 5 + 0.7);
  EXPECT_LT(bits(uuids), 7 + 12 + 0.7);
}

template<typename F>
class DecimalsTest : public ::testing::Test {};

using Floats = ::testing::Types<float, double>;
TYPED_TEST_SUITE(DecimalsTest, Floats);

TYPED_TEST(DecimalsTest, EveryFloatComesBackBitForBit) {
  using F = TypeParam;
  using U = std::conditional_t<sizeof(F) == 4, uint32_t, uint64_t>;
  Random gen{13};
  using Limits = std::numeric_limits<F>;
  const std::array<F, 10> odd{F{0},
                              -F{0},
                              Limits::infinity(),
                              -Limits::infinity(),
                              Limits::quiet_NaN(),
                              Limits::denorm_min(),
                              Limits::max(),
                              Limits::lowest(),
                              Limits::min(),
                              F{1}};
  const std::array<std::function<F(size_t)>, 8> shapes{
    [&](size_t) { return static_cast<F>(gen() % 100000) / F{100}; },
    [&](size_t) { return static_cast<F>(int64_t(gen() % 2000) - 1000) / 8; },
    [&](size_t) { return static_cast<F>(gen() % 5000) / F{3}; },
    [&](size_t) { return static_cast<F>(gen() % 1000000); },
    [&](size_t) { return std::bit_cast<F>(static_cast<U>(gen())); },
    [&](size_t i) {
      return i % 97 == 0 ? odd[gen() % odd.size()]
                         : static_cast<F>(gen() % 1000) / F{10};
    },
    [&](size_t) { return odd[gen() % odd.size()]; },
    [&](size_t i) { return static_cast<F>(i) * F{0.25}; },
  };
  std::string first;
  for (size_t shape = 0; shape != shapes.size(); ++shape) {
    for (const size_t rows :
         {size_t{1}, size_t{700}, size_t{1025}, size_t{30000}}) {
      std::vector<U> values(rows);
      for (size_t i = 0; i != rows; ++i) {
        values[i] = std::bit_cast<U>(shapes[shape](i));
      }
      for (const auto& config : {NumberConfig{}, kThoroughNumbers}) {
        SCOPED_TRACE(testing::Message()
                     << "shape " << shape << ", " << rows << " rows");
        std::string text;
        ASSERT_NO_FATAL_FAILURE(Check(values, {}, config, true, gen, &text));
        first = shape == 0 && first.empty() && rows == 30000 ? text : first;
      }
    }
  }
  EXPECT_TRUE(absl::StrContains(first, "dec")) << first;
}

TEST(NumberCursorTest, CopiesAnyRangeAndPicksAnyRows) {
  Random gen{14};
  for (const auto& pattern : Patterns<uint32_t>()) {
    const auto values = pattern.make(5000, gen);
    for (const auto& config : {NumberConfig{}, kThoroughNumbers}) {
      WrittenNumbers<uint32_t> written{values, config};
      SCOPED_TRACE(testing::Message() << pattern.name << ": " << written.text);
      NumberCursor<uint32_t> cursor{std::move(written.numbers)};
      for (int i = 0; i != 200; ++i) {
        const size_t first = gen() % values.size();
        const size_t count = gen() % (values.size() - first + 1);
        const auto expected = values.begin() + static_cast<ptrdiff_t>(first);
        std::vector<uint32_t> read(count);
        cursor.Copy(first, count, read.data());
        ASSERT_TRUE(std::equal(read.begin(), read.end(), expected));
        const auto* const range = cursor.Range(first, count, read.data());
        ASSERT_TRUE(std::equal(range, range + count, expected));
        const size_t block = gen() % BlocksOf(values.size());
        const size_t rows = RowsOf(block, values.size());
        std::vector<size_t> places(1 + gen() % (i % 2 == 0 ? 12 : 300));
        for (auto& place : places) {
          place = gen() % rows;
        }
        std::sort(places.begin(), places.end());
        size_t picked = 0;
        cursor.Pick(
          block, places.size(), [&](size_t k) { return places[k]; },
          [&](size_t k, uint32_t value) {
            picked += values[block * kBlockRows + places[k]] == value ? 1 : 0;
          });
        ASSERT_EQ(places.size(), picked) << "block " << block;
      }
    }
  }
}

}  // namespace
