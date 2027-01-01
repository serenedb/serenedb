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
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <array>
#include <limits>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/automaton/edit_distance.hpp"
#include "tests/iresearch/utils/memory/thread_allocated_bytes.hpp"

namespace {

using irs::JaroMetric;
using irs::TextUnit;

constexpr uint64_t kNoLimit = std::numeric_limits<uint64_t>::max();

struct Measure {
  irs::EditCosts costs;
  bool edits_swapped = true;

  void Distances(const irs::DistanceBatch& batch, const uint64_t* limits,
                 int64_t* out) const {
    if (edits_swapped) {
      irs::EditDistances(costs, batch, limits, out);
    } else {
      irs::AlignmentDistances(batch, limits, out);
    }
  }

  int64_t Distance(TextUnit unit, std::string_view a, std::string_view b,
                   uint64_t limit = kNoLimit) const {
    return edits_swapped ? irs::EditDistance(costs, unit, a, b, limit)
                         : irs::AlignmentDistance(unit, a, b, limit);
  }

  void Check(const irs::DistanceBatch& batch,
             const irs::DistanceCheck<int64_t>& check) const {
    if (edits_swapped) {
      irs::CheckEditDistances(costs, batch, check);
    } else {
      irs::CheckAlignmentDistances(batch, check);
    }
  }

  int64_t Reference(std::u32string_view a, std::u32string_view b) const {
    return tests::ReferenceEditDistance(costs, a, b, edits_swapped);
  }
};

constexpr Measure kMeasures[] = {
  {.costs = irs::kLevenshtein},
  {.costs = irs::kDamerauLevenshtein},
  {.costs = irs::kLcs},
  {.costs = irs::kDamerauLevenshtein, .edits_swapped = false},
};
constexpr JaroMetric kJaroMetrics[] = {JaroMetric::Jaro,
                                       JaroMetric::JaroWinkler};
constexpr TextUnit kUnits[] = {TextUnit::Byte, TextUnit::ByteToLower,
                               TextUnit::Character};

bool IsContinuation(char c) { return (static_cast<uint8_t>(c) & 0xC0) == 0x80; }

uint32_t DecodeOne(std::string_view text) {
  const auto byte = [&](size_t i) {
    return static_cast<uint32_t>(static_cast<uint8_t>(text[i]));
  };
  const auto low = [&](size_t i) { return byte(i) & 0x3F; };
  if (byte(0) < 0x80) {
    return byte(0);
  }
  if (text.size() == 2 && byte(0) >= 0xC2 && byte(0) < 0xE0) {
    return (byte(0) & 0x1F) << 6 | low(1);
  }
  if (text.size() == 3 && byte(0) >= 0xE0 && byte(0) < 0xF0) {
    const uint32_t c = (byte(0) & 0x0F) << 12 | low(1) << 6 | low(2);
    return c < 0x800 || (c >= 0xD800 && c < 0xE000) ? 0xFFFD : c;
  }
  if (text.size() == 4 && byte(0) >= 0xF0 && byte(0) < 0xF5) {
    const uint32_t c =
      (byte(0) & 0x07) << 18 | low(1) << 12 | low(2) << 6 | low(3);
    return c < 0x10000 || c > 0x10FFFF ? 0xFFFD : c;
  }
  return 0xFFFD;
}

std::u32string Units(TextUnit unit, std::string_view text) {
  std::u32string out;
  for (size_t at = 0; at < text.size();) {
    size_t length = 1;
    if (unit == TextUnit::Byte) {
      out.push_back(static_cast<uint8_t>(text[at]));
    } else if (unit == TextUnit::ByteToLower) {
      out.push_back(static_cast<uint8_t>(absl::ascii_tolower(text[at])));
    } else {
      while (at + length < text.size() && IsContinuation(text[at + length])) {
        ++length;
      }
      if (!IsContinuation(text[at])) {
        out.push_back(DecodeOne(text.substr(at, length)));
      }
    }
    at += length;
  }
  return out;
}

int64_t Limited(int64_t distance, uint64_t limit) {
  return distance != irs::kImpossible && static_cast<uint64_t>(distance) > limit
           ? static_cast<int64_t>(limit + 1)
           : distance;
}

double ReferenceJaro(JaroMetric metric, std::u32string_view p,
                     std::u32string_view t) {
  if (p.empty() || t.empty()) {
    return 0;
  }
  const auto bound = std::max<int64_t>(
    static_cast<int64_t>(std::max(p.size(), t.size())) / 2 - 1, 0);
  std::vector<bool> p_matched(p.size());
  std::u32string t_matched;
  for (int64_t j = 0; j < static_cast<int64_t>(t.size()); ++j) {
    const int64_t last =
      std::min<int64_t>(static_cast<int64_t>(p.size()) - 1, j + bound);
    for (int64_t i = std::max<int64_t>(0, j - bound); i <= last; ++i) {
      if (!p_matched[i] && p[i] == t[j]) {
        p_matched[i] = true;
        t_matched.push_back(t[j]);
        break;
      }
    }
  }
  if (t_matched.empty()) {
    return 0;
  }
  size_t seen = 0;
  size_t transpositions = 0;
  for (size_t i = 0; i < p.size(); ++i) {
    if (p_matched[i]) {
      transpositions += p[i] != t_matched[seen++];
    }
  }
  const auto common = static_cast<double>(t_matched.size());
  double similarity = common / static_cast<double>(p.size());
  similarity += common / static_cast<double>(t.size());
  similarity += (common - static_cast<double>(transpositions / 2)) / common;
  similarity /= 3.0;
  size_t prefix = 0;
  while (prefix < std::min<size_t>({p.size(), t.size(), 4}) &&
         p[prefix] == t[prefix]) {
    ++prefix;
  }
  return metric == JaroMetric::JaroWinkler && similarity > 0.7
           ? similarity + static_cast<double>(prefix) * 0.1 * (1.0 - similarity)
           : similarity;
}

int64_t ReferenceHamming(std::u32string_view a, std::u32string_view b) {
  if (a.size() != b.size()) {
    return irs::kImpossible;
  }
  int64_t different = 0;
  for (size_t i = 0; i < a.size(); ++i) {
    different += a[i] != b[i];
  }
  return different;
}

double ReferenceJaccard(std::u32string_view a, std::u32string_view b) {
  const std::set<char32_t> x(a.begin(), a.end());
  const std::set<char32_t> y(b.begin(), b.end());
  size_t common = 0;
  for (const char32_t c : x) {
    common += y.contains(c);
  }
  const size_t all = x.size() + y.size() - common;
  return all == 0 ? 1 : static_cast<double>(common) / static_cast<double>(all);
}

const std::vector<std::string> kIdeographs = [] {
  std::vector<std::string> ideographs;
  for (int i = 0; i < 200; ++i) {
    ideographs.push_back({'\xF0', '\xA0', static_cast<char>(0x80 | i >> 6),
                          static_cast<char>(0x80 | (i & 0x3F))});
  }
  return ideographs;
}();
const std::vector<std::vector<std::string>> kAlphabets = {
  kIdeographs,
  {"a", "b"},
  {"a", "A", "b", "B", "@", "[", "z", "Z", "\xC3\x9A"},
  {"a", "b", "c", "d", "e", "f", "g", " "},
  {"a", "b", "\xC3\xA9", "\xC3\xBC"},
  {"\xD0\xB4", "\xD0\xB0", "\xD0\xBE", " "},
  {"\xE4\xB8\xAD", "\xE6\x96\x87", "\xE6\x97\xA5"},
  {"\xE0\xA4\x95", "\xE0\xA4\xBE", "\xE0\xA4\xA8", " "},
  {"a", "\xF0\x9F\x98\x80", "\xF0\x9F\x98\x81", "\xC3\xA9"},
  {"a", "\xFF", "\xE4\xB8", "\x80", "\xC3", "\xC3\xA9", "\xED\xA0\x80",
   "\xC0\x80", std::string(1, '\0')},
  {"a", "b", "c", "\xF0\x9F\x98\x80", "\xF0\x9F\x98\x81", "\xF0\x9F\x98",
   "\xF4\x90\x80\x80", "\xF0\x80\x80\x80", "\xE6\x96\x87", "\xD0\xB4"},
};
constexpr size_t kLengths[] = {0,   1,   7,   8,   9,   11,  12, 13, 15,
                               16,  17,  31,  32,  33,  63,  64, 65, 127,
                               128, 129, 191, 192, 193, 255, 257};

class Text {
 public:
  explicit Text(std::string_view text)
    : _data{std::make_unique<char[]>(text.size())} {
    std::copy(text.begin(), text.end(), _data.get());
    _value = duckdb::string_t{std::string_view{_data.get(), text.size()}};
  }

  const duckdb::string_t& Value() const { return _value; }

 private:
  std::unique_ptr<char[]> _data;
  duckdb::string_t _value;
};

struct Sizes {
  size_t least = 0;
  size_t most;
  size_t rows = 100;
  size_t edits = 0;
};

struct Draws {
  std::mt19937_64 rng;

  size_t Below(size_t end) { return rng() % end; }

  std::vector<uint64_t> Limits(size_t count, size_t most) {
    std::vector<uint64_t> limits(count);
    for (auto& limit : limits) {
      limit = Below(8) == 0    ? kNoLimit
              : Below(16) == 0 ? uint64_t{1} << Below(64)
                               : Below(most + 1);
    }
    return limits;
  }

  irs::EditCosts Costs() {
    constexpr int64_t kScales[] = {1, 1, 60, 100'000'000};
    const int64_t scale = kScales[Below(std::size(kScales))];
    const auto cost = [&](size_t end) {
      return Below(8) == 0 ? irs::kNotAllowed
                           : static_cast<int64_t>(Below(end)) * scale;
    };
    irs::EditCosts costs{
      .insertion = cost(5), .deletion = cost(5), .substitution = cost(9)};
    if (Below(3) == 0) {
      costs = {.insertion = scale, .deletion = scale, .substitution = cost(3)};
    }
    if (costs.insertion != irs::kNotAllowed &&
        costs.deletion != irs::kNotAllowed && Below(2) == 0) {
      costs.swap = (costs.insertion + costs.deletion + 1) / 2 +
                   static_cast<int64_t>(Below(3)) * scale;
    }
    return costs;
  }

  size_t Length(const Sizes& sizes) {
    if (sizes.least != 0) {
      return sizes.least + Below(sizes.most - sizes.least + 1);
    }
    const size_t size = Below(3) == 0
                          ? kLengths[Below(std::size(kLengths))]
                          : Below(Below(2) == 0 ? 24 : sizes.most + 1);
    return std::min(size, sizes.most);
  }

  std::string String(const std::vector<std::string>& alphabet, size_t size) {
    std::string out;
    for (size_t i = 0; i < size; ++i) {
      out += alphabet[Below(alphabet.size())];
    }
    return out;
  }

  std::string Edited(const std::vector<std::string>& alphabet,
                     std::string text) {
    const size_t most = Below(4) == 0 ? 1 + text.size() / 8 : 8;
    for (size_t edits = Below(most); edits != 0; --edits) {
      const size_t at = Below(text.size() + 1);
      const auto& piece = alphabet[Below(alphabet.size())];
      switch (Below(3)) {
        case 0:
          text.insert(at, piece);
          break;
        case 1:
          text.erase(at, 1 + Below(3));
          break;
        default:
          text.replace(at, 1, piece);
      }
    }
    return text;
  }

  std::string Alike(const std::vector<std::string>& alphabet, std::string text,
                    size_t most) {
    const auto start_from = [&](size_t at) {
      while (at < text.size() && IsContinuation(text[at])) {
        ++at;
      }
      return at;
    };
    for (size_t edits = Below(most + 1); edits != 0; --edits) {
      const size_t at = start_from(Below(text.size() + 1));
      const size_t size = at == text.size() ? 0 : start_from(at + 1) - at;
      const std::string character = text.substr(at, size);
      const auto& piece = alphabet[Below(alphabet.size())];
      switch (Below(4)) {
        case 0:
          text.insert(at, piece);
          break;
        case 1:
          text.erase(at, size);
          break;
        case 2:
          text.replace(at, size, piece);
          break;
        default:
          text.erase(at, size);
          text.insert(start_from(std::min(at + 1, text.size())), character);
      }
    }
    return text;
  }
};

struct Batch {
  bool constant;
  bool flat;
  std::vector<Text> texts;
  std::vector<duckdb::string_t> a;
  std::vector<duckdb::string_t> b;
  std::vector<uint32_t> first;
  std::vector<uint32_t> rows;

  Batch(Draws& draws, const Sizes& sizes)
    : constant{draws.Below(2) == 0}, flat{draws.Below(2) == 0} {
    const auto& alphabet = kAlphabets[draws.Below(kAlphabets.size())];
    const auto& other = draws.Below(4) == 0
                          ? kAlphabets[draws.Below(kAlphabets.size())]
                          : alphabet;
    const size_t count = 1 + draws.Below(sizes.rows);
    std::string x = draws.String(alphabet, draws.Length(sizes));
    for (size_t i = 0; i < count; ++i) {
      if (!constant) {
        x = draws.String(alphabet, draws.Length(sizes));
      }
      const std::string y = [&] {
        if (sizes.edits != 0) {
          return draws.Alike(alphabet, x, sizes.edits);
        }
        switch (draws.Below(3)) {
          case 0:
            return draws.String(other, draws.Length(sizes));
          case 1:
            return draws.String(alphabet, Units(TextUnit::Character, x).size());
          default:
            return draws.Edited(other, x);
        }
      }();
      a.push_back(texts.emplace_back(x).Value());
      b.push_back(texts.emplace_back(y).Value());
      if (flat || draws.Below(8) != 0) {
        rows.push_back(static_cast<uint32_t>(i));
      }
    }
    first.resize(count, 0);
  }

  irs::DistanceBatch Of(TextUnit unit) const {
    return {
      .unit = unit,
      .a = {.data = a.data(),
            .sel = constant ? first.data() : nullptr,
            .constant = constant},
      .b = {.data = b.data(), .sel = nullptr, .constant = false},
      .rows = flat ? nullptr : rows.data(),
      .count = rows.size(),
      .context = nullptr,
    };
  }

  std::string Describe(uint32_t row) const {
    return absl::StrCat("row ", row, " of ", a.size(),
                        constant ? ", constant" : ", columns",
                        flat ? ", flat" : "", ", sizes ", a[row].GetSize(),
                        " and ", b[row].GetSize());
  }
};

class StringDistanceTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() final {
    if (GetParam() && !irs::HasAvx512()) {
      GTEST_SKIP() << "no AVX-512";
    }
    if (!GetParam()) {
      irs::gCpuFeatures = {};
    }
  }

  void TearDown() final { irs::gCpuFeatures = _features; }

  template<typename F>
  void ForEachBatch(size_t rounds, const Sizes& sizes, F&& f) {
    constexpr Sizes kInlined{.most = 12};
    Draws draws{.rng = std::mt19937_64{rounds + sizes.most}};
    for (size_t round = 0; round < rounds && !HasFailure(); ++round) {
      const bool inlined = sizes.least == 0 && draws.Below(3) == 0;
      const Batch batch{draws, inlined ? kInlined : sizes};
      for (const auto unit : kUnits) {
        f(draws, batch, batch.Of(unit));
      }
    }
  }

 private:
  const irs::CpuFeatures _features = irs::gCpuFeatures;
};

INSTANTIATE_TEST_SUITE_P(simd, StringDistanceTest, ::testing::Bool(),
                         [](const auto& info) {
                           return info.param ? "avx512" : "baseline";
                         });

void ExpectReference(const Measure& measure, const Batch& strings,
                     const irs::DistanceBatch& batch,
                     const std::vector<uint64_t>& limits) {
  std::vector<int64_t> out(strings.a.size(), -2);
  std::vector<int64_t> limited(strings.a.size(), -2);
  measure.Distances(batch, nullptr, out.data());
  measure.Distances(batch, limits.data(), limited.data());
  for (const uint32_t row : strings.rows) {
    const auto a = batch.a[row].AsView();
    const auto b = batch.b[row].AsView();
    const int64_t exact =
      measure.Reference(Units(batch.unit, a), Units(batch.unit, b));
    SCOPED_TRACE(
      absl::StrCat(strings.Describe(row), ", limit ", limits[row], ", costs ",
                   measure.costs.insertion, " ", measure.costs.deletion, " ",
                   measure.costs.substitution, " ", measure.costs.swap));
    ASSERT_EQ(exact, out[row]);
    ASSERT_EQ(Limited(exact, limits[row]), limited[row]);
    ASSERT_EQ(exact, measure.Distance(batch.unit, a, b));
    ASSERT_EQ(Limited(exact, limits[row]),
              measure.Distance(batch.unit, a, b, limits[row]));
  }
}

TEST_P(StringDistanceTest, edit_distances_match_a_reference) {
  ForEachBatch(
    25, {.most = 300},
    [](Draws& draws, const Batch& strings, const irs::DistanceBatch& batch) {
      const auto limits = draws.Limits(strings.a.size(), 40);
      for (const auto& measure : kMeasures) {
        ExpectReference(measure, strings, batch, limits);
      }
    });
}

TEST_P(StringDistanceTest, strings_a_few_edits_apart_match_a_reference) {
  const auto matches = [](size_t most) {
    return [most](Draws& draws, const Batch& strings,
                  const irs::DistanceBatch& batch) {
      const auto limits = draws.Limits(strings.a.size(), most);
      for (const auto& measure : kMeasures) {
        ExpectReference(measure, strings, batch, limits);
      }
    };
  };
  ForEachBatch(40, {.least = 40, .most = 130, .rows = 20, .edits = 5},
               matches(6));
  ForEachBatch(12, {.least = 100, .most = 260, .rows = 40, .edits = 60},
               matches(70));
  ForEachBatch(8, {.least = 260, .most = 600, .rows = 5, .edits = 20},
               matches(16));
  ForEachBatch(8, {.least = 260, .most = 600, .rows = 5, .edits = 120},
               matches(180));
  ForEachBatch(2, {.least = 1500, .most = 2500, .rows = 4, .edits = 300},
               matches(60));
}

TEST_P(StringDistanceTest, edit_distances_of_any_costs_match_a_reference) {
  ForEachBatch(
    100, {.most = 150},
    [](Draws& draws, const Batch& strings, const irs::DistanceBatch& batch) {
      const Measure measure{.costs = draws.Costs()};
      const int64_t most = irs::LargestEditDistance(measure.costs, 20, 20);
      ExpectReference(
        measure, strings, batch,
        draws.Limits(strings.a.size(), static_cast<size_t>(most)));
      Measure mirrored = measure;
      std::swap(mirrored.costs.insertion, mirrored.costs.deletion);
      irs::DistanceBatch swapped = batch;
      std::swap(swapped.a, swapped.b);
      std::vector<int64_t> distances(strings.a.size(), -2);
      std::vector<int64_t> mirrored_distances(strings.a.size(), -2);
      measure.Distances(batch, nullptr, distances.data());
      mirrored.Distances(swapped, nullptr, mirrored_distances.data());
      ASSERT_EQ(distances, mirrored_distances);
    });
}

TEST_P(StringDistanceTest, strings_with_nothing_in_common_are_furthest_apart) {
  Draws draws{.rng = std::mt19937_64{20}};
  for (size_t round = 0; round < 2000; ++round) {
    const auto costs = draws.Costs();
    const std::string a(draws.Below(20), 'a');
    const std::string b(draws.Below(20), 'b');
    const int64_t distance = irs::EditDistance(costs, TextUnit::Byte, a, b);
    if (distance != irs::kImpossible) {
      ASSERT_EQ(irs::LargestEditDistance(costs, a.size(), b.size()), distance)
        << a.size() << " and " << b.size() << ", costs " << costs.insertion
        << " " << costs.deletion << " " << costs.substitution << " "
        << costs.swap;
    }
  }
}

TEST_P(StringDistanceTest, long_edit_distances_match_a_reference) {
  const Sizes sizes{.least = 500, .most = 1000, .rows = 3};
  ForEachBatch(
    7, sizes,
    [](Draws& draws, const Batch& strings, const irs::DistanceBatch& batch) {
      for (const auto& measure : kMeasures) {
        std::vector<int64_t> exact(strings.a.size(), -2);
        measure.Distances(batch, nullptr, exact.data());
        for (const uint32_t row : strings.rows) {
          ASSERT_EQ(measure.Reference(Units(batch.unit, batch.a[row].AsView()),
                                      Units(batch.unit, batch.b[row].AsView())),
                    exact[row])
            << strings.Describe(row);
        }
        for (const size_t most : {3, 12, 70, 300, 1500}) {
          const auto limits = draws.Limits(strings.a.size(), most);
          std::vector<int64_t> limited(strings.a.size(), -2);
          measure.Distances(batch, limits.data(), limited.data());
          for (const uint32_t row : strings.rows) {
            ASSERT_EQ(Limited(exact[row], limits[row]), limited[row])
              << strings.Describe(row) << ", limit " << limits[row];
            ASSERT_EQ(limited[row],
                      measure.Distance(batch.unit, batch.a[row].AsView(),
                                       batch.b[row].AsView(), limits[row]))
              << strings.Describe(row) << ", limit " << limits[row];
          }
        }
      }
    });
}

TEST_P(StringDistanceTest,
       long_edit_distances_of_other_costs_match_a_reference) {
  constexpr Measure kOtherCosts[] = {
    {.costs = {.insertion = 2, .deletion = 2, .substitution = 3}},
    {.costs = {.insertion = 2, .deletion = 3, .substitution = 4}},
    {.costs = {.insertion = 2, .deletion = 2, .substitution = 3, .swap = 3}},
  };
  Draws draws{.rng = std::mt19937_64{1'200}};
  for (const auto& alphabet : {kAlphabets[0], kAlphabets[3], kAlphabets[5]}) {
    const std::string a = draws.String(alphabet, 1'200);
    const std::string b = draws.Alike(alphabet, a, 300);
    for (const auto& measure : kOtherCosts) {
      EXPECT_EQ(measure.Reference(Units(TextUnit::Character, a),
                                  Units(TextUnit::Character, b)),
                measure.Distance(TextUnit::Character, a, b));
    }
  }
}

TEST_P(StringDistanceTest, long_strings_in_another_case_are_no_edits_apart) {
  Draws draws{.rng = std::mt19937_64{2'000}};
  for (const size_t size : {70, 300, 2'000}) {
    const std::string lower = draws.String(kAlphabets[3], size);
    const std::string upper = absl::AsciiStrToUpper(lower);
    for (const auto& measure : kMeasures) {
      for (const uint64_t limit : {uint64_t{3}, uint64_t{100}, kNoLimit}) {
        EXPECT_EQ(0,
                  measure.Distance(TextUnit::ByteToLower, lower, upper, limit));
      }
    }
  }
}

TEST_P(StringDistanceTest, a_limit_holds_wherever_long_strings_exceed_it) {
  ForEachBatch(
    12, {.least = 130, .most = 700, .rows = 100, .edits = 100},
    [](Draws&, const Batch& strings, const irs::DistanceBatch& batch) {
      for (const auto& measure : kMeasures) {
        std::vector<int64_t> exact(strings.a.size(), -2);
        measure.Distances(batch, nullptr, exact.data());
        for (const uint64_t limit : {5, 10, 30, 62}) {
          const std::vector<uint64_t> limits(strings.a.size(), limit);
          std::vector<int64_t> limited(strings.a.size(), -2);
          measure.Distances(batch, limits.data(), limited.data());
          for (const uint32_t row : strings.rows) {
            ASSERT_EQ(Limited(exact[row], limit), limited[row])
              << strings.Describe(row) << ", limit " << limit;
          }
        }
      }
    });
}

TEST_P(StringDistanceTest, a_character_ends_where_the_next_one_starts) {
  const std::string emoji = "\xF0\x9F\x98\x80";
  const std::string endless = "\xC3" + std::string(3000, '\x80');
  const std::string replaced = "\xEF\xBF\xBD";
  for (const std::string_view end : {"", "x", "\xF0\x9F\x98"}) {
    const std::string a = absl::StrCat("x", endless, emoji, "y", end);
    const std::string b =
      absl::StrCat("x", replaced, emoji, "y", end.size() > 1 ? replaced : end);
    for (const auto& measure : kMeasures) {
      EXPECT_EQ(0, measure.Distance(TextUnit::Character, a, b)) << end.size();
      EXPECT_EQ(1, measure.Distance(TextUnit::Character, a + "z", b));
    }
    EXPECT_EQ(0, irs::EditDistance(irs::kHamming, TextUnit::Character, a, b));
    for (const auto metric : kJaroMetrics) {
      EXPECT_EQ(1, irs::JaroSimilarity(metric, TextUnit::Character, a, b));
    }
    const Text x{a};
    const Text y{b};
    double overlap = 0;
    irs::JaccardSimilarities(
      {.unit = TextUnit::Character,
       .a = {.data = &x.Value(), .sel = nullptr, .constant = false},
       .b = {.data = &y.Value(), .sel = nullptr, .constant = false},
       .rows = nullptr,
       .count = 1,
       .context = nullptr},
      &overlap);
    EXPECT_EQ(1, overlap);
  }
}

TEST_P(StringDistanceTest, limits_hold_beside_an_endless_character) {
  const std::string endless = "\xC3" + std::string(1'000'000, '\x80');
  Draws draws{.rng = std::mt19937_64{1'000'000}};
  for (const size_t size : {300, 1'500, 5'000, 20'000}) {
    const std::string text = draws.String(kAlphabets[3], size);
    std::string edited = text;
    edited[size / 2] = '!';
    const std::string other(size, '#');
    for (const bool leads : {false, true}) {
      const std::vector<Text> texts = [&] {
        std::vector<Text> all;
        for (const auto& end : {text, edited, other}) {
          all.emplace_back(leads ? endless + end : end + endless);
        }
        return all;
      }();
      const std::vector<duckdb::string_t> a(2, texts[0].Value());
      const std::vector<duckdb::string_t> b{texts[1].Value(), texts[2].Value()};
      const std::vector<uint32_t> first(2, 0);
      for (const uint64_t limit : {2, 10, 60, 100}) {
        const std::vector<uint64_t> limits(2, limit);
        for (const bool constant : {false, true}) {
          for (const auto& measure : kMeasures) {
            SCOPED_TRACE(absl::StrCat(size, " characters, limit ", limit,
                                      ", constant ", constant, ", leads ",
                                      leads));
            std::vector<int64_t> out(2, -2);
            measure.Distances(
              {.unit = TextUnit::Character,
               .a = {.data = a.data(),
                     .sel = constant ? first.data() : nullptr,
                     .constant = constant},
               .b = {.data = b.data(), .sel = nullptr, .constant = false},
               .rows = nullptr,
               .count = b.size(),
               .context = nullptr},
              limits.data(), out.data());
            EXPECT_EQ(measure.costs.substitution == 1 ? 1 : 2, out[0]);
            EXPECT_EQ(limit + 1, out[1]);
          }
        }
      }
    }
  }
}

void ExpectLimited(const Measure& measure, const std::string& a,
                   const std::string& b, int64_t exact, uint64_t limit) {
  SCOPED_TRACE(absl::StrCat("sizes ", a.size(), " and ", b.size(), ", exact ",
                            exact, ", limit ", limit, ", substitution ",
                            measure.costs.substitution, ", swap ",
                            measure.costs.swap));
  const Text x{a};
  const Text y{b};
  const uint32_t first = 0;
  for (const bool constant : {false, true}) {
    int64_t distance = -2;
    measure.Distances(
      {.unit = TextUnit::Character,
       .a = {.data = &x.Value(),
             .sel = constant ? &first : nullptr,
             .constant = constant},
       .b = {.data = &y.Value(), .sel = nullptr, .constant = false},
       .rows = nullptr,
       .count = 1,
       .context = nullptr},
      &limit, &distance);
    EXPECT_EQ(Limited(exact, limit), distance) << "constant " << constant;
  }
  EXPECT_EQ(Limited(exact, limit),
            measure.Distance(TextUnit::Character, a, b, limit));
}

TEST_P(StringDistanceTest, characters_added_in_front_count_within_a_limit) {
  Draws draws{.rng = std::mt19937_64{800}};
  for (const auto& alphabet : {kAlphabets[3], kAlphabets[5], kAlphabets[6]}) {
    const std::string text = draws.String(alphabet, 800);
    std::string longer = text;
    for (int64_t added = 1; added <= 12; ++added) {
      longer.insert(0, "\xC3\xB6");
      for (uint64_t limit = 1; limit <= 14; ++limit) {
        for (const auto& measure : kMeasures) {
          ExpectLimited(measure, text, longer, added, limit);
        }
      }
    }
  }
}

TEST_P(StringDistanceTest, a_front_replaced_by_an_end_counts_within_a_limit) {
  Draws draws{.rng = std::mt19937_64{300}};
  for (const auto& alphabet : {kAlphabets[0], kAlphabets[3], kAlphabets[5]}) {
    for (const size_t front : {1, 2, 4, 7, 12, 24}) {
      for (size_t gap = 0; gap <= 4; ++gap) {
        const std::string common = draws.String(alphabet, 300);
        const std::string a =
          absl::StrCat(draws.String(alphabet, front), common, "\xC3\xA9");
        const std::string b =
          absl::StrCat(common, "\xC3\xA9", draws.String(alphabet, front + gap));
        for (const auto& measure : kMeasures) {
          const int64_t exact = measure.Reference(
            Units(TextUnit::Character, a), Units(TextUnit::Character, b));
          for (const int64_t limit : {exact - 1, exact, exact + 2}) {
            ExpectLimited(measure, a, b, exact, static_cast<uint64_t>(limit));
            ExpectLimited(measure, b, a, exact, static_cast<uint64_t>(limit));
          }
        }
      }
    }
  }
}

TEST_P(StringDistanceTest, edits_only_near_the_start_stay_within_the_limit) {
  struct Shape {
    size_t size;
    size_t step;
    uint64_t limit;
  };
  constexpr Shape kShapes[] = {
    {1'180, 27, 96}, {1'200, 19, 69}, {1'760, 35, 117}, {1'900, 32, 65},
    {2'040, 25, 90}, {2'440, 36, 74}, {2'880, 30, 107},
  };
  Draws draws{.rng = std::mt19937_64{1'180}};
  for (const auto& shape : kShapes) {
    const std::string text = draws.String(kAlphabets[3], shape.size);
    for (const auto& measure : kMeasures) {
      const bool replaces = measure.costs.substitution == 1;
      const size_t edits = replaces ? 36 : 24;
      std::string edited = text;
      for (size_t i = 0; i < edits; ++i) {
        edited[i * shape.step] = '#';
      }
      edited.back() = '#';
      const auto replaced = static_cast<int64_t>(edits + 1);
      ExpectLimited(measure, text, edited, replaces ? replaced : 2 * replaced,
                    shape.limit);
    }
  }
}

TEST_P(StringDistanceTest,
       a_limit_of_any_size_holds_for_a_string_and_its_start) {
  constexpr std::string_view kStarts[] = {"Jos", "Ann", "Eva", "\xC3\xA9"};
  constexpr std::string_view kStrings[] = {"Jos\xC3\xA9", "Anna", "Eva",
                                           "\xC3\xA9\xC3\xA9"};
  const std::vector<int64_t> exact{1, 1, 0, 1};
  const std::vector<Text> starts{std::begin(kStarts), std::end(kStarts)};
  const std::vector<Text> strings{std::begin(kStrings), std::end(kStrings)};
  std::vector<duckdb::string_t> a;
  std::vector<duckdb::string_t> b;
  for (size_t row = 0; row < exact.size(); ++row) {
    a.push_back(starts[row].Value());
    b.push_back(strings[row].Value());
  }
  for (size_t shift = 0; shift < 64; ++shift) {
    const std::vector<uint64_t> limits(exact.size(), uint64_t{1} << shift);
    for (const auto& measure : kMeasures) {
      std::vector<int64_t> out(exact.size(), -2);
      measure.Distances(
        {.unit = TextUnit::Character,
         .a = {.data = a.data(), .sel = nullptr, .constant = false},
         .b = {.data = b.data(), .sel = nullptr, .constant = false},
         .rows = nullptr,
         .count = exact.size(),
         .context = nullptr},
        limits.data(), out.data());
      EXPECT_EQ(exact, out) << "limit " << limits[0];
    }
  }
}

TEST_P(StringDistanceTest, very_long_edit_distances_match_a_reference) {
  Draws draws{.rng = std::mt19937_64{40'000}};
  const std::string a = draws.String(kIdeographs, 40'000);
  const std::string b = draws.String(kIdeographs, 70);
  for (const auto& measure : kMeasures) {
    EXPECT_EQ(measure.Reference(Units(TextUnit::Character, a),
                                Units(TextUnit::Character, b)),
              measure.Distance(TextUnit::Character, a, b));
    EXPECT_EQ(40'000, measure.Distance(TextUnit::Character, a, ""));
  }
}

TEST_P(StringDistanceTest, rare_characters_of_long_strings_are_found) {
  constexpr size_t kSize = 40'000;
  Draws draws{.rng = std::mt19937_64{kSize}};
  for (const size_t distinct : {300, 3'000}) {
    for (const size_t edits : {200, 5'000}) {
      std::string a;
      std::string b;
      int64_t inserted = 0;
      int64_t replaced = 0;
      for (size_t i = 0; i < kSize; ++i) {
        const size_t c = 0x4E00 + draws.Below(distinct);
        const char character[] = {static_cast<char>(0xE0 | c >> 12),
                                  static_cast<char>(0x80 | (c >> 6 & 0x3F)),
                                  static_cast<char>(0x80 | (c & 0x3F))};
        const std::string_view added{character, sizeof(character)};
        absl::StrAppend(&a, added);
        if (draws.Below(kSize) >= edits) {
          absl::StrAppend(&b, added);
        } else if (draws.Below(2) == 0) {
          absl::StrAppend(&b, "#");
          ++replaced;
        } else {
          absl::StrAppend(&b, "#", added);
          ++inserted;
        }
      }
      const std::string run(100, 'Z');
      absl::StrAppend(&a, run, "Z");
      absl::StrAppend(&b, run, "#");
      ++replaced;
      for (const auto& measure : kMeasures) {
        SCOPED_TRACE(absl::StrCat(distinct, " characters, ", inserted,
                                  " inserted, ", replaced, " replaced"));
        const int64_t exact =
          inserted + (measure.costs.substitution == 1 ? 1 : 2) * replaced;
        EXPECT_EQ(exact, measure.Distance(TextUnit::Character, a, b));
        EXPECT_EQ(exact, measure.Distance(TextUnit::Character, b, a));
        for (const int64_t limit : {exact / 3, exact - 1, exact, 2 * exact}) {
          ExpectLimited(measure, a, b, exact, static_cast<uint64_t>(limit));
        }
      }
    }
  }
}

TEST_P(StringDistanceTest, distances_up_to_the_largest_integer_are_exact) {
  constexpr int64_t kLarge = int64_t{1} << 40;
  constexpr size_t kSize = (size_t{1} << 22) + 1;
  constexpr int64_t kLargest = std::numeric_limits<int64_t>::max();
  const std::string a(kSize, 'a');
  const std::string b(kSize, 'b');
  const auto expect = [](const irs::EditCosts& costs, const std::string& from,
                         const std::string& to, int64_t distance) {
    const Text x{from};
    const Text y{to};
    int64_t out = -2;
    irs::EditDistances(
      costs,
      {.unit = TextUnit::Byte,
       .a = {.data = &x.Value(), .sel = nullptr, .constant = false},
       .b = {.data = &y.Value(), .sel = nullptr, .constant = false},
       .rows = nullptr,
       .count = 1,
       .context = nullptr},
      nullptr, &out);
    EXPECT_EQ(distance, out);
    EXPECT_EQ(distance, irs::EditDistance(costs, TextUnit::Byte, from, to));
  };
  constexpr int64_t kTotal = static_cast<int64_t>(kSize) * kLarge;
  expect({.insertion = kLarge, .deletion = kLarge, .substitution = kLarge}, a,
         "", kTotal);
  expect({.insertion = kLarge, .deletion = kLarge, .substitution = 1}, a, "",
         kTotal);
  expect({.insertion = 1, .deletion = 4 * kLarge, .substitution = 2}, "", a,
         kSize);
  expect({.insertion = kLarge}, "", a, kTotal);
  expect({.insertion = kLarge}, a, "", irs::kImpossible);
  expect({.insertion = kLarge}, "", "", 0);
  expect({.insertion = kLarge, .substitution = 1}, "b", a, kTotal - kLarge + 1);
  expect({.substitution = kLarge}, a, b, kTotal);
  constexpr int64_t kDeletion = 3 * (int64_t{1} << 61);
  expect({.insertion = 1,
          .deletion = kDeletion,
          .substitution = 1,
          .swap = kDeletion / 2 + 1},
         "BxyzA", "AuvB", kDeletion + 4);
  expect({.insertion = 1, .substitution = 1, .swap = 2}, "BxyA", "AB",
         irs::kImpossible);
  EXPECT_EQ(kTotal,
            irs::LargestEditDistance({.substitution = kLarge}, kSize, kSize));
  EXPECT_EQ(kLargest,
            irs::LargestEditDistance({.insertion = kLarge, .deletion = kLarge},
                                     kSize, kSize));
}

TEST_P(StringDistanceTest, jaro_similarities_equal_a_reference) {
  ForEachBatch(
    250, {.most = 200},
    [](Draws& draws, const Batch& strings, const irs::DistanceBatch& batch) {
      for (const auto metric : kJaroMetrics) {
        std::vector<double> out(strings.a.size(), -1);
        std::vector<double> cutoffs(strings.a.size());
        for (auto& cutoff : cutoffs) {
          cutoff = draws.Below(20) == 0
                     ? std::numeric_limits<double>::quiet_NaN()
                     : static_cast<double>(draws.Below(6)) * 0.25;
        }
        const bool limited = draws.Below(2) == 0;
        irs::JaroSimilarities(metric, batch, limited ? cutoffs.data() : nullptr,
                              out.data());
        for (const uint32_t row : strings.rows) {
          const auto a = batch.a[row].AsView();
          const auto b = batch.b[row].AsView();
          const double exact =
            ReferenceJaro(metric, Units(batch.unit, a), Units(batch.unit, b));
          const double cut = exact >= cutoffs[row] ? exact : 0;
          ASSERT_EQ(limited ? cut : exact, out[row])
            << strings.Describe(row) << ", cutoff " << cutoffs[row];
          ASSERT_EQ(exact, irs::JaroSimilarity(metric, batch.unit, a, b))
            << strings.Describe(row);
          ASSERT_EQ(cut,
                    irs::JaroSimilarity(metric, batch.unit, a, b, cutoffs[row]))
            << strings.Describe(row) << ", cutoff " << cutoffs[row];
        }
      }
    });
}

TEST_P(StringDistanceTest, checks_compare_the_measure_with_the_bound) {
  const auto matches = [](Draws& draws, const Batch& strings,
                          const irs::DistanceBatch& batch) {
    const size_t size = strings.a.size();
    const auto answers = std::make_unique<bool[]>(size);
    const auto kind =
      draws.Below(2) == 0 ? irs::CheckKind::AsClose : irs::CheckKind::Equal;
    const bool negated = draws.Below(2) == 0;
    std::vector<int64_t> distances(size);
    std::vector<int64_t> bounds(size);
    for (const auto& measure : kMeasures) {
      measure.Distances(batch, nullptr, distances.data());
      for (const uint32_t row : strings.rows) {
        bounds[row] =
          draws.Below(20) == 0   ? std::numeric_limits<int64_t>::min()
          : draws.Below(20) == 0 ? std::numeric_limits<int64_t>::max()
          : draws.Below(20) == 0 ? int64_t{1} << draws.Below(63)
          : draws.Below(3) == 0
            ? static_cast<int64_t>(draws.Below(60)) - 5
            : distances[row] + static_cast<int64_t>(draws.Below(3)) - 1;
      }
      measure.Check(batch, {.bounds = bounds.data(),
                            .kind = kind,
                            .negated = negated,
                            .answers = answers.get()});
      for (const uint32_t row : strings.rows) {
        const bool holds = kind == irs::CheckKind::Equal
                             ? distances[row] == bounds[row]
                             : distances[row] <= bounds[row];
        ASSERT_EQ(holds != negated, answers[row])
          << strings.Describe(row) << ", distance " << distances[row]
          << ", bound " << bounds[row];
      }
    }
    std::vector<double> similarities(size);
    std::vector<double> cutoffs(size);
    for (const auto metric : kJaroMetrics) {
      irs::JaroSimilarities(metric, batch, nullptr, similarities.data());
      for (const uint32_t row : strings.rows) {
        cutoffs[row] = draws.Below(20) == 0
                         ? std::numeric_limits<double>::quiet_NaN()
                       : draws.Below(2) == 0
                         ? similarities[row]
                         : static_cast<double>(draws.Below(14)) * 0.1 - 0.1;
      }
      irs::CheckJaroSimilarities(metric, batch,
                                 {.bounds = cutoffs.data(),
                                  .kind = kind,
                                  .negated = negated,
                                  .answers = answers.get()});
      for (const uint32_t row : strings.rows) {
        const bool holds = kind == irs::CheckKind::Equal
                             ? similarities[row] == cutoffs[row]
                             : similarities[row] >= cutoffs[row];
        ASSERT_EQ(holds != negated, answers[row])
          << strings.Describe(row) << ", similarity " << similarities[row]
          << ", bound " << cutoffs[row];
      }
    }
  };
  ForEachBatch(250, {.most = 300}, matches);
  ForEachBatch(20, {.least = 500, .most = 3000, .rows = 10}, matches);
}

TEST_P(StringDistanceTest, a_cutoff_equal_to_the_similarity_keeps_it) {
  const Text john{"john"};
  const Text jonathan{"jonathan"};
  const double cutoff = 0.8;
  for (const bool constant : {false, true}) {
    double similarity = 0;
    irs::JaroSimilarities(
      JaroMetric::JaroWinkler,
      {.unit = TextUnit::Character,
       .a = {.data = &john.Value(), .sel = nullptr, .constant = constant},
       .b = {.data = &jonathan.Value(), .sel = nullptr, .constant = false},
       .rows = nullptr,
       .count = 1,
       .context = nullptr},
      &cutoff, &similarity);
    EXPECT_EQ(0.8, similarity);
  }
}

TEST_P(StringDistanceTest, hamming_and_jaccard_match_a_reference) {
  const auto matches = [](Draws&, const Batch& strings,
                          const irs::DistanceBatch& batch) {
    std::vector<int64_t> different(strings.a.size(), -2);
    std::vector<double> overlap(strings.a.size(), -2);
    irs::EditDistances(irs::kHamming, batch, nullptr, different.data());
    irs::JaccardSimilarities(batch, overlap.data());
    for (const uint32_t row : strings.rows) {
      const auto a = batch.a[row].AsView();
      const auto b = batch.b[row].AsView();
      const auto x = Units(batch.unit, a);
      const auto y = Units(batch.unit, b);
      ASSERT_EQ(ReferenceHamming(x, y), different[row])
        << strings.Describe(row);
      ASSERT_EQ(different[row],
                irs::EditDistance(irs::kHamming, batch.unit, a, b))
        << strings.Describe(row);
      ASSERT_EQ(ReferenceJaccard(x, y), overlap[row]) << strings.Describe(row);
    }
  };
  ForEachBatch(250, {.most = 300}, matches);
  ForEachBatch(40, {.least = 500, .most = 5000, .rows = 10}, matches);
}

TEST_P(StringDistanceTest, hamming_compares_characters_of_any_length) {
  const std::vector<std::string> same_length = {"\xE4\xB8\xAD", "\xE6\x96\x87",
                                                "\xE0\xA4\x95", "\xEF\xBF\xBD"};
  const std::vector<std::string> any_length = {"a",
                                               " ",
                                               "\xC3\xA9",
                                               "\xD0\xB4",
                                               "\xE4\xB8\xAD",
                                               "\xF0\x9F\x98\x80",
                                               "\xF0\x9F\x98\x81"};
  const std::vector<std::string> two_bytes = {"a", "\xC3\xA9", "\xD0\xB4"};
  const std::vector<std::string> damaged = {
    "a", "\xFF", "\xC3", "\xE4\xB8", "\xE4\xB8\xAD", "\xF0\x9F\x98"};
  Draws draws{.rng = std::mt19937_64{12}};
  for (const size_t size : {15, 100, 1'000, 12'300, 30'000}) {
    for (const auto* alphabet :
         {&same_length, &any_length, &two_bytes, &damaged}) {
      const auto draw = [&](const std::vector<std::string>& from) {
        return from[draws.Below(from.size())];
      };
      std::vector<std::string> characters(size);
      absl::c_generate(characters, [&] { return draw(*alphabet); });
      const Text a{absl::StrJoin(characters, "")};
      std::vector<Text> texts;
      std::vector<duckdb::string_t> b;
      for (size_t row = 0; row < 8; ++row) {
        auto edited = characters;
        const auto& other = row % 3 == 0   ? *alphabet
                            : row % 3 == 1 ? any_length
                                           : damaged;
        for (size_t edits = draws.Below(6); edits != 0; --edits) {
          edited[draws.Below(size)] = draw(other);
        }
        if (row == 7) {
          edited.push_back("a");
        }
        b.push_back(texts.emplace_back(absl::StrJoin(edited, "")).Value());
      }
      const std::vector<duckdb::string_t> column(b.size(), a.Value());
      const std::vector<uint32_t> first(b.size(), 0);
      const auto x = Units(TextUnit::Character, a.Value().AsView());
      for (const bool constant : {false, true}) {
        std::vector<int64_t> different(b.size(), -2);
        irs::EditDistances(
          irs::kHamming,
          {.unit = TextUnit::Character,
           .a = {.data = column.data(),
                 .sel = constant ? first.data() : nullptr,
                 .constant = constant},
           .b = {.data = b.data(), .sel = nullptr, .constant = false},
           .rows = nullptr,
           .count = b.size(),
           .context = nullptr},
          nullptr, different.data());
        for (size_t row = 0; row < b.size(); ++row) {
          ASSERT_EQ(
            ReferenceHamming(x, Units(TextUnit::Character, b[row].AsView())),
            different[row])
            << size << " characters, row " << row << ", constant " << constant;
        }
      }
    }
  }
}

TEST_P(StringDistanceTest, strings_far_apart_measure_the_same) {
  constexpr size_t kHalf = size_t{1} << 21;
  const auto heap = std::make_unique<char[]>(2 * kHalf);
  ForEachBatch(
    20, {.least = 13, .most = 60, .rows = 1000},
    [&](Draws&, const Batch& strings, const irs::DistanceBatch& batch) {
      std::array<size_t, 2> ends{0, kHalf};
      const auto spread = [&](std::vector<duckdb::string_t> texts) {
        for (size_t i = 0; i < texts.size(); ++i) {
          const auto text = texts[i].AsView();
          char* const begin = heap.get() + ends[i % 2];
          ends[i % 2] += text.size();
          std::copy(text.begin(), text.end(), begin);
          texts[i] = duckdb::string_t{std::string_view{begin, text.size()}};
        }
        return texts;
      };
      const auto a = spread(strings.a);
      const auto b = spread(strings.b);
      auto far = batch;
      far.a.data = a.data();
      far.b.data = b.data();
      const auto measures_the_same = [&]<typename T>(auto&& run) {
        std::vector<T> near_values(a.size(), -2);
        std::vector<T> far_values(a.size(), -2);
        run(batch, near_values.data());
        run(far, far_values.data());
        ASSERT_EQ(near_values, far_values);
      };
      std::vector<Measure> measures{std::begin(kMeasures), std::end(kMeasures)};
      measures.push_back({.costs = irs::kHamming});
      for (const auto& measure : measures) {
        measures_the_same.template operator()<int64_t>(
          [&](const irs::DistanceBatch& texts, int64_t* out) {
            measure.Distances(texts, nullptr, out);
          });
      }
      for (const auto metric : kJaroMetrics) {
        measures_the_same.template operator()<double>(
          [&](const irs::DistanceBatch& texts, double* out) {
            irs::JaroSimilarities(metric, texts, nullptr, out);
          });
      }
      measures_the_same.template operator()<double>(
        [&](const irs::DistanceBatch& texts, double* out) {
          irs::JaccardSimilarities(texts, out);
        });
    });
}

TEST_P(StringDistanceTest, strings_of_up_to_64_units_allocate_nothing) {
  if constexpr (!tests::kHaveCounter) {
    GTEST_SKIP() << "needs a jemalloc build to count allocations";
  }
  const auto allocates_nothing = [](std::string_view what, auto&& run) {
    const uint64_t before = tests::ThreadAllocatedBytes();
    run();
    EXPECT_EQ(before, tests::ThreadAllocatedBytes()) << what;
  };
  ForEachBatch(
    30, {.most = 64, .rows = 2048},
    [&](Draws& draws, const Batch& strings, const irs::DistanceBatch& all) {
      std::vector<uint32_t> rows;
      for (const uint32_t row : strings.rows) {
        if (Units(all.unit, all.a[row].AsView()).size() <= 64 &&
            Units(all.unit, all.b[row].AsView()).size() <= 64) {
          rows.push_back(row);
        }
      }
      auto batch = all;
      batch.rows = rows.data();
      batch.count = rows.size();
      const size_t size = strings.a.size();
      const auto limits = draws.Limits(size, 10);
      const std::vector<double> cutoffs(size, 0.8);
      std::vector<int64_t> distances(size);
      std::vector<double> similarities(size);
      const auto for_each_pair = [&](auto&& f) {
        for (const uint32_t row : rows) {
          f(row, batch.a[row].AsView(), batch.b[row].AsView());
        }
      };
      std::vector<Measure> measures{std::begin(kMeasures), std::end(kMeasures)};
      measures.push_back({.costs = irs::kHamming});
      for (const int64_t scale : {1, 100'000}) {
        irs::EditCosts costs{.insertion = 2 * scale,
                             .deletion = 2 * scale,
                             .substitution = 3 * scale};
        measures.push_back({.costs = costs});
        costs.swap = 2 * scale;
        measures.push_back({.costs = costs});
      }
      for (const auto& measure : measures) {
        allocates_nothing("Distances", [&] {
          measure.Distances(batch, nullptr, distances.data());
          measure.Distances(batch, limits.data(), distances.data());
        });
        allocates_nothing("Distance", [&] {
          for_each_pair(
            [&](uint32_t row, std::string_view a, std::string_view b) {
              distances[row] = measure.Distance(batch.unit, a, b) +
                               measure.Distance(batch.unit, a, b, limits[row]);
            });
        });
      }
      const std::vector<int64_t> bounds(size, 2);
      const auto answers = std::make_unique<bool[]>(size);
      for (const auto& measure : kMeasures) {
        allocates_nothing("Check", [&] {
          measure.Check(batch,
                        {.bounds = bounds.data(), .answers = answers.get()});
        });
      }
      for (const auto metric : kJaroMetrics) {
        allocates_nothing("JaroSimilarities", [&] {
          irs::JaroSimilarities(metric, batch, nullptr, similarities.data());
          irs::JaroSimilarities(metric, batch, cutoffs.data(),
                                similarities.data());
          irs::CheckJaroSimilarities(
            metric, batch,
            {.bounds = cutoffs.data(), .answers = answers.get()});
        });
        allocates_nothing("JaroSimilarity", [&] {
          for_each_pair(
            [&](uint32_t row, std::string_view a, std::string_view b) {
              similarities[row] =
                irs::JaroSimilarity(metric, batch.unit, a, b) +
                irs::JaroSimilarity(metric, batch.unit, a, b, cutoffs[row]);
            });
        });
      }
      allocates_nothing("JaccardSimilarities", [&] {
        irs::JaccardSimilarities(batch, similarities.data());
      });
    });
}

}  // namespace
