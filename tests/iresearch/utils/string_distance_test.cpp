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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <iresearch/utils/cpu_features.hpp>
#include <iresearch/utils/string_distance.hpp>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "tests_shared.hpp"
#include "utils/thread_allocated_bytes.hpp"

namespace {

using irs::EditMetric;
using irs::JaroMetric;
using irs::TextUnit;

constexpr EditMetric kEditMetrics[] = {
  EditMetric::Levenshtein,
  EditMetric::DamerauLevenshtein,
  EditMetric::OptimalAlignment,
  EditMetric::Indel,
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

using Matrix = std::vector<std::vector<int64_t>>;

int64_t ReferenceWeighted(std::u32string_view a, std::u32string_view b,
                          const irs::EditCosts& costs) {
  Matrix d(a.size() + 1, std::vector<int64_t>(b.size() + 1));
  for (size_t i = 0; i <= a.size(); ++i) {
    for (size_t j = 0; j <= b.size(); ++j) {
      if (i == 0 || j == 0) {
        d[i][j] = static_cast<int64_t>(i) * costs.deletion +
                  static_cast<int64_t>(j) * costs.insertion;
        continue;
      }
      d[i][j] = std::min({
        d[i - 1][j] + costs.deletion,
        d[i][j - 1] + costs.insertion,
        d[i - 1][j - 1] + (a[i - 1] == b[j - 1] ? 0 : costs.substitution),
      });
    }
  }
  return d[a.size()][b.size()];
}

int64_t ReferenceTranspositions(std::u32string_view a, std::u32string_view b,
                                bool edits_between) {
  Matrix d(a.size() + 1, std::vector<int64_t>(b.size() + 1));
  std::map<char32_t, size_t> last_row;
  for (size_t i = 0; i <= a.size(); ++i) {
    size_t last_column = 0;
    for (size_t j = 0; j <= b.size(); ++j) {
      if (i == 0 || j == 0) {
        d[i][j] = static_cast<int64_t>(i + j);
        continue;
      }
      const bool same = a[i - 1] == b[j - 1];
      d[i][j] =
        std::min({d[i - 1][j] + 1, d[i][j - 1] + 1, d[i - 1][j - 1] + !same});
      const size_t row = last_row[b[j - 1]];
      const size_t column = last_column;
      const bool adjacent = row + 1 == i && column + 1 == j;
      if (row != 0 && column != 0 && (edits_between || adjacent)) {
        d[i][j] = std::min(d[i][j], d[row - 1][column - 1] +
                                      static_cast<int64_t>((i - row - 1) + 1 +
                                                           (j - column - 1)));
      }
      if (same) {
        last_column = j;
      }
    }
    if (i != 0) {
      last_row[a[i - 1]] = i;
    }
  }
  return d[a.size()][b.size()];
}

int64_t ReferenceEdits(EditMetric metric, std::u32string_view a,
                       std::u32string_view b) {
  switch (metric) {
    case EditMetric::Levenshtein:
      return ReferenceWeighted(a, b, {1, 1, 1});
    case EditMetric::Indel:
      return ReferenceWeighted(a, b, {1, 1, 2});
    case EditMetric::DamerauLevenshtein:
      return ReferenceTranspositions(a, b, true);
    case EditMetric::OptimalAlignment:
      return ReferenceTranspositions(a, b, false);
  }
  return -1;
}

int64_t Limited(int64_t distance, uint64_t limit) {
  return static_cast<uint64_t>(distance) > limit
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
    return irs::kDifferentLengths;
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
  return static_cast<double>(common) /
         static_cast<double>(x.size() + y.size() - common);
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
};

struct Draws {
  std::mt19937_64 rng;

  size_t Below(size_t end) { return rng() % end; }

  std::vector<uint64_t> Limits(size_t count, size_t most) {
    std::vector<uint64_t> limits(count);
    for (auto& limit : limits) {
      limit =
        Below(8) == 0 ? std::numeric_limits<uint64_t>::max() : Below(most + 1);
    }
    return limits;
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
};

struct Batch {
  bool constant;
  std::vector<Text> texts;
  std::vector<duckdb::string_t> a;
  std::vector<duckdb::string_t> b;
  std::vector<uint32_t> first;
  std::vector<uint32_t> rows;

  Batch(Draws& draws, const Sizes& sizes) : constant{draws.Below(2) == 0} {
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
      if (draws.Below(8) != 0) {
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
      .rows = rows.data(),
      .count = rows.size(),
      .context = nullptr,
    };
  }

  std::string Describe(uint32_t row) const {
    return absl::StrCat("row ", row, " of ", a.size(),
                        constant ? ", constant" : ", columns", ", sizes ",
                        a[row].GetSize(), " and ", b[row].GetSize());
  }
};

irs::DistanceBatch WithRows(irs::DistanceBatch batch,
                            const std::vector<uint32_t>& rows) {
  batch.rows = rows.data();
  batch.count = rows.size();
  return batch;
}

class StringDistanceTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() final {
    if (GetParam() && !irs::HasAvx512()) {
      GTEST_SKIP() << "no AVX-512";
    }
    irs::gCpuFeatures.avx512 = GetParam();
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

TEST_P(StringDistanceTest, edit_distances_match_a_reference) {
  ForEachBatch(
    150, {.most = 300},
    [](Draws& draws, const Batch& strings, const irs::DistanceBatch& batch) {
      const std::vector<uint64_t> limits = draws.Limits(strings.a.size(), 40);
      for (const auto metric : kEditMetrics) {
        std::vector<int64_t> out(strings.a.size(), -1);
        std::vector<int64_t> limited(strings.a.size(), -1);
        irs::EditDistances(metric, batch, nullptr, out.data());
        irs::EditDistances(metric, batch, limits.data(), limited.data());
        for (const uint32_t row : strings.rows) {
          const auto a = Units(batch.unit, batch.a[row].AsView());
          const auto b = Units(batch.unit, batch.b[row].AsView());
          const int64_t exact = ReferenceEdits(metric, a, b);
          ASSERT_EQ(exact, out[row]) << strings.Describe(row);
          ASSERT_EQ(Limited(exact, limits[row]), limited[row])
            << strings.Describe(row) << ", limit " << limits[row];
          ASSERT_EQ(exact, static_cast<int64_t>(irs::EditDistance(
                             metric, batch.unit, batch.a[row].AsView(),
                             batch.b[row].AsView())))
            << strings.Describe(row);
        }
      }
    });
}

TEST_P(StringDistanceTest, long_edit_distances_match_a_reference) {
  const Sizes sizes{.least = 500, .most = 1500, .rows = 6};
  ForEachBatch(
    12, sizes,
    [](Draws& draws, const Batch& strings, const irs::DistanceBatch& batch) {
      for (const auto metric : kEditMetrics) {
        std::vector<int64_t> exact(strings.a.size(), -1);
        irs::EditDistances(metric, batch, nullptr, exact.data());
        for (const uint32_t row : strings.rows) {
          ASSERT_EQ(
            ReferenceEdits(metric, Units(batch.unit, batch.a[row].AsView()),
                           Units(batch.unit, batch.b[row].AsView())),
            exact[row])
            << strings.Describe(row);
        }
        for (const size_t most : {3, 12, 70, 300, 1500}) {
          const auto limits = draws.Limits(strings.a.size(), most);
          std::vector<int64_t> limited(strings.a.size(), -1);
          irs::EditDistances(metric, batch, limits.data(), limited.data());
          for (const uint32_t row : strings.rows) {
            ASSERT_EQ(Limited(exact[row], limits[row]), limited[row])
              << strings.Describe(row) << ", limit " << limits[row];
          }
        }
      }
    });
}

TEST_P(StringDistanceTest, very_long_edit_distances_match_a_reference) {
  Draws draws{.rng = std::mt19937_64{40'000}};
  const std::string a = draws.String(kIdeographs, 40'000);
  const std::string b = draws.String(kIdeographs, 70);
  for (const auto metric : kEditMetrics) {
    EXPECT_EQ(ReferenceEdits(metric, Units(TextUnit::Character, a),
                             Units(TextUnit::Character, b)),
              static_cast<int64_t>(
                irs::EditDistance(metric, TextUnit::Character, a, b)));
  }
}

TEST_P(StringDistanceTest, weighted_distances_match_a_reference) {
  ForEachBatch(
    150, {.most = 150},
    [](Draws& draws, const Batch& strings, const irs::DistanceBatch& batch) {
      constexpr int64_t kScales[] = {1, 1, 60, 100'000'000};
      const int64_t scale = kScales[draws.Below(std::size(kScales))];
      const irs::EditCosts costs{
        .insertion = static_cast<int64_t>(draws.Below(5)) * scale,
        .deletion = static_cast<int64_t>(draws.Below(5)) * scale,
        .substitution = static_cast<int64_t>(draws.Below(9)) * scale,
      };
      std::vector<int64_t> out(strings.a.size(), -1);
      irs::WeightedEditDistances(costs, batch, out.data());
      auto swapped = batch;
      std::swap(swapped.a, swapped.b);
      std::vector<int64_t> back(strings.a.size(), -1);
      irs::WeightedEditDistances(costs, swapped, back.data());
      for (const uint32_t row : strings.rows) {
        const auto a = Units(batch.unit, batch.a[row].AsView());
        const auto b = Units(batch.unit, batch.b[row].AsView());
        ASSERT_EQ(ReferenceWeighted(a, b, costs), out[row])
          << strings.Describe(row) << ", costs " << costs.insertion << " "
          << costs.deletion << " " << costs.substitution;
        ASSERT_EQ(ReferenceWeighted(b, a, costs), back[row])
          << strings.Describe(row) << ", swapped, costs " << costs.insertion
          << " " << costs.deletion << " " << costs.substitution;
      }
    });
}

TEST_P(StringDistanceTest, jaro_similarities_equal_a_reference) {
  ForEachBatch(
    250, {.most = 200},
    [](Draws& draws, const Batch& strings, const irs::DistanceBatch& batch) {
      for (const auto metric : kJaroMetrics) {
        std::vector<double> out(strings.a.size(), -1);
        std::vector<double> cutoffs(strings.a.size());
        for (auto& cutoff : cutoffs) {
          cutoff = static_cast<double>(draws.Below(5)) * 0.25;
        }
        const bool limited = draws.Below(2) == 0;
        irs::JaroSimilarities(metric, batch, limited ? cutoffs.data() : nullptr,
                              out.data());
        for (const uint32_t row : strings.rows) {
          const double exact =
            ReferenceJaro(metric, Units(batch.unit, batch.a[row].AsView()),
                          Units(batch.unit, batch.b[row].AsView()));
          ASSERT_EQ(limited && exact < cutoffs[row] ? 0 : exact, out[row])
            << strings.Describe(row);
          ASSERT_EQ(exact, irs::JaroSimilarity(metric, batch.unit,
                                               batch.a[row].AsView(),
                                               batch.b[row].AsView()))
            << strings.Describe(row);
        }
      }
    });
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
    std::vector<uint32_t> filled;
    for (const uint32_t row : strings.rows) {
      if (!Units(batch.unit, batch.a[row].AsView()).empty() &&
          !Units(batch.unit, batch.b[row].AsView()).empty()) {
        filled.push_back(row);
      }
    }
    irs::HammingDistances(WithRows(batch, filled), different.data());
    irs::JaccardSimilarities(WithRows(batch, filled), overlap.data());
    for (const uint32_t row : filled) {
      const auto a = Units(batch.unit, batch.a[row].AsView());
      const auto b = Units(batch.unit, batch.b[row].AsView());
      ASSERT_EQ(ReferenceHamming(a, b), different[row])
        << strings.Describe(row);
      ASSERT_EQ(ReferenceJaccard(a, b), overlap[row]) << strings.Describe(row);
    }
  };
  ForEachBatch(250, {.most = 300}, matches);
  ForEachBatch(40, {.least = 500, .most = 5000, .rows = 10}, matches);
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
    80, {.most = 64, .rows = 2048},
    [&](Draws& draws, const Batch& strings, const irs::DistanceBatch& all) {
      std::vector<uint32_t> rows;
      for (const uint32_t row : strings.rows) {
        if (Units(all.unit, all.a[row].AsView()).size() <= 64 &&
            Units(all.unit, all.b[row].AsView()).size() <= 64) {
          rows.push_back(row);
        }
      }
      const auto batch = WithRows(all, rows);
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
      for (const auto metric : kEditMetrics) {
        allocates_nothing("EditDistances", [&] {
          irs::EditDistances(metric, batch, nullptr, distances.data());
          irs::EditDistances(metric, batch, limits.data(), distances.data());
        });
        allocates_nothing("EditDistance", [&] {
          for_each_pair(
            [&](uint32_t row, std::string_view a, std::string_view b) {
              distances[row] = static_cast<int64_t>(
                irs::EditDistance(metric, batch.unit, a, b) +
                irs::EditDistance(metric, batch.unit, a, b, limits[row]));
            });
        });
      }
      for (const auto metric : kJaroMetrics) {
        allocates_nothing("JaroSimilarities", [&] {
          irs::JaroSimilarities(metric, batch, nullptr, similarities.data());
          irs::JaroSimilarities(metric, batch, cutoffs.data(),
                                similarities.data());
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
      for (const int64_t scale : {1, 100'000}) {
        allocates_nothing("WeightedEditDistances", [&] {
          irs::WeightedEditDistances({.insertion = 2 * scale,
                                      .deletion = 2 * scale,
                                      .substitution = 3 * scale},
                                     batch, distances.data());
        });
      }
      allocates_nothing("HammingDistances", [&] {
        irs::HammingDistances(batch, distances.data());
      });
      allocates_nothing("JaccardSimilarities", [&] {
        irs::JaccardSimilarities(batch, similarities.data());
      });
    });
}

}  // namespace
