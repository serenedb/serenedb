////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2023 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>

#include <iresearch/analysis/multi_delimited_tokenizer.hpp>
#include <iresearch/analysis/token_batch.hpp>

#include "gtest/gtest.h"
#include "test_resources.hpp"
#include "tests_config.hpp"
#include "token_sink_utils.hpp"

using namespace irs::analysis;

namespace {

irs::bstring operator""_b(const char* ptr, size_t size) {
  return irs::bstring{reinterpret_cast<const irs::byte_type*>(ptr), size};
}

class MultiDelimitedTokenizerTests : public ::testing::Test {
 public:
  static void SetUpTestCase() {}

  void SetUp() final {
    // Code here will be called immediately after the constructor (right before
    // each test).
  }

  void TearDown() final {
    // Code here will be called immediately after each test (right before the
    // destructor).
  }
};

}  // namespace
namespace {

struct BlockTok {
  std::string_view term;
  uint32_t start;
  uint32_t end;
};

void AssertBlockTokens(irs::analysis::Tokenizer& stream, std::string_view data,
                       const std::vector<BlockTok>& expected) {
  size_t tok = 0;
  const auto check = [&](irs::TokenBatch& batch,
                         std::span<const irs::DocRun> /*runs*/) {
    ASSERT_FALSE(stream.Traits().explicit_pos);
    for (uint32_t i = 0; i < batch.count; ++i, ++tok) {
      SCOPED_TRACE(testing::Message() << "token=" << tok);
      ASSERT_LT(tok, expected.size());
      const auto& t = batch.terms[i];
      ASSERT_EQ(expected[tok].term, std::string_view(t.GetData(), t.GetSize()));
      ASSERT_EQ(expected[tok].start, batch.offs_start[i]);
      ASSERT_EQ(expected[tok].end, batch.offs_end[i]);
    }
  };
  tests::FnTokenSink sink{irs::TokenLayout::TermsPosOffs, check};
  ASSERT_TRUE(stream.Fill(tests::ToStringT(data), sink.writer, {sink.layout}));
  sink.writer.Finish();
  ASSERT_EQ(expected.size(), tok);
}

}  // namespace

TEST_F(MultiDelimitedTokenizerTests, consts) {
  static_assert("split_by_delimiters" ==
                irs::Type<MultiDelimitedTokenizer>::name());
}

TEST_F(MultiDelimitedTokenizerTests, test_delimiter) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("a"_b)}, tests::MakeCtx());
  ASSERT_EQ(irs::Type<MultiDelimitedTokenizer>::id(), stream->type());
  ASSERT_TRUE(stream->Traits().stable);
  AssertBlockTokens(*stream, "baccaad",
                    {{"b", 0, 1}, {"cc", 2, 4}, {"d", 6, 7}});
}

TEST_F(MultiDelimitedTokenizerTests, test_delimiter_empty_match) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("."_b)}, tests::MakeCtx());
  ASSERT_EQ(irs::Type<MultiDelimitedTokenizer>::id(), stream->type());
  AssertBlockTokens(*stream, "..", {});
}

TEST_F(MultiDelimitedTokenizerTests, test_delimiter_3) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings(";"_b, ","_b, "|"_b)}, tests::MakeCtx());
  ASSERT_EQ(irs::Type<MultiDelimitedTokenizer>::id(), stream->type());
  AssertBlockTokens(
    *stream, "a;b||c|d,ff",
    {{"a", 0, 1}, {"b", 2, 3}, {"c", 5, 6}, {"d", 7, 8}, {"ff", 9, 11}});
}

TEST_F(MultiDelimitedTokenizerTests, test_delimiter_5) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings(";"_b, ","_b, "|"_b, "."_b, ":"_b)},
    tests::MakeCtx());
  ASSERT_EQ(irs::Type<MultiDelimitedTokenizer>::id(), stream->type());
  AssertBlockTokens(
    *stream, "a:b||c.d,ff.",
    {{"a", 0, 1}, {"b", 2, 3}, {"c", 5, 6}, {"d", 7, 8}, {"ff", 9, 11}});
}

TEST_F(MultiDelimitedTokenizerTests, test_delimiter_single_long) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("foo"_b)}, tests::MakeCtx());
  ASSERT_EQ(irs::Type<MultiDelimitedTokenizer>::id(), stream->type());
  AssertBlockTokens(*stream, "foobarfoobazbarfoobar",
                    {{"bar", 3, 6}, {"bazbar", 9, 15}, {"bar", 18, 21}});
}

TEST_F(MultiDelimitedTokenizerTests, no_delimiter) {
  auto stream = MultiDelimitedTokenizer::Make({}, tests::MakeCtx());
  ASSERT_EQ(irs::Type<MultiDelimitedTokenizer>::id(), stream->type());
  AssertBlockTokens(*stream, "foobar", {{"foobar", 0, 6}});
}

TEST_F(MultiDelimitedTokenizerTests, multi_words) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("foo"_b, "bar"_b, "baz"_b)},
    tests::MakeCtx());
  ASSERT_EQ(irs::Type<MultiDelimitedTokenizer>::id(), stream->type());
  AssertBlockTokens(*stream, "fooxyzbarbazz", {{"xyz", 3, 6}, {"z", 12, 13}});
}

TEST_F(MultiDelimitedTokenizerTests, multi_words_2) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("foo"_b, "bar"_b, "baz"_b)},
    tests::MakeCtx());
  ASSERT_EQ(irs::Type<MultiDelimitedTokenizer>::id(), stream->type());
  AssertBlockTokens(*stream, "foobarbaz", {});
}

TEST_F(MultiDelimitedTokenizerTests, trick_matching_1) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("foo"_b, "ffa"_b)}, tests::MakeCtx());
  ASSERT_EQ(irs::Type<MultiDelimitedTokenizer>::id(), stream->type());
  AssertBlockTokens(*stream, "abcffoobar", {{"abcf", 0, 4}, {"bar", 7, 10}});
}

TEST_F(MultiDelimitedTokenizerTests, single_long_needle_over_bm_threshold) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("|====SPLIT====|"_b)}, tests::MakeCtx());
  ASSERT_TRUE(stream->Traits().stable);
  AssertBlockTokens(*stream, "aa|====SPLIT====|bb",
                    {{"aa", 0, 2}, {"bb", 17, 19}});
  AssertBlockTokens(*stream, "|====SPLIT====||====SPLIT====|", {});
  AssertBlockTokens(*stream, "|====SPLIT====", {{"|====SPLIT====", 0, 14}});
}

TEST_F(MultiDelimitedTokenizerTests, match_completes_across_failed_prefix) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("abd"_b, "bc"_b)}, tests::MakeCtx());
  AssertBlockTokens(*stream, "1abc2", {{"1a", 0, 2}, {"2", 4, 5}});
}

TEST_F(MultiDelimitedTokenizerTests, match_completes_at_value_end) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("aXb"_b, "X"_b)}, tests::MakeCtx());
  AssertBlockTokens(*stream, "aX", {{"a", 0, 1}});
  AssertBlockTokens(*stream, "aXb", {});
  AssertBlockTokens(*stream, "zXz", {{"z", 0, 1}, {"z", 2, 3}});
}

TEST_F(MultiDelimitedTokenizerTests, high_byte_single_char_delimiters) {
  auto few = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("\xFF"_b, ";"_b)}, tests::MakeCtx());
  AssertBlockTokens(*few,
                    "a\xFF"
                    "b;c",
                    {{"a", 0, 1}, {"b", 2, 3}, {"c", 4, 5}});
  const std::string xs(40, 'x');
  const std::string ys(40, 'y');
  AssertBlockTokens(*few, xs + "\xFF" + ys, {{xs, 0, 40}, {ys, 41, 81}});

  auto many = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("\xFF"_b, "\x80"_b, "0"_b, "1"_b, "2"_b,
                                  "3"_b, "4"_b, "5"_b, "6"_b, "7"_b, "8"_b)},
    tests::MakeCtx());
  AssertBlockTokens(*many,
                    "a\x80"
                    "b\xFF"
                    "c7d",
                    {{"a", 0, 1}, {"b", 2, 3}, {"c", 4, 5}, {"d", 6, 7}});
}

TEST_F(MultiDelimitedTokenizerTests, multi_string_matches_one_string) {
  auto one = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings(", "_b)}, tests::MakeCtx());
  auto multi = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings(", "_b, "\x01\x01"_b)}, tests::MakeCtx());
  constexpr std::string_view kData = "foo, bar,baz, , qux, ";
  const auto expected = tests::AnalyzeTerms(*one, kData);
  const auto actual = tests::AnalyzeTerms(*multi, kData);
  ASSERT_TRUE(expected.has_value());
  ASSERT_TRUE(actual.has_value());
  ASSERT_EQ(*expected, *actual);
  ASSERT_EQ((std::vector<std::string>{"foo", "bar,baz", "qux"}), *actual);
}

TEST_F(MultiDelimitedTokenizerTests,
       multi_string_candidates_beyond_first_block) {
  {
    auto stream = MultiDelimitedTokenizer::Make(
      {.delimiters = tests::Strings(", "_b, "; "_b)}, tests::MakeCtx());
    AssertBlockTokens(*stream, "aaaaaaaaaa, bbbbbbbbbb; cc,ccdd, eeee; f",
                      {{"aaaaaaaaaa", 0, 10},
                       {"bbbbbbbbbb", 12, 22},
                       {"cc,ccdd", 24, 31},
                       {"eeee", 33, 37},
                       {"f", 39, 40}});
  }
  {
    auto stream = MultiDelimitedTokenizer::Make(
      {.delimiters = tests::Strings(", "_b, "; "_b, ": "_b, " - "_b, " | "_b,
                                    "\t"_b, "--"_b, "\r\n"_b)},
      tests::MakeCtx());
    const std::string xs(32, 'x');
    const std::string data = xs + ", a, b; c: d - e | f\tg--h\r\ni";
    AssertBlockTokens(*stream, data,
                      {{xs, 0, 32},
                       {"a", 34, 35},
                       {"b", 37, 38},
                       {"c", 40, 41},
                       {"d", 43, 44},
                       {"e", 47, 48},
                       {"f", 51, 52},
                       {"g", 53, 54},
                       {"h", 56, 57},
                       {"i", 59, 60}});
  }
  {
    auto stream = MultiDelimitedTokenizer::Make(
      {.delimiters = tests::Strings(",,"_b, ";;"_b, "::"_b, "!!"_b, "??"_b,
                                    ".."_b, "||"_b, "&&"_b, "##"_b)},
      tests::MakeCtx());
    AssertBlockTokens(*stream, "x,,y;;z::w!!v??u..t||s&&r##q",
                      {{"x", 0, 1},
                       {"y", 3, 4},
                       {"z", 6, 7},
                       {"w", 9, 10},
                       {"v", 12, 13},
                       {"u", 15, 16},
                       {"t", 18, 19},
                       {"s", 21, 22},
                       {"r", 24, 25},
                       {"q", 27, 28}});
  }
}

TEST_F(MultiDelimitedTokenizerTests, delimiter_inside_another_path) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("ab"_b, "xabc"_b)}, tests::MakeCtx());

  AssertBlockTokens(*stream, "1xab2", {{"1x", 0, 2}, {"2", 4, 5}});
}

TEST_F(MultiDelimitedTokenizerTests, delimiter_inside_another_path_deep) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("cd"_b, "abcde"_b)}, tests::MakeCtx());

  AssertBlockTokens(*stream, "xabcdy", {{"xab", 0, 3}, {"y", 5, 6}});
}

// Two delimiters ending on the same byte: the one that started earlier wins, so
// the shorter suffix must not pre-empt it.
TEST_F(MultiDelimitedTokenizerTests, delimiters_ending_together_leftmost_wins) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("bc"_b, "abc"_b)}, tests::MakeCtx());

  AssertBlockTokens(*stream, "1abc2", {{"1", 0, 1}, {"2", 4, 5}});
}

// A chain where each delimiter is a suffix of the next; the longest, which
// started first, is the match.
TEST_F(MultiDelimitedTokenizerTests, delimiter_chain_of_suffixes) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("c"_b, "bc"_b, "abc"_b)}, tests::MakeCtx());

  AssertBlockTokens(*stream, "zabcz", {{"z", 0, 1}, {"z", 4, 5}});
}

TEST_F(MultiDelimitedTokenizerTests,
       multi_string_scan_continues_inside_and_across_blocks) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("<br>"_b, "</p>"_b)}, tests::MakeCtx());
  const std::string x28(28, 'x');
  const std::string x29(29, 'x');
  const std::string x30(30, 'x');
  const std::string x31(31, 'x');
  const std::string c26 = "c" + std::string(25, 'x');
  const std::string x30b = x30 + "<b";
  const std::string x31i = x31 + "<i>";

  AssertBlockTokens(*stream, x29 + "<br>ab</p>cd",
                    {{x29, 0, 29}, {"ab", 33, 35}, {"cd", 39, 41}});
  AssertBlockTokens(*stream, "a<br>b</p>" + c26,
                    {{"a", 0, 1}, {"b", 5, 6}, {c26, 10, 36}});
  AssertBlockTokens(*stream, x28 + "<br>abc", {{x28, 0, 28}, {"abc", 32, 35}});
  AssertBlockTokens(*stream, x30b, {{x30b, 0, 32}});
  AssertBlockTokens(*stream, x30 + "<br>y</p>", {{x30, 0, 30}, {"y", 34, 35}});
  AssertBlockTokens(*stream, x31 + "<br>z", {{x31, 0, 31}, {"z", 35, 36}});
  AssertBlockTokens(*stream, x31i + "</p>q", {{x31i, 0, 34}, {"q", 38, 39}});
}

TEST_F(MultiDelimitedTokenizerTests, multi_string_prefix_tiers_verify_exactly) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("</sect01>"_b, "</sect02>"_b, "</long05>"_b,
                                  "<meta02>"_b, "</section>"_b, "</sectio>"_b)},
    tests::MakeCtx());
  AssertBlockTokens(
    *stream, "a</sect01xb</sect02>c<meta02>d</sectio>e</section>f</long05>g",
    {{"a</sect01xb", 0, 11},
     {"c", 20, 21},
     {"d", 29, 30},
     {"e", 39, 40},
     {"f", 50, 51},
     {"g", 60, 61}});
  AssertBlockTokens(*stream, "</sect0", {{"</sect0", 0, 7}});
  AssertBlockTokens(*stream, "<meta02>", {});

  auto tags = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings("</b>"_b, "</i>"_b)}, tests::MakeCtx());
  AssertBlockTokens(*tags, "xy</b>", {{"xy", 0, 2}});
  AssertBlockTokens(*tags, "ab</", {{"ab</", 0, 4}});
  const std::string x30(30, 'x');
  AssertBlockTokens(*tags, x30 + "</b>q", {{x30, 0, 30}, {"q", 34, 35}});
  AssertBlockTokens(*tags, x30 + "</i", {{x30 + "</i", 0, 33}});
}

TEST_F(MultiDelimitedTokenizerTests,
       many_chars_delimiters_in_the_overlapping_tail_block) {
  auto stream = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings(","_b, ";"_b, "|"_b)}, tests::MakeCtx());
  const std::string x31(31, 'x');
  const std::string x32(32, 'x');
  AssertBlockTokens(*stream, x31 + ";yy|z",
                    {{x31, 0, 31}, {"yy", 32, 34}, {"z", 35, 36}});
  AssertBlockTokens(*stream, x32 + ",y", {{x32, 0, 32}, {"y", 33, 34}});
  AssertBlockTokens(*stream, x32 + ",,", {{x32, 0, 32}});
  auto one = MultiDelimitedTokenizer::Make(
    {.delimiters = tests::Strings(","_b)}, tests::MakeCtx());
  AssertBlockTokens(*one, x31 + ",yy,z",
                    {{x31, 0, 31}, {"yy", 32, 34}, {"z", 35, 36}});
}

TEST_F(MultiDelimitedTokenizerTests, construct) {
  // happy path -- two distinct delimiters.
  {
    auto stream = MultiDelimitedTokenizer::Make(
      {.delimiters = tests::Strings("a"_b, "b"_b)}, tests::MakeCtx());
    ASSERT_NE(nullptr, stream);
    AssertBlockTokens(*stream, "aib", {{"i", 1, 2}});
  }

  {
    auto stream = MultiDelimitedTokenizer::Make(
      MultiDelimitedTokenizer::Options{}, tests::MakeCtx());
    ASSERT_NE(nullptr, stream);
  }
}

TEST_F(MultiDelimitedTokenizerTests, native_fills_match_pull) {
  const std::vector<std::vector<irs::bstring>> delim_sets = {
    {},
    {"a"_b},
    {";"_b, ","_b},
    {";"_b, ","_b, "|"_b, "."_b, ":"_b},
    {"0"_b, "1"_b, "2"_b, "3"_b, "4"_b, "5"_b, "6"_b, "7"_b, "8"_b},
    {"\xFF"_b, ";"_b},
    {"\xFF"_b, "\x80"_b, "0"_b, "1"_b, "2"_b, "3"_b, "4"_b, "5"_b, "6"_b},
    {"foo"_b},
    {"foo"_b, "bar"_b, "baz"_b}};

  std::string huge;
  for (size_t i = 0; i < 1500; ++i) {
    huge += "w" + std::to_string(i) + ";";
  }
  const std::vector<std::string> values = {
    "",
    ";;;",
    "a;b,c|d.e:f",
    "plain",
    ";lead",
    "trail;",
    huge,
    "foobarfoobazbar",
    "a\xFF"
    "b\x80"
    "c;d",
    std::string(100, 'q') + ";" + std::string(50, 'r')};

  for (const auto& delims : delim_sets) {
    auto pull_stream = MultiDelimitedTokenizer::Make(
      {.delimiters = tests::StringsOf(delims)}, tests::MakeCtx());
    auto fill_stream = MultiDelimitedTokenizer::Make(
      {.delimiters = tests::StringsOf(delims)}, tests::MakeCtx());
    for (const auto& v : values) {
      SCOPED_TRACE(testing::Message()
                   << "delims=" << delims.size() << " value.size=" << v.size());
      auto pulled = tests::Analyze(*pull_stream, v);
      ASSERT_TRUE(pulled.has_value());
      std::vector<BlockTok> expected;
      std::vector<std::string> storage;
      storage.reserve(pulled->size());
      for (auto& t : *pulled) {
        storage.emplace_back(std::move(t.term));
        expected.push_back({storage.back(), t.offs_start, t.offs_end});
      }
      AssertBlockTokens(*fill_stream, v, expected);
    }
  }
}

TEST_F(MultiDelimitedTokenizerTests, column_fill_matches_per_value) {
  const std::vector<std::vector<irs::bstring>> delim_sets = {
    {},
    {"a"_b},
    {";"_b, ","_b},
    {";"_b, ","_b, "|"_b, "."_b, ":"_b},
    {"0"_b, "1"_b, "2"_b, "3"_b, "4"_b, "5"_b, "6"_b, "7"_b, "8"_b},
    {"foo"_b},
    {"foo"_b, "bar"_b, "baz"_b}};

  std::string huge;
  for (size_t i = 0; i < 1500; ++i) {
    huge += "w" + std::to_string(i) + ";";
  }
  const std::vector<std::string> values = {
    "",
    ";;;",
    "a;b,c|d.e:f",
    "plain",
    ";lead",
    "trail;",
    huge,
    "foobarfoobazbar",
    std::string(100, 'q') + ";" + std::string(50, 'r')};

  struct Tok {
    std::string term;
    uint32_t start;
    uint32_t end;
    bool operator==(const Tok&) const = default;
  };

  for (const auto& delims : delim_sets) {
    auto column_stream = MultiDelimitedTokenizer::Make(
      {.delimiters = tests::StringsOf(delims)}, tests::MakeCtx());
    auto per_value = MultiDelimitedTokenizer::Make(
      {.delimiters = tests::StringsOf(delims)}, tests::MakeCtx());

    std::vector<std::vector<Tok>> expected(values.size());
    for (size_t v = 0; v < values.size(); ++v) {
      auto tokens = tests::Analyze(*per_value, values[v]);
      ASSERT_TRUE(tokens.has_value());
      for (auto& t : *tokens) {
        expected[v].push_back({std::move(t.term), t.offs_start, t.offs_end});
      }
    }

    std::vector<duckdb::string_t> vals;
    for (size_t i = 0; i < values.size(); ++i) {
      vals.emplace_back(values[i].data(),
                        static_cast<uint32_t>(values[i].size()));
    }
    std::vector<std::vector<Tok>> got(values.size());
    const auto collect = [&](irs::TokenBatch& batch,
                             std::span<const irs::DocRun> runs) {
      uint32_t tok = 0;
      for (const auto& run : runs) {
        for (uint32_t j = 0; j < run.ntokens; ++j, ++tok) {
          const auto& t = batch.terms[tok];
          got[run.doc - 1].push_back({std::string{t.GetData(), t.GetSize()},
                                      batch.offs_start[tok],
                                      batch.offs_end[tok]});
        }
      }
    };
    tests::FnTokenSink sink{irs::TokenLayout::TermsPosOffs, collect};
    tests::FillColumn(*column_stream, vals, 1, sink.writer, sink.layout);
    sink.writer.Finish();

    for (size_t v = 0; v < values.size(); ++v) {
      SCOPED_TRACE(testing::Message()
                   << "delims=" << delims.size() << " doc=" << v + 1);
      ASSERT_EQ(expected[v], got[v]);
    }
  }
}

TEST_F(MultiDelimitedTokenizerTests, long_needle_oracle) {
  uint64_t seed = 0x9e3779b9;
  const auto next = [&] {
    seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
    return static_cast<size_t>(seed >> 33);
  };
  for (size_t needle_len = 9; needle_len <= 20; ++needle_len) {
    std::string needle;
    for (size_t i = 0; i < needle_len; ++i) {
      needle += static_cast<char>('a' + next() % 2);
    }
    auto stream = MultiDelimitedTokenizer::Make(
      {.delimiters = tests::Strings(needle)}, tests::MakeCtx());
    for (size_t iter = 0; iter < 60; ++iter) {
      std::string v;
      const size_t len = next() % 60;
      for (size_t i = 0; i < len; ++i) {
        if (next() % 5 == 0) {
          v += needle;
        } else {
          v += static_cast<char>('a' + next() % 2);
        }
      }
      const std::string_view vv{v};
      std::vector<BlockTok> expected;
      for (size_t at = 0, tok = 0;;) {
        const size_t hit = v.find(needle, at);
        const size_t end = hit == std::string::npos ? v.size() : hit;
        if (end != tok) {
          expected.push_back({vv.substr(tok, end - tok),
                              static_cast<uint32_t>(tok),
                              static_cast<uint32_t>(end)});
        }
        if (hit == std::string::npos) {
          break;
        }
        at = tok = hit + needle.size();
      }
      SCOPED_TRACE(testing::Message() << "needle=" << needle << " iter=" << iter
                                      << " value.size=" << v.size());
      AssertBlockTokens(*stream, v, expected);
    }
  }
}

TEST_F(MultiDelimitedTokenizerTests, short_needle_oracle) {
  uint64_t seed = 0x51ab0de;
  const auto next = [&] {
    seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
    return static_cast<size_t>(seed >> 33);
  };
  for (size_t needle_len = 1; needle_len <= 8; ++needle_len) {
    for (size_t variant = 0; variant < 4; ++variant) {
      std::string needle;
      for (size_t i = 0; i < needle_len; ++i) {
        needle += static_cast<char>('a' + next() % 2);
      }
      auto stream = MultiDelimitedTokenizer::Make(
        {.delimiters = tests::Strings(needle)}, tests::MakeCtx());
      for (size_t iter = 0; iter < 60; ++iter) {
        std::string v;
        const size_t len = next() % 120;
        for (size_t i = 0; i < len; ++i) {
          if (next() % 6 == 0) {
            v += needle;
          } else if (next() % 16 == 0) {
            v.append(next() % 400, 'x');
          } else {
            v += static_cast<char>('a' + next() % 3);
          }
        }
        const std::string_view vv{v};
        std::vector<BlockTok> expected;
        for (size_t at = 0, tok = 0;;) {
          const size_t hit = v.find(needle, at);
          const size_t end = hit == std::string::npos ? v.size() : hit;
          if (end != tok) {
            expected.push_back({vv.substr(tok, end - tok),
                                static_cast<uint32_t>(tok),
                                static_cast<uint32_t>(end)});
          }
          if (hit == std::string::npos) {
            break;
          }
          at = tok = hit + needle.size();
        }
        SCOPED_TRACE(testing::Message() << "needle=" << needle << " iter="
                                        << iter << " value.size=" << v.size());
        AssertBlockTokens(*stream, v, expected);
      }
    }
  }
}

TEST_F(MultiDelimitedTokenizerTests, multi_string_oracle) {
  uint64_t seed = 0x7edd1e;
  const auto next = [&] {
    seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
    return static_cast<size_t>(seed >> 33);
  };
  constexpr std::string_view kAlphabet = "ab</";
  for (size_t variant = 0; variant < 200; ++variant) {
    std::vector<std::string> needles;
    for (auto n = 2 + next() % 11; n != 0; --n) {
      std::string needle;
      for (auto len = 1 + next() % (variant % 2 == 0 ? 5 : 2); len != 0;
           --len) {
        needle += kAlphabet[next() % kAlphabet.size()];
      }
      if (absl::c_none_of(needles, [&](const std::string& other) {
            return other.starts_with(needle) || needle.starts_with(other);
          })) {
        needles.push_back(std::move(needle));
      }
    }
    if (needles.size() < 2) {
      continue;
    }
    std::vector<irs::bstring> delimiters;
    for (const auto& needle : needles) {
      delimiters.emplace_back(
        reinterpret_cast<const irs::byte_type*>(needle.data()), needle.size());
    }
    auto stream = MultiDelimitedTokenizer::Make(
      {.delimiters = tests::StringsOf(delimiters)}, tests::MakeCtx());
    for (size_t iter = 0; iter < 20; ++iter) {
      std::string v;
      for (auto len = next() % 300; len != 0; --len) {
        v += next() % 4 == 0 ? kAlphabet[next() % kAlphabet.size()]
                             : static_cast<char>('c' + next() % 20);
      }
      const std::string_view vv{v};
      const auto match_at = [&](size_t at) -> size_t {
        for (const auto& needle : needles) {
          if (vv.substr(at).starts_with(needle)) {
            return needle.size();
          }
        }
        return 0;
      };
      std::vector<BlockTok> expected;
      size_t tok = 0;
      for (size_t at = 0; at < v.size();) {
        const size_t size = match_at(at);
        if (size == 0) {
          ++at;
          continue;
        }
        if (at != tok) {
          expected.push_back({vv.substr(tok, at - tok),
                              static_cast<uint32_t>(tok),
                              static_cast<uint32_t>(at)});
        }
        at = tok = at + size;
      }
      if (tok != v.size()) {
        expected.push_back({vv.substr(tok), static_cast<uint32_t>(tok),
                            static_cast<uint32_t>(v.size())});
      }
      SCOPED_TRACE(testing::Message() << "variant=" << variant << " iter="
                                      << iter << " value.size=" << v.size());
      AssertBlockTokens(*stream, v, expected);
    }
  }
}

TEST_F(MultiDelimitedTokenizerTests, many_single_char_delimiters_oracle) {
  uint64_t seed = 0xde11a5;
  const auto next = [&] {
    seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
    return static_cast<size_t>(seed >> 33);
  };
  for (size_t variant = 0; variant < 24; ++variant) {
    const size_t count = 9 + variant % 16;
    const bool spread = variant % 3 == 0;
    std::vector<irs::bstring> delimiters;
    bool is_delim[256]{};
    while (delimiters.size() < count) {
      const auto b = static_cast<irs::byte_type>(spread ? next() % 256
                                                        : 0x20 + next() % 0x60);
      if (is_delim[b]) {
        continue;
      }
      is_delim[b] = true;
      delimiters.emplace_back(1, b);
    }
    auto stream = MultiDelimitedTokenizer::Make(
      {.delimiters = tests::StringsOf(delimiters)}, tests::MakeCtx());
    const auto filler = static_cast<char>(std::ranges::find(is_delim, false) -
                                          std::begin(is_delim));
    for (size_t iter = 0; iter < 40; ++iter) {
      std::string v;
      const size_t len = next() % 200;
      for (size_t i = 0; i < len; ++i) {
        if (next() % 32 == 0) {
          v.append(next() % 400, filler);
          continue;
        }
        v += static_cast<char>(next() % 4 == 0 ? next() % 256
                                               : 0x20 + next() % 0x60);
      }
      const std::string_view vv{v};
      std::vector<BlockTok> expected;
      size_t tok = 0;
      for (size_t i = 0; i <= v.size(); ++i) {
        if (i != v.size() && !is_delim[static_cast<irs::byte_type>(v[i])]) {
          continue;
        }
        if (i != tok) {
          expected.push_back({vv.substr(tok, i - tok),
                              static_cast<uint32_t>(tok),
                              static_cast<uint32_t>(i)});
        }
        tok = i + 1;
      }
      SCOPED_TRACE(testing::Message() << "variant=" << variant << " iter="
                                      << iter << " value.size=" << v.size());
      AssertBlockTokens(*stream, v, expected);
    }
  }
}
