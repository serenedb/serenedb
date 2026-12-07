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
#include <absl/strings/str_split.h>

#include <cctype>
#include <iresearch/analysis/shingle_tokenizer.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/utils/string.hpp>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "mock_tokenizer.hpp"
#include "test_resources.hpp"
#include "tests_shared.hpp"
#include "token_sink_utils.hpp"

namespace {

using irs::analysis::ShingleTokenizer;

class WhitespaceTokenizer final
  : public tests::MockTokenizer<WhitespaceTokenizer,
                                irs::TokenTraits{.offsets = true}> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "test_whitespace";
  }
  template<irs::TokenLayout L>
  bool DoFill(duckdb::string_t raw, irs::TokenSink& sink) {
    const std::string_view data{raw.GetData(), raw.GetSize()};
    size_t p = 0;
    while (p < data.size()) {
      while (p < data.size() && data[p] == ' ') {
        ++p;
      }
      if (p >= data.size()) {
        break;
      }
      const auto start = p;
      while (p < data.size() && data[p] != ' ') {
        ++p;
      }
      sink.EmitSlice<L>(
        data.data(), data.data() + data.size(),
        irs::Offs{static_cast<uint32_t>(start), static_cast<uint32_t>(p)});
    }
    return true;
  }
};

class StopwordTokenizer final
  : public tests::MockTokenizer<StopwordTokenizer,
                                irs::TokenTraits{.explicit_pos = true}> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "test_stopword";
  }
  template<irs::TokenLayout L>
  bool DoFill(duckdb::string_t raw, irs::TokenSink& sink) {
    const std::string_view data{raw.GetData(), raw.GetSize()};
    size_t p = 0;
    uint32_t pos = 0;
    uint32_t skipped = 0;
    while (p < data.size()) {
      while (p < data.size() && data[p] == ' ') {
        ++p;
      }
      if (p >= data.size()) {
        break;
      }
      const auto start = p;
      while (p < data.size() && data[p] != ' ') {
        ++p;
      }
      const auto w = data.substr(start, p - start);
      if (w == "the") {
        ++skipped;
        continue;
      }
      pos += 1 + skipped;
      skipped = 0;
      sink.Emit<L>(irs::MakeTermView(w), pos);
    }
    return true;
  }
};

class UpperTokenizer final : public tests::MockTokenizer<UpperTokenizer> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "test_upper";
  }
  template<irs::TokenLayout L>
  bool DoFill(duckdb::string_t raw, irs::TokenSink& sink) {
    const std::string_view data{raw.GetData(), raw.GetSize()};
    size_t p = 0;
    while (p < data.size()) {
      while (p < data.size() && data[p] == ' ') {
        ++p;
      }
      if (p >= data.size()) {
        break;
      }
      const auto start = p;
      while (p < data.size() && data[p] != ' ') {
        ++p;
      }
      const auto w = data.substr(start, p - start);
      _buf.assign(w.size(), 0);
      for (size_t i = 0; i < w.size(); ++i) {
        _buf[i] = static_cast<irs::byte_type>(
          std::toupper(static_cast<unsigned char>(w[i])));
      }
      tests::EmitCopy<L>(sink, irs::bytes_view{_buf.data(), _buf.size()});
    }
    return true;
  }

 private:
  irs::bstring _buf;
};

class StackedTokenizer final
  : public tests::MockTokenizer<StackedTokenizer,
                                irs::TokenTraits{.explicit_pos = true}> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "test_stacked";
  }
  template<irs::TokenLayout L>
  bool DoFill(duckdb::string_t raw, irs::TokenSink& sink) {
    const std::string_view data{raw.GetData(), raw.GetSize()};
    uint32_t pos = irs::pos_limits::min();
    for (const auto word : absl::StrSplit(data, ' ', absl::SkipEmpty())) {
      for (const auto alt : absl::StrSplit(word, '|')) {
        sink.Emit<L>(irs::MakeTermView(alt), pos);
      }
      ++pos;
    }
    return true;
  }
};

ShingleTokenizer MakeAnalyzer(uint32_t min, uint32_t max, bool output_unigrams,
                              bool fallback_unigrams = false) {
  return ShingleTokenizer{std::make_unique<WhitespaceTokenizer>(),
                          {
                            .min_shingle_size = min,
                            .max_shingle_size = max,
                            .output_unigrams = output_unigrams,
                            .fallback_unigrams = fallback_unigrams,
                          }};
}

std::string ToString(irs::bytes_view v) {
  return std::string{irs::ViewCast<char>(v)};
}

std::string Shingle(std::initializer_list<std::string_view> tokens) {
  std::string out;
  for (auto t : tokens) {
    if (!out.empty()) {
      out.push_back(
        static_cast<char>(irs::analysis::ShingleTokenizer::kDefaultSeparator));
    }
    out.append(t);
  }
  return out;
}

std::vector<std::string> Emit(irs::analysis::Tokenizer& analyzer,
                              std::string_view data) {
  auto terms = tests::AnalyzeTerms(analyzer, data);
  EXPECT_TRUE(terms.has_value());
  return terms.value_or(std::vector<std::string>{});
}

using TermInc = std::pair<std::string, uint32_t>;
std::vector<TermInc> EmitWithInc(irs::analysis::Tokenizer& analyzer,
                                 std::string_view data) {
  irs::ValueAnalyzer value_analyzer{TestAlloc()};
  irs::ValueTokens<irs::TokenLayout::TermsPos> tokens{analyzer.Traits(),
                                                      TestAlloc()};
  EXPECT_TRUE(value_analyzer.Analyze(
    analyzer, duckdb::string_t{data.data(), static_cast<uint32_t>(data.size())},
    tokens));
  const auto terms = tokens.terms();
  const auto pos = tokens.pos();
  std::vector<TermInc> out;
  uint32_t prev = 0;
  for (size_t i = 0; i < terms.size(); ++i) {
    out.emplace_back(ToString(terms[i].AsBytesView()), pos[i] - prev);
    prev = pos[i];
  }
  return out;
}

using TermOffs = std::tuple<std::string, uint32_t, uint32_t>;
std::vector<TermOffs> EmitWithOffs(irs::analysis::Tokenizer& analyzer,
                                   std::string_view data) {
  irs::ValueAnalyzer value_analyzer{TestAlloc()};
  irs::ValueTokens<irs::TokenLayout::TermsPosOffs> tokens{
    irs::TokenTraits{.explicit_pos = true, .offsets = true}, TestAlloc()};
  EXPECT_TRUE(value_analyzer.Analyze(analyzer, tests::ToStringT(data), tokens));
  const auto terms = tokens.terms();
  std::vector<TermOffs> out;
  for (size_t i = 0; i != terms.size(); ++i) {
    out.emplace_back(ToString(terms[i].AsBytesView()), tokens.offs_start()[i],
                     tokens.offs_end()[i]);
  }
  return out;
}

irs::bstring StoreOf(irs::analysis::Tokenizer& analyzer,
                     std::string_view data) {
  irs::ValueAnalyzer value_analyzer{TestAlloc()};
  irs::ValueTokens tokens{TestAlloc()};
  EXPECT_TRUE(value_analyzer.Analyze(
    analyzer, duckdb::string_t{data.data(), static_cast<uint32_t>(data.size())},
    tokens));
  return irs::bstring{tokens.store()};
}

irs::bstring Bytes(std::string_view s) {
  return irs::bstring{irs::ViewCast<irs::byte_type>(s)};
}

class EmitThenFailTokenizer final
  : public tests::MockTokenizer<EmitThenFailTokenizer> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "test_emit_then_fail";
  }
  template<irs::TokenLayout L>
  bool DoFill(duckdb::string_t raw, irs::TokenSink& sink) {
    const std::string_view data{raw.GetData(), raw.GetSize()};
    if (data.starts_with("poison")) {
      tests::EmitCopy<L>(sink, irs::ViewCast<irs::byte_type>(data));
      return false;
    }
    size_t p = 0;
    while (p < data.size()) {
      while (p < data.size() && data[p] == ' ') {
        ++p;
      }
      if (p >= data.size()) {
        break;
      }
      const auto start = p;
      while (p < data.size() && data[p] != ' ') {
        ++p;
      }
      tests::EmitCopy<L>(
        sink, irs::ViewCast<irs::byte_type>(data.substr(start, p - start)));
    }
    return true;
  }
};

struct RowFill {
  std::vector<std::pair<std::string, uint32_t>> tokens;
  std::vector<std::pair<irs::doc_id_t, irs::bstring>> stores;
};

class StoreCalls final : public irs::StoreSink {
 public:
  explicit StoreCalls(RowFill& out) noexcept : _out{&out} {}

  void OnStore(irs::doc_id_t doc, irs::bytes_view blob) final {
    _out->stores.emplace_back(doc, irs::bstring{blob});
  }

 private:
  RowFill* _out;
};

template<typename Fill>
RowFill CollectFill(Fill&& fill) {
  RowFill out;
  const auto collect = [&](irs::TokenBatch& batch,
                           std::span<const irs::DocRun> runs) {
    uint32_t tok = 0;
    for (const auto& run : runs) {
      for (uint32_t j = 0; j < run.ntokens; ++j, ++tok) {
        const auto& t = batch.terms[tok];
        out.tokens.emplace_back(std::string{t.GetData(), t.GetSize()},
                                batch.pos[tok]);
      }
    }
  };
  tests::FnTokenSink sink{irs::TokenLayout::TermsPos, collect};
  StoreCalls store{out};
  sink.writer.Bind(sink, &store);
  fill(sink.writer, sink.layout);
  sink.writer.Finish();
  return out;
}

void AssertRowFillMatchesPerValue(ShingleTokenizer& analyzer,
                                  const std::vector<std::string>& values) {
  std::vector<duckdb::string_t> vals;
  for (const auto& v : values) {
    vals.push_back(tests::ToStringT(v));
  }
  constexpr irs::doc_id_t kDoc = 7;
  const auto per_value =
    CollectFill([&](irs::TokenSink& w, irs::TokenLayout layout) {
      for (const auto& v : vals) {
        analyzer.Fill(v, kDoc, w, {layout});
      }
    });
  const auto row = CollectFill([&](irs::TokenSink& w, irs::TokenLayout layout) {
    const auto fmt = tests::ValuesFormat(vals);
    analyzer.FillRow(fmt, 0, static_cast<uint32_t>(vals.size()), kDoc, w,
                     {layout});
  });
  EXPECT_EQ(per_value.tokens, row.tokens);
  EXPECT_TRUE(per_value.stores.empty());
  EXPECT_TRUE(row.stores.empty());
}

}  // namespace

TEST(ShingleTokenizerTest, traits) {
  {
    auto analyzer = MakeAnalyzer(2, 2, true);
    const auto traits = analyzer.Traits();
    EXPECT_TRUE(traits.explicit_pos);
    EXPECT_TRUE(traits.offsets);
    EXPECT_FALSE(traits.store);
  }
  {
    auto analyzer = MakeAnalyzer(2, 2, false);
    EXPECT_FALSE(analyzer.Traits().explicit_pos);
  }
  {
    auto analyzer = MakeAnalyzer(2, 2, false, true);
    EXPECT_FALSE(analyzer.Traits().explicit_pos);
  }
  {
    auto analyzer = MakeAnalyzer(2, 3, false);
    EXPECT_TRUE(analyzer.Traits().explicit_pos);
  }
}

TEST(ShingleTokenizerTest, bigrams_with_unigrams) {
  auto analyzer = MakeAnalyzer(2, 2, true);
  const std::vector<std::string> expected{
    "quick", Shingle({"quick", "brown"}), "brown", Shingle({"brown", "fox"}),
    "fox",
  };
  EXPECT_EQ(expected, Emit(analyzer, "quick brown fox"));
}

TEST(ShingleTokenizerTest, without_a_base_the_value_is_one_token) {
  const ShingleTokenizer::Options options{.min_shingle_size = 2,
                                          .max_shingle_size = 2};
  auto analyzer = ShingleTokenizer::Make(options, tests::MakeCtx());
  EXPECT_EQ(ShingleTokenizer::ResolveTraits(options), analyzer->Traits());
  EXPECT_EQ(std::vector<std::string>{"quick brown"},
            Emit(*analyzer, "quick brown"));
}

TEST(ShingleTokenizerTest, bigrams_without_unigrams) {
  auto analyzer = MakeAnalyzer(2, 2, false);
  const std::vector<std::string> expected{
    Shingle({"a", "b"}),
    Shingle({"b", "c"}),
  };
  EXPECT_EQ(expected, Emit(analyzer, "a b c"));
}

TEST(ShingleTokenizerTest, default_token_separator_is_a_space) {
  EXPECT_EQ(' ', static_cast<char>(ShingleTokenizer::kDefaultSeparator));
  auto analyzer = MakeAnalyzer(2, 2, true);
  const std::vector<std::string> expected{
    "quick", "quick brown", "brown", "brown fox", "fox",
  };
  EXPECT_EQ(expected, Emit(analyzer, "quick brown fox"));
}

TEST(ShingleTokenizerTest, token_separator_multi_byte) {
  ShingleTokenizer analyzer{std::make_unique<WhitespaceTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 3,
                              .output_unigrams = true,
                              .token_separator = Bytes("::"),
                            }};
  const std::vector<std::string> expected{
    "a", "a::b", "a::b::c", "b", "b::c", "b::c::d", "c", "c::d", "d",
  };
  EXPECT_EQ(expected, Emit(analyzer, "a b c d"));
}

TEST(ShingleTokenizerTest, empty_token_separator_concatenates) {
  ShingleTokenizer analyzer{std::make_unique<WhitespaceTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 3,
                              .output_unigrams = true,
                              .token_separator = {},
                            }};
  const std::vector<std::string> expected{
    "a", "ab", "abc", "b", "bc", "bcd", "c", "cd", "d",
  };
  EXPECT_EQ(expected, Emit(analyzer, "a b c d"));
}

TEST(ShingleTokenizerTest, empty_token_separator_keeps_positions) {
  ShingleTokenizer analyzer{std::make_unique<WhitespaceTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 2,
                              .output_unigrams = true,
                              .token_separator = {},
                            }};
  const std::vector<TermInc> expected{
    {"a", 1}, {"ab", 0}, {"b", 1}, {"bc", 0}, {"c", 1},
  };
  EXPECT_EQ(expected, EmitWithInc(analyzer, "a b c"));
}

TEST(ShingleTokenizerTest, min2_max3_with_unigrams) {
  auto analyzer = MakeAnalyzer(2, 3, true);
  const std::vector<std::string> expected{
    "a", Shingle({"a", "b"}), Shingle({"a", "b", "c"}),
    "b", Shingle({"b", "c"}), Shingle({"b", "c", "d"}),
    "c", Shingle({"c", "d"}), "d",
  };
  EXPECT_EQ(expected, Emit(analyzer, "a b c d"));
}

TEST(ShingleTokenizerTest, single_token_emits_unigram) {
  auto analyzer = MakeAnalyzer(2, 2, true);
  EXPECT_EQ((std::vector<std::string>{"lonely"}), Emit(analyzer, "lonely"));
}

TEST(ShingleTokenizerTest, fallback_unigrams) {
  auto with = MakeAnalyzer(2, 2, false, true);
  EXPECT_EQ((std::vector<std::string>{"solo"}), Emit(with, "solo"));

  auto without = MakeAnalyzer(2, 2, false, false);
  EXPECT_TRUE(Emit(without, "solo").empty());
}

TEST(ShingleTokenizerTest, stores_nothing) {
  auto analyzer = MakeAnalyzer(2, 2, true);
  EXPECT_FALSE(analyzer.Traits().store);
  const std::vector<std::string> expected{
    "a", Shingle({"a", "b"}), "b", Shingle({"b", "c"}), "c",
  };
  EXPECT_EQ(expected, Emit(analyzer, "a b c"));
  EXPECT_TRUE(StoreOf(analyzer, "a b c").empty());
}

TEST(ShingleTokenizerTest, empty_input) {
  auto analyzer = MakeAnalyzer(2, 2, true);
  EXPECT_TRUE(Emit(analyzer, "").empty());
}

TEST(ShingleTokenizerTest, frequent_words_escalation) {
  ShingleTokenizer analyzer{std::make_unique<WhitespaceTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 3,
                              .output_unigrams = false,
                              .frequent_words = {Bytes("the"), Bytes("of")},
                            }};
  const std::vector<std::string> frequent{
    "the",   Shingle({"the", "quick"}),   Shingle({"the", "quick", "brown"}),
    "quick", Shingle({"quick", "brown"}), "brown",
  };
  EXPECT_EQ(frequent, Emit(analyzer, "the quick brown"));
  const std::vector<std::string> rare{
    "quick", Shingle({"quick", "brown"}), "brown", Shingle({"brown", "fox"}),
    "fox",
  };
  EXPECT_EQ(rare, Emit(analyzer, "quick brown fox"));
}

TEST(ShingleTokenizerTest, frequent_words_positions) {
  ShingleTokenizer analyzer{std::make_unique<WhitespaceTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 3,
                              .frequent_words = {Bytes("the")},
                            }};
  const std::vector<TermInc> expected{
    {"the", 1},
    {Shingle({"the", "quick"}), 0},
    {Shingle({"the", "quick", "brown"}), 0},
    {"quick", 1},
    {Shingle({"quick", "brown"}), 0},
    {"brown", 1},
  };
  EXPECT_EQ(expected, EmitWithInc(analyzer, "the quick brown"));
}

TEST(ShingleTokenizerTest, frequent_words_escalation_skips_widths) {
  ShingleTokenizer analyzer{std::make_unique<WhitespaceTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 4,
                              .output_unigrams = false,
                              .frequent_words = {Bytes("the")},
                            }};
  const std::vector<std::string> expected{
    "alpha",
    Shingle({"alpha", "beta"}),
    Shingle({"alpha", "beta", "gamma", "the"}),
    "beta",
    Shingle({"beta", "gamma"}),
    Shingle({"beta", "gamma", "the"}),
    Shingle({"beta", "gamma", "the", "delta"}),
    "gamma",
    Shingle({"gamma", "the"}),
    Shingle({"gamma", "the", "delta"}),
    "the",
    Shingle({"the", "delta"}),
    "delta",
  };
  EXPECT_EQ(expected, Emit(analyzer, "alpha beta gamma the delta"));
}

TEST(ShingleTokenizerTest, lucene_filler_gap) {
  ShingleTokenizer analyzer{std::make_unique<StopwordTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 2,
                              .output_unigrams = true,
                            }};
  const std::vector<std::string> expected{"quick", "brown"};
  EXPECT_EQ(expected, Emit(analyzer, "quick the brown"));
}

TEST(ShingleTokenizerTest, lucene_filler_positions) {
  ShingleTokenizer analyzer{std::make_unique<StopwordTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 2,
                              .output_unigrams = true,
                            }};
  const std::vector<TermInc> expected{
    {"quick", 1},
    {"brown", 2},
  };
  EXPECT_EQ(expected, EmitWithInc(analyzer, "quick the brown"));

  const std::vector<TermInc> longer{
    {"quick", 1},
    {"brown", 2},
    {Shingle({"brown", "fox"}), 0},
    {"fox", 1},
  };
  EXPECT_EQ(longer, EmitWithInc(analyzer, "quick the brown fox"));
}

TEST(ShingleTokenizerTest, gap_stores_nothing) {
  ShingleTokenizer analyzer{std::make_unique<StopwordTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 2,
                              .output_unigrams = true,
                            }};
  EXPECT_TRUE(StoreOf(analyzer, "quick the brown").empty());
  EXPECT_EQ((std::vector<std::string>{"quick", "brown",
                                      Shingle({"brown", "fox"}), "fox"}),
            Emit(analyzer, "quick the brown fox"));
}

TEST(ShingleTokenizerTest, positions_bigrams_with_unigrams) {
  auto analyzer = MakeAnalyzer(2, 2, true);
  const std::vector<TermInc> expected{
    {"quick", 1}, {Shingle({"quick", "brown"}), 0},
    {"brown", 1}, {Shingle({"brown", "fox"}), 0},
    {"fox", 1},
  };
  EXPECT_EQ(expected, EmitWithInc(analyzer, "quick brown fox"));
}

TEST(ShingleTokenizerTest, positions_min2_max3) {
  auto analyzer = MakeAnalyzer(2, 3, true);
  const std::vector<TermInc> expected{
    {"a", 1}, {Shingle({"a", "b"}), 0}, {Shingle({"a", "b", "c"}), 0},
    {"b", 1}, {Shingle({"b", "c"}), 0}, {Shingle({"b", "c", "d"}), 0},
    {"c", 1}, {Shingle({"c", "d"}), 0}, {"d", 1},
  };
  EXPECT_EQ(expected, EmitWithInc(analyzer, "a b c d"));
}

TEST(ShingleTokenizerTest, positions_without_unigrams) {
  auto analyzer = MakeAnalyzer(2, 2, false);
  const std::vector<TermInc> expected{
    {Shingle({"a", "b"}), 1},
    {Shingle({"b", "c"}), 1},
  };
  EXPECT_EQ(expected, EmitWithInc(analyzer, "a b c"));
}

TEST(ShingleTokenizerTest, generated_base_tokens_are_copied) {
  ShingleTokenizer analyzer{std::make_unique<UpperTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 2,
                              .output_unigrams = true,
                            }};
  const std::string a = "alphabetlongword";
  const std::string b = "betatokenlongword";
  const auto input = a + " " + b;
  std::string A = a;
  std::string B = b;
  for (auto& c : A) {
    c = static_cast<char>(std::toupper(c));
  }
  for (auto& c : B) {
    c = static_cast<char>(std::toupper(c));
  }
  const std::vector<std::string> expected{A, Shingle({A, B}), B};
  EXPECT_EQ(expected, Emit(analyzer, input));
}

TEST(ShingleTokenizerTest, column_fill_matches_per_value) {
  auto analyzer = MakeAnalyzer(2, 3, true);
  const std::vector<std::string> values{"quick brown fox", "a b c d", "lonely",
                                        "", "one two"};

  std::vector<std::vector<std::string>> expected;
  for (const auto& v : values) {
    expected.push_back(Emit(analyzer, v));
  }

  std::vector<duckdb::string_t> vals;
  for (size_t i = 0; i < values.size(); ++i) {
    vals.emplace_back(values[i].data(),
                      static_cast<uint32_t>(values[i].size()));
  }
  std::vector<std::vector<std::string>> got(values.size());
  const auto collect = [&](irs::TokenBatch& batch,
                           std::span<const irs::DocRun> runs) {
    uint32_t tok = 0;
    for (const auto& run : runs) {
      for (uint32_t j = 0; j < run.ntokens; ++j, ++tok) {
        const auto& t = batch.terms[tok];
        got[run.doc - 1].emplace_back(t.GetData(), t.GetSize());
      }
    }
  };
  tests::FnTokenSink sink{irs::TokenLayout::TermsPos, collect};
  tests::FillColumn(analyzer, vals, 1, sink.writer, sink.layout);
  sink.writer.Finish();
  EXPECT_EQ(expected, got);
}

TEST(ShingleTokenizerTest, empty_separator_column_fill_matches_per_value) {
  ShingleTokenizer analyzer{std::make_unique<WhitespaceTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 3,
                              .output_unigrams = true,
                              .token_separator = {},
                            }};
  const std::vector<std::string> values{"quick brown fox", "a b c d", "lonely",
                                        "", "one two"};

  std::vector<std::vector<std::string>> expected;
  for (const auto& v : values) {
    expected.push_back(Emit(analyzer, v));
  }

  std::vector<duckdb::string_t> vals;
  for (size_t i = 0; i < values.size(); ++i) {
    vals.emplace_back(values[i].data(),
                      static_cast<uint32_t>(values[i].size()));
  }
  std::vector<std::vector<std::string>> got(values.size());
  const auto collect = [&](irs::TokenBatch& batch,
                           std::span<const irs::DocRun> runs) {
    uint32_t tok = 0;
    for (const auto& run : runs) {
      for (uint32_t j = 0; j < run.ntokens; ++j, ++tok) {
        const auto& t = batch.terms[tok];
        got[run.doc - 1].emplace_back(t.GetData(), t.GetSize());
      }
    }
  };
  tests::FnTokenSink sink{irs::TokenLayout::TermsPos, collect};
  tests::FillColumn(analyzer, vals, 1, sink.writer, sink.layout);
  sink.writer.Finish();
  EXPECT_EQ(expected, got);
}

TEST(ShingleTokenizerTest, column_fill_wave_split_matches_per_value) {
  auto analyzer = MakeAnalyzer(2, 3, true);
  auto per_value = MakeAnalyzer(2, 3, true);
  ASSERT_TRUE(analyzer.Traits().explicit_pos);

  const std::string value = "w1 w2 w3 w4";
  const auto incs = EmitWithInc(per_value, value);
  ASSERT_EQ(9, incs.size());
  std::vector<TermInc> expected_one;
  uint32_t pos = 0;
  for (const auto& [term, inc] : incs) {
    pos += inc;
    expected_one.emplace_back(term, pos);
  }

  constexpr size_t kDocs = 240;
  ASSERT_GT(kDocs * 9, 2 * irs::TokenBatch::kCapacity);

  std::vector<duckdb::string_t> vals;
  for (size_t i = 0; i < kDocs; ++i) {
    vals.emplace_back(value.data(), static_cast<uint32_t>(value.size()));
  }
  std::vector<std::vector<TermInc>> got(kDocs);
  bool saw_tail_open = false;
  const auto collect = [&](irs::TokenBatch& batch, irs::DocRuns runs) {
    saw_tail_open |= runs.tail_open;
    uint32_t tok = 0;
    for (const auto& run : runs) {
      for (uint32_t j = 0; j < run.ntokens; ++j, ++tok) {
        const auto& t = batch.terms[tok];
        got[run.doc - 1].emplace_back(std::string{t.GetData(), t.GetSize()},
                                      batch.pos[tok]);
      }
    }
  };
  tests::FnTokenSink sink{irs::TokenLayout::TermsPos, collect};
  tests::FillColumn(analyzer, vals, 1, sink.writer, sink.layout);
  sink.writer.Finish();

  ASSERT_TRUE(saw_tail_open);
  for (size_t v = 0; v < kDocs; ++v) {
    SCOPED_TRACE(testing::Message() << "doc=" << v + 1);
    ASSERT_EQ(expected_one, got[v]);
  }
}

TEST(ShingleTokenizerTest, failed_base_fill_does_not_leak_into_next_value) {
  ShingleTokenizer analyzer{std::make_unique<EmitThenFailTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 2,
                              .output_unigrams = true,
                            }};
  EXPECT_FALSE(tests::AnalyzeTerms(analyzer, "poison").has_value());
  const std::vector<std::string> expected{
    "w1", Shingle({"w1", "w2"}), "w2", Shingle({"w2", "w3"}), "w3",
  };
  EXPECT_EQ(expected, Emit(analyzer, "w1 w2 w3"));
}

TEST(ShingleTokenizerTest, fill_row_matches_per_value) {
  auto analyzer = MakeAnalyzer(2, 3, true);
  AssertRowFillMatchesPerValue(analyzer,
                               {"quick brown fox", "", "lonely", "a b c d"});
}

TEST(ShingleTokenizerTest, fill_row_keeps_gaps_per_element) {
  ShingleTokenizer analyzer{std::make_unique<StopwordTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 2,
                              .output_unigrams = true,
                            }};
  AssertRowFillMatchesPerValue(analyzer, {"quick the brown", "the fox"});
}

TEST(ShingleTokenizerTest, fill_row_drops_a_failed_element) {
  ShingleTokenizer analyzer{std::make_unique<EmitThenFailTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 2,
                              .output_unigrams = true,
                            }};
  AssertRowFillMatchesPerValue(analyzer, {"w1 w2", "poison", "w3"});
}

TEST(ShingleTokenizerTest, fill_row_stores_nothing) {
  auto analyzer = MakeAnalyzer(2, 2, true);
  const std::vector<duckdb::string_t> vals{tests::ToStringT("quick brown"),
                                           tests::ToStringT("fox")};
  const auto row = CollectFill([&](irs::TokenSink& w, irs::TokenLayout layout) {
    const auto fmt = tests::ValuesFormat(vals);
    analyzer.FillRow(fmt, 0, static_cast<uint32_t>(vals.size()), 1, w,
                     {layout});
  });
  EXPECT_FALSE(row.tokens.empty());
  EXPECT_TRUE(row.stores.empty());
}

TEST(ShingleTokenizerTest, stacked_tokens_shingle_along_one_path) {
  ShingleTokenizer analyzer{std::make_unique<StackedTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 2,
                              .output_unigrams = true,
                            }};
  const auto emitted = Emit(analyzer, "x b|c y");
  const auto has = [&](std::string_view term) {
    return absl::c_linear_search(emitted, term);
  };
  EXPECT_TRUE(has(Shingle({"x", "b"})));
  EXPECT_TRUE(has(Shingle({"c", "y"})));
  EXPECT_FALSE(has(Shingle({"x", "c"})));
  EXPECT_FALSE(has(Shingle({"b", "y"})));
}

TEST(ShingleTokenizerTest, offsets_run_from_first_to_last_word) {
  auto analyzer = MakeAnalyzer(2, 3, true);
  EXPECT_EQ((std::vector<TermOffs>{
              {"the", 0, 3},
              {Shingle({"the", "quick"}), 0, 10},
              {Shingle({"the", "quick", "brown"}), 0, 16},
              {"quick", 5, 10},
              {Shingle({"quick", "brown"}), 5, 16},
              {Shingle({"quick", "brown", "fox"}), 5, 20},
              {"brown", 11, 16},
              {Shingle({"brown", "fox"}), 11, 20},
              {"fox", 17, 20},
            }),
            EmitWithOffs(analyzer, "the  quick brown fox"));

  auto bare = MakeAnalyzer(2, 2, false);
  EXPECT_EQ((std::vector<TermOffs>{
              {Shingle({"a", "b"}), 0, 3},
              {Shingle({"b", "c"}), 2, 6},
            }),
            EmitWithOffs(bare, "a b  c"));

  ShingleTokenizer frequent{std::make_unique<WhitespaceTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 4,
                              .frequent_words = {Bytes("the")},
                            }};
  EXPECT_EQ((std::vector<TermOffs>{
              {"alpha", 0, 5},
              {Shingle({"alpha", "beta"}), 0, 10},
              {Shingle({"alpha", "beta", "gamma", "the"}), 0, 20},
              {"beta", 6, 10},
              {Shingle({"beta", "gamma"}), 6, 16},
              {Shingle({"beta", "gamma", "the"}), 6, 20},
              {Shingle({"beta", "gamma", "the", "delta"}), 6, 26},
              {"gamma", 11, 16},
              {Shingle({"gamma", "the"}), 11, 20},
              {Shingle({"gamma", "the", "delta"}), 11, 26},
              {"the", 17, 20},
              {Shingle({"the", "delta"}), 17, 26},
              {"delta", 21, 26},
            }),
            EmitWithOffs(frequent, "alpha beta gamma the delta"));
}

TEST(ShingleTokenizerTest, offsets_cover_the_value_without_base_offsets) {
  ShingleTokenizer analyzer{std::make_unique<StackedTokenizer>(),
                            {
                              .min_shingle_size = 2,
                              .max_shingle_size = 2,
                              .output_unigrams = true,
                            }};
  EXPECT_FALSE(analyzer.Traits().offsets);
  const auto tokens = EmitWithOffs(analyzer, "x b|c y");
  ASSERT_EQ(6U, tokens.size());
  for (const auto& [term, start, end] : tokens) {
    EXPECT_EQ(0U, start) << term;
    EXPECT_EQ(7U, end) << term;
  }
}

TEST(ShingleTokenizerTest, memory_usage_accounts_scratch) {
  auto analyzer = MakeAnalyzer(2, 2, true);
  const auto before = analyzer.MemoryUsage();
  ASSERT_FALSE(Emit(analyzer, "quick brown fox").empty());
  EXPECT_GE(analyzer.MemoryUsage(), sizeof(irs::TokenSink));
  EXPECT_GT(analyzer.MemoryUsage(), before);
}
