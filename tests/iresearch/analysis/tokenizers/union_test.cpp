////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <vector>

#include "gtest/gtest.h"
#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/analysis/tokenizers/keyword.hpp"
#include "iresearch/analysis/tokenizers/ngram.hpp"
#include "iresearch/analysis/tokenizers/union.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "tests/iresearch/mock_tokenizer.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_config.hpp"
#include "tests/iresearch/text_chain.hpp"
#include "tests/iresearch/token_sink_utils.hpp"

namespace {

struct UnionToken {
  std::string_view value;
  uint32_t inc;
  uint32_t pos;
};

using UnionTokens = std::vector<UnionToken>;

// Assert a union tokenizer produces the expected token sequence.
// No offset checking; union does not produce offsets.
void AssertUnion(irs::analysis::Tokenizer* u, const std::string& data,
                 const UnionTokens& expected_tokens) {
  SCOPED_TRACE(data);
  ASSERT_FALSE(u->Traits().offsets) << "Union must not produce offsets";
  const auto tokens = tests::Analyze(*u, data, irs::TokenLayout::TermsPos);
  ASSERT_TRUE(tokens.has_value());
  auto expected = expected_tokens.begin();
  for (const auto& tok : *tokens) {
    SCOPED_TRACE(testing::Message("Term:") << tok.term);
    ASSERT_NE(expected, expected_tokens.end())
      << "More tokens produced than expected";
    EXPECT_EQ(expected->value, tok.term);
    EXPECT_EQ(expected->pos, tok.pos) << "pos mismatch for: " << tok.term;
    ++expected;
  }
  ASSERT_EQ(expected, expected_tokens.end())
    << "Fewer tokens produced than expected";
}

void AssertUnionMembers(irs::analysis::UnionTokenizer& u,
                        const std::vector<irs::TypeInfo::type_id>& expected) {
  size_t i{0};
  auto visitor = [&expected, &i](const irs::analysis::Tokenizer& a) {
    EXPECT_LT(i, expected.size());
    if (i >= expected.size()) {
      return false;
    }
    EXPECT_EQ(a.type(), expected[i++]);
    return true;
  };
  ASSERT_TRUE(u.VisitMembers(visitor));
  ASSERT_EQ(i, expected.size());
}

irs::analysis::Tokenizer::ptr MakeText(
  std::string_view locale, irs::Case case_convert, bool stemming,
  std::vector<std::string> stopwords = {}) {
  return tests::MakeTextChain({.locale = std::string{locale},
                               .convert = case_convert,
                               .stemming = stemming,
                               .stopwords = std::move(stopwords)});
}

irs::analysis::Tokenizer::ptr MakeNGram(size_t min_gram, size_t max_gram,
                                        bool preserve_original) {
  return irs::analysis::NGramTokenizer::Make(
    irs::analysis::NGramTokenizer::Options{
      .min_gram = min_gram,
      .max_gram = max_gram,
      .preserve_original = preserve_original,
    },
    tests::MakeCtx());
}

}  // namespace

TEST(union_tokenizer_test, consts) {
  static_assert("union" == irs::Type<irs::analysis::UnionTokenizer>::name());
}

TEST(union_tokenizer_test, empty_union) {
  irs::analysis::UnionTokenizer u({});
  const auto tokens =
    tests::Analyze(u, "hello world", irs::TokenLayout::TermsPos);
  ASSERT_TRUE(tokens.has_value());
  ASSERT_TRUE(tokens->empty());
}

TEST(union_tokenizer_test, single_sub) {
  auto text = MakeText("en_US.UTF-8", irs::Case::Lower, /*stemming=*/false);
  ASSERT_NE(nullptr, text);

  std::vector<irs::analysis::Tokenizer::ptr> options;
  options.emplace_back(std::move(text));
  irs::analysis::UnionTokenizer u(std::move(options));

  const UnionTokens expected{
    {"hello", 1, 1},
    {"world", 1, 2},
  };
  AssertUnion(&u, "hello world", expected);
}

TEST(union_tokenizer_test, text_plus_ngram) {
  auto text = MakeText("en_US.UTF-8", irs::Case::Lower, /*stemming=*/false);
  ASSERT_NE(nullptr, text);

  auto ngram = MakeNGram(3, 3, /*preserve_original=*/false);
  ASSERT_NE(nullptr, ngram);

  std::vector<irs::analysis::Tokenizer::ptr> options;
  options.emplace_back(std::move(text));
  options.emplace_back(std::move(ngram));
  irs::analysis::UnionTokenizer u(std::move(options));

  const UnionTokens expected{
    {"hello", 1, 1}, {"hel", 0, 1}, {"world", 1, 2}, {"ell", 0, 2},
    {"llo", 1, 3},   {"lo ", 1, 4}, {"o w", 1, 5},   {" wo", 1, 6},
    {"wor", 1, 7},   {"orl", 1, 8}, {"rld", 1, 9},
  };
  AssertUnion(&u, "hello world", expected);
}

TEST(union_tokenizer_test, two_text_tokenizers_homogeneous) {
  auto text_lower =
    MakeText("en_US.UTF-8", irs::Case::Lower, /*stemming=*/false);
  ASSERT_NE(nullptr, text_lower);

  auto text_none = MakeText("en_US.UTF-8", irs::Case::None, /*stemming=*/false);
  ASSERT_NE(nullptr, text_none);

  std::vector<irs::analysis::Tokenizer::ptr> options;
  options.emplace_back(std::move(text_lower));
  options.emplace_back(std::move(text_none));
  irs::analysis::UnionTokenizer u(std::move(options));

  const UnionTokens expected{
    {"hello", 1, 1},
    {"Hello", 0, 1},
    {"world", 1, 2},
    {"World", 0, 2},
  };
  AssertUnion(&u, "Hello World", expected);
}

TEST(union_tokenizer_test, unequal_token_counts) {
  // Sub with fewer tokens exhausts first; remaining sub continues alone.
  auto text = MakeText("en_US.UTF-8", irs::Case::Lower, /*stemming=*/false,
                       {"quick", "brown", "fox"});
  ASSERT_NE(nullptr, text);

  auto text2 = MakeText("en_US.UTF-8", irs::Case::Lower, /*stemming=*/false);
  ASSERT_NE(nullptr, text2);

  std::vector<irs::analysis::Tokenizer::ptr> options;
  options.emplace_back(std::move(text));   // sub 0: stopwords filtered
  options.emplace_back(std::move(text2));  // sub 1: all words
  irs::analysis::UnionTokenizer u(std::move(options));

  // Input: "quick brown fox"
  // Sub 0 (with stopwords): all filtered: no tokens
  // Sub 1 (no stopwords): "quick"(1) "brown"(2) "fox"(3)
  // Union: only sub 1 tokens
  const UnionTokens expected{
    {"quick", 1, 1},
    {"brown", 1, 2},
    {"fox", 1, 3},
  };
  AssertUnion(&u, "quick brown fox", expected);
}

TEST(union_tokenizer_test, no_offset_attr) {
  auto text = MakeText("en_US.UTF-8", irs::Case::Lower, /*stemming=*/false);
  ASSERT_NE(nullptr, text);

  std::vector<irs::analysis::Tokenizer::ptr> options;
  options.emplace_back(std::move(text));
  irs::analysis::UnionTokenizer u(std::move(options));

  ASSERT_FALSE(u.Traits().offsets);
}

TEST(union_tokenizer_test, get_mutable_non_core) {
  auto text = MakeText("en_US.UTF-8", irs::Case::Lower, /*stemming=*/false);
  ASSERT_NE(nullptr, text);

  std::vector<irs::analysis::Tokenizer::ptr> options;
  options.emplace_back(std::move(text));
  irs::analysis::UnionTokenizer u(std::move(options));

  ASSERT_FALSE(u.Traits().offsets);
  ASSERT_FALSE(u.Traits().store);
}

TEST(union_tokenizer_test, VisitMembers) {
  auto text = MakeText("en_US.UTF-8", irs::Case::Lower, /*stemming=*/false);
  auto ngram = MakeNGram(2, 3, /*preserve_original=*/false);

  std::vector<irs::analysis::Tokenizer::ptr> options;
  options.emplace_back(std::move(text));
  options.emplace_back(std::move(ngram));
  irs::analysis::UnionTokenizer u(std::move(options));

  AssertUnionMembers(u, {irs::Type<irs::analysis::TextTokenizer>::id(),
                         irs::Type<irs::analysis::NGramTokenizer>::id()});
}

TEST(union_tokenizer_test, reset_twice) {
  auto text = MakeText("en_US.UTF-8", irs::Case::Lower, /*stemming=*/false);
  ASSERT_NE(nullptr, text);

  std::vector<irs::analysis::Tokenizer::ptr> options;
  options.emplace_back(std::move(text));
  irs::analysis::UnionTokenizer u(std::move(options));

  {
    const UnionTokens expected{{"hello", 1, 1}, {"world", 1, 2}};
    AssertUnion(&u, "hello world", expected);
  }
  // Reset with different data
  {
    const UnionTokens expected{{"foo", 1, 1}};
    AssertUnion(&u, "foo", expected);
  }
}

namespace {

class OverflowingFailingTokenizer final
  : public tests::MockTokenizer<OverflowingFailingTokenizer> {
 public:
  template<irs::TokenLayout Layout>
  bool DoFill(duckdb::string_t, irs::TokenSink& sink) {
    for (size_t i = 0; i < 2 * irs::TokenBatch::kCapacity; ++i) {
      sink.Emit<Layout>(irs::MakeTermView(std::string_view{"leak"}));
    }
    return false;
  }
};

}  // namespace

TEST(union_tokenizer_test, failed_child_contributes_nothing_after_flush) {
  std::vector<irs::analysis::Tokenizer::ptr> subs;
  subs.push_back(std::make_unique<OverflowingFailingTokenizer>());
  subs.push_back(std::make_unique<irs::KeywordTokenizer>());
  irs::analysis::UnionTokenizer u(std::move(subs));

  const UnionTokens expected{{"x", 1, 1}};
  AssertUnion(&u, "x", expected);
}

TEST(union_tokenizer_test, column_fill_matches_pull) {
  auto make_union = [] {
    std::vector<irs::analysis::Tokenizer::ptr> subs;
    subs.push_back(
      MakeText("en_US.UTF-8", irs::Case::Lower, /*stemming=*/false));
    subs.push_back(MakeNGram(3, 3, /*preserve_original=*/false));
    return std::make_unique<irs::analysis::UnionTokenizer>(std::move(subs));
  };
  auto pull_stream = make_union();
  auto fill_stream = make_union();

  const std::vector<std::string> raw = {"QUICK brown FoX", "", "ab",
                                        "The Lazy dog Jumps over"};
  std::vector<duckdb::string_t> values;
  for (size_t i = 0; i < raw.size(); ++i) {
    values.emplace_back(raw[i].data(), static_cast<uint32_t>(raw[i].size()));
  }

  size_t flushes = 0;
  const auto check = [&](irs::TokenBatch& batch, irs::DocRuns runs) {
    ++flushes;
    ASSERT_EQ(raw.size(), runs.size());

    uint32_t token_idx = 0;
    for (size_t v = 0; v < raw.size(); ++v) {
      SCOPED_TRACE(raw[v]);
      ASSERT_EQ(100 + v, runs[v].doc);
      const auto single =
        tests::Analyze(*pull_stream, raw[v], irs::TokenLayout::TermsPos);
      ASSERT_TRUE(single.has_value());
      ASSERT_EQ(single->size(), runs[v].ntokens);
      for (const auto& expected : *single) {
        const auto& t = batch.terms[token_idx];
        ASSERT_EQ(expected.term, (std::string{t.GetData(), t.GetSize()}));
        ASSERT_EQ(expected.pos, batch.pos[token_idx]);
        ++token_idx;
      }
    }
    ASSERT_EQ(batch.count, token_idx);
  };
  tests::FnTokenSink sink{irs::TokenLayout::TermsPos, check};
  tests::FillColumn(*fill_stream, values, 100, sink.writer, sink.layout);
  sink.writer.Finish();
  ASSERT_EQ(1, flushes);
}
