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

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/tokenizers/delimited.hpp"
#include "iresearch/analysis/tokenizers/keyword.hpp"
#include "iresearch/analysis/tokenizers/ngram.hpp"
#include "iresearch/analysis/tokenizers/normalizing.hpp"
#include "iresearch/analysis/tokenizers/pattern.hpp"
#include "iresearch/utils/icu/locale.hpp"
#include "server/catalog/tokenizer/composites.hpp"
#include "server/catalog/tokenizer/config.hpp"
#include "server/catalog/tokenizer/filter_tokens_tokenizer.hpp"
#include "tests/iresearch/token_sink_utils.hpp"
#include "tests/server/catalog/tokenizer/bound_config.hpp"

namespace irs::analysis {
namespace {

using ::tests::Analyze;
using ::tests::MakeBound;
using Tokens = std::vector<::tests::AnalyzerToken>;

template<typename Composite>
Tokenizer::ptr MakeOf(std::vector<TokenizerOptions> children) {
  typename Composite::Options options;
  for (auto& child : children) {
    options.children.push_back(
      std::make_unique<TokenizerOptions>(std::move(child)));
  }
  return MakeBound({std::move(options)});
}

template<typename... Options>
Tokenizer::ptr Pipeline(Options... options) {
  std::vector<TokenizerOptions> children;
  (children.push_back({std::move(options)}), ...);
  return MakeOf<PipelineConfig>(std::move(children));
}

NormalizingTokenizer::Options Cased(std::string_view locale, Case convert) {
  return {
    .locale = duckdb::text::Locale::FromName(std::string{locale}.c_str()),
    .case_convert = convert,
  };
}

TEST(TokenizerPipelineConfigTest, WithoutStagesNothingIsEmitted) {
  const auto tokenizer = Pipeline();
  ASSERT_NE(nullptr, tokenizer);
  EXPECT_NE(Type<PipelineTokenizer>::id(), tokenizer->type());
  EXPECT_EQ(Tokens{}, Analyze(*tokenizer, "quick brown fox"));
}

TEST(TokenizerPipelineConfigTest, ItsOnlyStageStandsForThePipeline) {
  const auto split = Pipeline(DelimitedTokenizer::Options{.delimiter = ","});
  ASSERT_NE(nullptr, split);
  EXPECT_EQ(Type<DelimitedTokenizer>::id(), split->type());

  const auto cased = Pipeline(Cased("en", Case::Lower));
  ASSERT_NE(nullptr, cased);
  EXPECT_EQ((Tokens{{"quick", 1, 0, 5}}), Analyze(*cased, "QuIck"));

  std::vector<TokenizerOptions> chain;
  chain.push_back(::tests::TextChainConfig({.convert = Case::Lower}));
  const auto text = MakeOf<PipelineConfig>(std::move(chain));
  ASSERT_NE(nullptr, text);
  EXPECT_EQ((Tokens{{"quick", 1, 0, 5},
                    {"brown", 2, 6, 11},
                    {"fox", 3, 12, 15},
                    {"jump", 4, 16, 21}}),
            Analyze(*text, "QuIck broWn fox jumps"));
}

TEST(TokenizerPipelineConfigTest, StagesRunInOrder) {
  std::vector<TokenizerOptions> stages;
  stages.push_back({DelimitedTokenizer::Options{.delimiter = "A"}});
  stages.push_back(::tests::TextChainConfig(
    {.convert = Case::Lower, .accent = false, .stopwords = {"fox"}}));
  stages.push_back({Cased("en_US.UTF-8", Case::Upper)});
  const auto tokenizer = MakeOf<PipelineConfig>(std::move(stages));
  ASSERT_NE(nullptr, tokenizer);
  EXPECT_EQ(
    (Tokens{{"QUICK", 1, 0, 5}, {"BROWN", 2, 6, 11}, {"JUMP", 3, 16, 21}}),
    Analyze(*tokenizer, "QuickABrownAFOXAjUmps"));
}

TEST(TokenizerPipelineConfigTest, AKeywordStageIsDropped) {
  const auto tokenizer = Pipeline(DelimitedTokenizer::Options{.delimiter = ","},
                                  KeywordTokenizer::Options{});
  ASSERT_NE(nullptr, tokenizer);
  EXPECT_EQ(Type<DelimitedTokenizer>::id(), tokenizer->type());
  const auto tokens = Analyze(*tokenizer, "a,b");
  ASSERT_TRUE(tokens);
  EXPECT_EQ(2, tokens->size());
}

TEST(TokenizerPipelineConfigTest, AStageThatCannotBeMadeIsAnError) {
  EXPECT_ANY_THROW(Pipeline(PatternTokenizer::Options{.pattern = ""}));
}

TEST(TokenizerUnionConfigTest, MergesItsMembers) {
  std::vector<TokenizerOptions> members;
  members.push_back(
    ::tests::TextChainConfig({.convert = Case::Lower, .stemming = false}));
  members.push_back({NGramTokenizer::Options{
    .min_gram = 3, .max_gram = 3, .preserve_original = false}});
  const auto tokenizer = MakeOf<UnionConfig>(std::move(members));
  ASSERT_NE(nullptr, tokenizer);
  EXPECT_EQ(Type<UnionTokenizer>::id(), tokenizer->type());
  EXPECT_EQ((Tokens{{"hello", 1, 0, 0},
                    {"hel", 1, 0, 0},
                    {"world", 2, 0, 0},
                    {"ell", 2, 0, 0},
                    {"llo", 3, 0, 0},
                    {"lo ", 4, 0, 0},
                    {"o w", 5, 0, 0},
                    {" wo", 6, 0, 0},
                    {"wor", 7, 0, 0},
                    {"orl", 8, 0, 0},
                    {"rld", 9, 0, 0}}),
            Analyze(*tokenizer, "hello world", TokenLayout::TermsPos));
}

TEST(TokenizerUnionConfigTest, WithoutMembersNothingIsEmitted) {
  const auto tokenizer = MakeOf<UnionConfig>({});
  ASSERT_NE(nullptr, tokenizer);
  EXPECT_EQ(Type<UnionTokenizer>::id(), tokenizer->type());
  EXPECT_EQ(Tokens{},
            Analyze(*tokenizer, "hello world", TokenLayout::TermsPos));
}

TEST(TokenizerUnionConfigTest, AMissingMemberIsAnError) {
  UnionConfig::Options options;
  options.children.push_back(nullptr);
  EXPECT_ANY_THROW(MakeBound({std::move(options)}));
}

TEST(TokenizerPipelineConfigTest, FilteredNGramsKeepTheirPositions) {
  const auto tokenizer =
    Pipeline(DelimitedTokenizer::Options{.delimiter = " "},
             NGramTokenizer::Options{
               .min_gram = 2,
               .max_gram = 3,
               .preserve_original = false,
               .stream_bytes_type = NGramTokenizer::InputType::UTF8},
             FilterTokensTokenizer::Options{.min_length = 3});
  ASSERT_NE(nullptr, tokenizer);
  EXPECT_EQ((Tokens{{"sea", 1, 0, 3},
                    {"ear", 2, 1, 4},
                    {"arc", 3, 2, 5},
                    {"rch", 4, 3, 6},
                    {"eng", 5, 7, 10},
                    {"ngi", 6, 8, 11},
                    {"gin", 7, 9, 12},
                    {"ine", 8, 10, 13}}),
            Analyze(*tokenizer, "search engine"));
}

TEST(TokenizerShingleConfigTest, WithoutABaseTheValueIsOneToken) {
  const auto options = [] {
    return ShingleConfig::Options{
      {.min_shingle_size = 2, .max_shingle_size = 2}, nullptr};
  };
  const auto tokenizer = MakeBound({options()});
  ASSERT_NE(nullptr, tokenizer);
  EXPECT_EQ(ShingleConfig::ResolveTraits(options()), tokenizer->Traits());
  const auto tokens = Analyze(*tokenizer, "quick brown");
  ASSERT_TRUE(tokens);
  ASSERT_EQ(1, tokens->size());
  EXPECT_EQ("quick brown", tokens->front().term);
}

}  // namespace
}  // namespace irs::analysis
