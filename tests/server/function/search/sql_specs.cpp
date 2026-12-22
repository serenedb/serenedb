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

#include "tests/server/function/search/sql_specs.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <utility>

#include "tests/iresearch/analysis/tokenizer_fuzz_corpus.hpp"
#include "tests/server/function/search/sql_oracle.hpp"
#include "server/function/search/tokenizer_functions.hpp"
#include "tests/iresearch/test_resources.hpp"

namespace sdb::test {
namespace {

using namespace irs::analysis;
using ::tests::fuzz::Model;
using ::tests::fuzz::ModelToken;
using ::tests::fuzz::Spec;

std::optional<std::vector<ModelToken>> Tokens(const std::string& expression,
                                              std::string_view value) {
  auto verdict = SqlOracle::Shared().Evaluate(expression, value);
  if (verdict.kind != SqlVerdict::Kind::Tokens) {
    return std::nullopt;
  }
  std::vector<ModelToken> tokens;
  tokens.reserve(verdict.terms.size());
  for (auto& term : verdict.terms) {
    tokens.push_back({
      .term = std::move(term),
      .pos = static_cast<uint32_t>(tokens.size() + 1),
    });
  }
  return tokens;
}

Spec WithSql(Spec spec) {
  spec.bind = [](const TokenizerOptions& options,
                 const duckdb::LogicalType& input) {
    return BindSql(options, input);
  };
  spec.attach = [](Tokenizer& tokenizer) { tokenizer.Bind(EngineContext()); };
  spec.utf8_only = true;
  return spec;
}

std::unique_ptr<TokenizerOptions> Child(TokenizerOptions options) {
  return std::make_unique<TokenizerOptions>(std::move(options));
}

}  // namespace

BoundTokenizerOptions BindSql(const TokenizerOptions& options,
                              const duckdb::LogicalType& input,
                              duckdb::ClientContext& context) {
  return connector::BindOptions(context, Clone(options), input);
}

Tokenizer::ptr MakeSql(const TokenizerOptions& options,
                       const duckdb::LogicalType& input,
                       duckdb::ClientContext& context) {
  return CreateTokenizer(BindSql(options, input, context), ::tests::Cache());
}

Spec SqlSpec(std::string name, std::string expression,
             std::vector<std::string> dict) {
  return WithSql({
    .name = std::move(name),
    .config =
      [expression] {
        return TokenizerOptions{
          SqlTokenizer::Options{.expression = expression}};
      },
    .dict = std::move(dict),
    .model = Model::Given,
    .params = {.given =
                 [expression](std::string_view value) {
                   return Tokens(expression, value);
                 }},
  });
}

const std::vector<Spec>& SqlSpecs() {
  static const std::vector<Spec> kSpecs = [] {
    std::vector<Spec> specs;
    for (const auto* expression :
         {"upper(input)", "lower(input)", "input || '-suffix'", "md5(input)",
          "string_split(input, ',')", "regexp_split_to_array(input, '\\s+')",
          "list_value(input, upper(input))", "nullif(input, '')"}) {
      specs.push_back(SqlSpec(absl::StrCat("sql[", expression, "]"), expression,
                              {",", " ", "'", "\\", "-suffix"}));
    }
    for (const auto* predicate :
         {"input NOT LIKE 'http%'", "length(input) % 2 = 0",
          "CASE WHEN input = 'the' THEN NULL ELSE true END"}) {
      specs.push_back(WithSql({
        .name = absl::StrCat("filter_tokens[", predicate, "]"),
        .config =
          [predicate] {
            return TokenizerOptions{FilterTokensTokenizer::Options{
              .min_length = 1, .max_length = 12, .predicate = predicate}};
          },
        .dict = {"a", "ab", "abc", "é", "日本", "😀", "straße", "http://",
                 "the"},
        .native = ::tests::fuzz::WordValues(),
      }));
    }
    specs.push_back(WithSql({
      .name = "pipeline[text,filter_tokens,predicate]",
      .config =
        [] {
          PipelineTokenizer::Options options;
          options.children.push_back(Child(TokenizerOptions{
            TextTokenizer::Options{.convert = irs::Case::Lower}}));
          options.children.push_back(
            Child(TokenizerOptions{FilterTokensTokenizer::Options{
              .min_length = 2, .predicate = "input NOT IN ('the', 'quick')"}}));
          options.children.push_back(Child(
            TokenizerOptions{StopwordsTokenizer::Options{.mask = {"brown"}}}));
          return TokenizerOptions{std::move(options)};
        },
      .dict = {"running", "the", "quick", "brown", "Straße", "café", "i-pod",
               ". ", "\r\n\r\n", "don't", "co-op", "中文", "テスト"},
      .native = ::tests::fuzz::WordValues(),
      .cost = 2,
    }));
    return specs;
  }();
  return kSpecs;
}

}  // namespace sdb::test
