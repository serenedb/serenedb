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

#pragma once

#include <memory>
#include <span>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/analysis/classification_tokenizer.hpp"
#include "iresearch/analysis/collation_tokenizer.hpp"
#include "iresearch/analysis/delimited_tokenizer.hpp"
#include "iresearch/analysis/filter_tokens_tokenizer.hpp"
#include "iresearch/analysis/geo_tokenizer.hpp"
#include "iresearch/analysis/html_strip_tokenizer.hpp"
#include "iresearch/analysis/icu_text_tokenizer.hpp"
#include "iresearch/analysis/keyword_tokenizer.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/serde.hpp"
#include "iresearch/analysis/multi_delimited_tokenizer.hpp"
#include "iresearch/analysis/nearest_neighbors_tokenizer.hpp"
#include "iresearch/analysis/ngram_tokenizer.hpp"
#include "iresearch/analysis/normalizing_tokenizer.hpp"
#include "iresearch/analysis/path_hierarchy_tokenizer.hpp"
#include "iresearch/analysis/pattern_tokenizer.hpp"
#include "iresearch/analysis/pipeline_tokenizer.hpp"
#include "iresearch/analysis/shingle_tokenizer.hpp"
#include "iresearch/analysis/solr_synonyms_tokenizer.hpp"
#include "iresearch/analysis/sparse_ngram_tokenizer.hpp"
#include "iresearch/analysis/split_by_non_alpha_tokenizer.hpp"
#include "iresearch/analysis/sql_tokenizer.hpp"
#include "iresearch/analysis/stemming_tokenizer.hpp"
#include "iresearch/analysis/stopwords_tokenizer.hpp"
#include "iresearch/analysis/text_tokenizer.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/analysis/union_tokenizer.hpp"
#include "iresearch/analysis/wildcard_tokenizer.hpp"
#include "iresearch/analysis/wordnet_synonyms_tokenizer.hpp"

namespace duckdb {

class SharedObjectCache;

}  // namespace duckdb
namespace irs::analysis {

template<typename... Templates>
struct TokenizerTemplates {
  using Definition = std::variant<typename Templates::Options...>;
};

using AllTemplates = TokenizerTemplates<
  KeywordTokenizer, StemmingTokenizer, DelimitedTokenizer,
  MultiDelimitedTokenizer, PatternTokenizer, PathHierarchyTokenizer,
  NGramTokenizer, NormalizingTokenizer, TextTokenizer, StopwordsTokenizer,
  ClassificationTokenizer, CollationTokenizer, SolrSynonymsTokenizer,
  WordnetSynonymsTokenizer, NearestNeighborsTokenizer, GeoPointTokenizer,
  GeoJsonTokenizer, WildcardTokenizer, PipelineTokenizer, UnionTokenizer,
  SparseNGramTokenizer, SplitByNonAlphaTokenizer, SqlTokenizer,
  ShingleTokenizer, IcuTextTokenizer, HtmlStripTokenizer,
  FilterTokensTokenizer>;

struct TokenizerOptions {
  AllTemplates::Definition config;
  duckdb::LogicalTypeId input = duckdb::LogicalTypeId::INVALID;
  duckdb::LogicalTypeId term_type = duckdb::LogicalTypeId::INVALID;
};

struct BoundTokenizerOptions : TokenizerOptions {};

inline auto SerdeFields(BoundTokenizerOptions& bound) {
  return utils::FieldsOf(static_cast<TokenizerOptions&>(bound));
}

inline auto SerdeFields(const BoundTokenizerOptions& bound) {
  return utils::FieldsOf(static_cast<const TokenizerOptions&>(bound));
}

template<typename Options>
TokenTraits ResolveTraits(const Options& /*options*/) {
  return Options::Owner::kTraits;
}

template<typename Options>
  requires requires(const Options& options) {
    Options::Owner::ResolveTraits(options);
  }
TokenTraits ResolveTraits(const Options& options) {
  return Options::Owner::ResolveTraits(options);
}

inline TokenTraits TraitsOf(const TokenizerOptions& bound) {
  return std::visit([](const auto& options) { return ResolveTraits(options); },
                    bound.config);
}

template<typename Options>
duckdb::LogicalTypeId ResolvePatternTermType(const Options& /*options*/,
                                             const TokenizerOptions& bound) {
  return bound.term_type;
}

template<typename Options>
  requires requires(const Options& options, duckdb::LogicalTypeId input) {
    Options::Owner::ResolvePatternTermType(options, input);
  }
duckdb::LogicalTypeId ResolvePatternTermType(const Options& options,
                                             const TokenizerOptions& bound) {
  return Options::Owner::ResolvePatternTermType(options, bound.input);
}

inline duckdb::LogicalTypeId PatternTermTypeOf(const TokenizerOptions& bound) {
  return std::visit(
    [&](const auto& options) { return ResolvePatternTermType(options, bound); },
    bound.config);
}

TokenizerOptions Clone(const TokenizerOptions& cfg);

BoundTokenizerOptions Clone(const BoundTokenizerOptions& bound);

bool RunsSql(const TokenizerOptions& options);

Tokenizer::ptr CreateTokenizer(const TokenizerOptions& bound,
                               duckdb::SharedObjectCache& cache);

inline Tokenizer::ptr CreateTokenizer(
  const std::unique_ptr<TokenizerOptions>& bound,
  duckdb::SharedObjectCache& cache) {
  return bound ? CreateTokenizer(*bound, cache) : nullptr;
}

inline std::vector<Tokenizer::ptr> CreateTokenizers(
  std::span<const std::unique_ptr<TokenizerOptions>> children,
  duckdb::SharedObjectCache& cache) {
  std::vector<Tokenizer::ptr> tokenizers;
  tokenizers.reserve(children.size());
  for (const auto& child : children) {
    SDB_ASSERT(child);
    auto tokenizer = CreateTokenizer(*child, cache);
    SDB_ENSURE(tokenizer);
    tokenizers.push_back(std::move(tokenizer));
  }
  return tokenizers;
}

BoundTokenizerOptions BindConfig(TokenizerOptions definition,
                                 const duckdb::LogicalType& input,
                                 BindContext& ctx);

inline void BindChild(std::unique_ptr<TokenizerOptions>& child,
                      const duckdb::LogicalType& input, BindContext& ctx) {
  child = std::make_unique<TokenizerOptions>(
    BindConfig(std::move(*child), input, ctx));
}

}  // namespace irs::analysis
