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
#include <type_traits>
#include <utility>
#include <variant>

#include "classification_tokenizer.hpp"
#include "collation_tokenizer.hpp"
#include "delimited_tokenizer.hpp"
#include "filter_tokens_tokenizer.hpp"
#include "geo_tokenizer.hpp"
#include "html_strip_tokenizer.hpp"
#include "icu_text_tokenizer.hpp"
#include "iresearch/analysis/keyword_tokenizer.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/serializer.hpp"
#include "multi_delimited_tokenizer.hpp"
#include "nearest_neighbors_tokenizer.hpp"
#include "ngram_tokenizer.hpp"
#include "normalizing_tokenizer.hpp"
#include "path_hierarchy_tokenizer.hpp"
#include "pattern_tokenizer.hpp"
#include "pipeline_tokenizer.hpp"
#include "shingle_tokenizer.hpp"
#include "solr_synonyms_tokenizer.hpp"
#include "sparse_ngram_tokenizer.hpp"
#include "split_by_non_alpha_tokenizer.hpp"
#include "sql_tokenizer.hpp"
#include "stemming_tokenizer.hpp"
#include "stopwords_tokenizer.hpp"
#include "text_tokenizer.hpp"
#include "tokenizer.hpp"
#include "union_tokenizer.hpp"
#include "wildcard_tokenizer.hpp"
#include "wordnet_synonyms_tokenizer.hpp"

namespace duckdb {

class SharedObjectCache;

}  // namespace duckdb
namespace irs::analysis {

template<typename T>
struct BoundOf {
  using type = typename T::Options;
};

template<typename T>
  requires requires { typename T::Bound; }
struct BoundOf<T> {
  using type = typename T::Bound;
};

template<typename... Templates>
struct TokenizerTemplates {
  using Definition = std::variant<typename Templates::Options...>;
  using Bound = std::variant<typename BoundOf<Templates>::type...>;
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
};

struct BoundTokenizerOptions {
  AllTemplates::Bound config;
  duckdb::LogicalTypeId input = duckdb::LogicalTypeId::INVALID;
  duckdb::LogicalTypeId term_type = duckdb::LogicalTypeId::INVALID;
};

template<typename Bound>
TokenTraits TemplateTraits(const Bound& /*bound*/) {
  return Bound::Owner::kTraits;
}

template<typename Bound>
  requires requires(const Bound& bound) { Bound::Owner::TraitsFor(bound); }
TokenTraits TemplateTraits(const Bound& bound) {
  return Bound::Owner::TraitsFor(bound);
}

inline TokenTraits TraitsOf(const BoundTokenizerOptions& bound) {
  return std::visit([](const auto& b) { return TemplateTraits(b); },
                    bound.config);
}

TokenizerOptions Clone(const TokenizerOptions& cfg);

bool RunsSql(const TokenizerOptions& options);

inline Tokenizer::ptr CreateTokenizer(const BoundTokenizerOptions& bound,
                                      duckdb::SharedObjectCache& cache) {
  const MakeContext ctx{.input = bound.input, .cache = cache};
  return std::visit(
    [&]<typename Bound>(const Bound& b) -> Tokenizer::ptr {
      auto tokenizer = Bound::Owner::Make(b, ctx);
      SDB_ASSERT(!tokenizer || tokenizer->Traits() == TemplateTraits(b));
      return tokenizer;
    },
    bound.config);
}

BoundTokenizerOptions BindConfig(TokenizerOptions definition,
                                 const duckdb::LogicalType& input,
                                 BindContext& ctx);

}  // namespace irs::analysis
