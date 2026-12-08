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

#include "classification_tokenizer.hpp"
#include "collation_tokenizer.hpp"
#include "delimited_tokenizer.hpp"
#include "filter_tokens_tokenizer.hpp"
#include "geo_tokenizer.hpp"
#include "html_strip_tokenizer.hpp"
#include "icu_text_tokenizer.hpp"
#include "iresearch/analysis/keyword_tokenizer.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/serializer.hpp"
#include "iresearch/utils/tracked.hpp"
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

inline void AdoptSubtrees(ArenaAllocator& to, TokenizerOptions& node) noexcept {
  std::visit(
    [&](auto& options) {
      std::apply([&](auto&... field) { (AdoptSubtree(to, field), ...); },
                 utils::FieldsOf(options));
    },
    node.config);
}

inline void KeepSubtrees(TokenizerOptions& node,
                         ArenaAllocator&& tree) noexcept {
  std::visit(
    [&](auto& options) {
      std::apply([&](auto&... field) { (KeepSubtree(field, tree), ...); },
                 utils::FieldsOf(options));
    },
    node.config);
}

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

inline Tokenizer::ptr CreateTokenizer(const TokenizerOptions& bound,
                                      duckdb::SharedObjectCache& cache,
                                      TrackedAllocator<> alloc) {
  SDB_ENSURE(bound.term_type != duckdb::LogicalTypeId::INVALID);
  const MakeContext ctx{.input = bound.input, .cache = cache, .alloc = alloc};
  return std::visit(
    [&]<typename Options>(const Options& options) -> Tokenizer::ptr {
      auto tokenizer = Options::Owner::Make(options, ctx);
      SDB_ASSERT(!tokenizer || tokenizer->Traits() == ResolveTraits(options));
      return tokenizer;
    },
    bound.config);
}

inline Tokenizer::ptr CreateTokenizer(const TreeChild<TokenizerOptions>& bound,
                                      duckdb::SharedObjectCache& cache,
                                      TrackedAllocator<> alloc) {
  return bound ? CreateTokenizer(*bound, cache, alloc) : nullptr;
}

inline Tokenizers CreateTokenizers(
  const TreeChildren<TokenizerOptions>& children,
  duckdb::SharedObjectCache& cache, TrackedAllocator<> alloc) {
  Tokenizers tokenizers{alloc};
  tokenizers.reserve(children.size());
  for (const auto& child : children) {
    auto tokenizer = CreateTokenizer(child, cache, alloc);
    SDB_ENSURE(tokenizer);
    tokenizers.push_back(std::move(tokenizer));
  }
  return tokenizers;
}

BoundTokenizerOptions BindConfig(TokenizerOptions definition,
                                 const duckdb::LogicalType& input,
                                 BindContext& ctx);

inline void BindChild(TreeChild<TokenizerOptions>& child,
                      const duckdb::LogicalType& input, BindContext& ctx) {
  child =
    TreeChild<TokenizerOptions>{BindConfig(std::move(*child), input, ctx)};
}

}  // namespace irs::analysis
