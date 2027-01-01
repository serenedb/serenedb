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

#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/analysis/tokenizers/classification.hpp"
#include "iresearch/analysis/tokenizers/collation.hpp"
#include "iresearch/analysis/tokenizers/delimited.hpp"
#include "iresearch/analysis/tokenizers/html_strip.hpp"
#include "iresearch/analysis/tokenizers/icu_text.hpp"
#include "iresearch/analysis/tokenizers/keyword.hpp"
#include "iresearch/analysis/tokenizers/multi_delimited.hpp"
#include "iresearch/analysis/tokenizers/nearest_neighbors.hpp"
#include "iresearch/analysis/tokenizers/ngram.hpp"
#include "iresearch/analysis/tokenizers/normalizing.hpp"
#include "iresearch/analysis/tokenizers/path_hierarchy.hpp"
#include "iresearch/analysis/tokenizers/pattern.hpp"
#include "iresearch/analysis/tokenizers/solr_synonyms.hpp"
#include "iresearch/analysis/tokenizers/sparse_ngram.hpp"
#include "iresearch/analysis/tokenizers/split_by_non_alpha.hpp"
#include "iresearch/analysis/tokenizers/stemming.hpp"
#include "iresearch/analysis/tokenizers/stopwords.hpp"
#include "iresearch/analysis/tokenizers/text.hpp"
#include "iresearch/analysis/tokenizers/wordnet_synonyms.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/serde.hpp"
#include "iresearch/utils/string/fixed_string.hpp"
#include "server/catalog/tokenizer/bind_context.hpp"
#include "server/catalog/tokenizer/composites.hpp"
#include "server/catalog/tokenizer/filter_tokens_tokenizer.hpp"
#include "server/catalog/tokenizer/sql.hpp"

namespace duckdb {

class SharedObjectCache;

}  // namespace duckdb
namespace irs::analysis {

template<typename... Templates>
struct TokenizerTemplates {
  using Definition = std::variant<typename Templates::Options...>;
};

template<utils::detail::FixedString Name>
struct RemovedTokenizer;

template<utils::detail::FixedString Name>
struct RemovedOptions {
  using Owner = RemovedTokenizer<Name>;
};

template<utils::detail::FixedString Name>
struct RemovedTokenizer {
  using Options = RemovedOptions<Name>;

  static constexpr TokenTraits kTraits{};
  static constexpr std::string_view type_name() noexcept { return Name; }
  static Tokenizer::ptr Make(const Options&, const MakeContext&) {
    return nullptr;
  }
};

template<typename Context, utils::detail::FixedString Name>
[[noreturn]] void SerdeRead(Context, RemovedOptions<Name>&) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("an index over shapes was made by an older release, with ",
            std::string_view{Name}),
    ERR_HINT("Drop the index with that release, and create it again with this "
             "one."));
}

using AllTemplates = TokenizerTemplates<
  KeywordTokenizer, StemmingTokenizer, DelimitedTokenizer,
  MultiDelimitedTokenizer, PatternTokenizer, PathHierarchyTokenizer,
  NGramTokenizer, NormalizingTokenizer, TextTokenizer, StopwordsTokenizer,
  ClassificationTokenizer, CollationTokenizer, SolrSynonymsTokenizer,
  WordnetSynonymsTokenizer, NearestNeighborsTokenizer,
  RemovedTokenizer<"encode_geopoint">, RemovedTokenizer<"encode_geojson">,
  WildcardConfig, PipelineConfig, UnionConfig, SparseNGramTokenizer,
  SplitByNonAlphaTokenizer, SqlTokenizer, ShingleConfig, IcuTextTokenizer,
  HtmlStripTokenizer, FilterTokensTokenizer>;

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
