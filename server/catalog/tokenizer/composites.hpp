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
#include <string_view>
#include <tuple>
#include <vector>

#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/analysis/tokenizers/pipeline.hpp"
#include "iresearch/analysis/tokenizers/shingle.hpp"
#include "iresearch/analysis/tokenizers/union.hpp"
#include "iresearch/analysis/tokenizers/wildcard.hpp"
#include "iresearch/types/logical_type.hpp"
#include "server/catalog/tokenizer/bind_context.hpp"

namespace irs::analysis {

struct TokenizerOptions;

template<typename T>
struct ChildOptions {
  using Owner = T;
  std::vector<std::unique_ptr<TokenizerOptions>> children;
};

template<typename T>
auto SerdeFields(ChildOptions<T>& options) {
  return std::tie(options.children);
}

template<typename T>
auto SerdeFields(const ChildOptions<T>& options) {
  return std::tie(options.children);
}

struct PipelineConfig {
  using Options = ChildOptions<PipelineConfig>;

  static constexpr std::string_view type_name() noexcept {
    return PipelineTokenizer::type_name();
  }
  static Tokenizer::ptr Make(const Options& options, const MakeContext& ctx);
  static TokenizerOptions Bind(Options def, const duckdb::LogicalType& input,
                               BindContext& ctx);
  static TokenTraits ResolveTraits(const Options& options);
  static void AppendStage(
    std::vector<std::unique_ptr<TokenizerOptions>>& stages,
    std::unique_ptr<TokenizerOptions> stage);
};

struct UnionConfig {
  using Options = ChildOptions<UnionConfig>;
  static constexpr auto kTraits = UnionTokenizer::kTraits;

  static constexpr std::string_view type_name() noexcept {
    return UnionTokenizer::type_name();
  }
  static Tokenizer::ptr Make(const Options& options, const MakeContext& ctx);
  static TokenizerOptions Bind(Options def, const duckdb::LogicalType& input,
                               BindContext& ctx);
};

struct ShingleConfig {
  struct Options : ShingleTokenizer::Options {
    using Owner = ShingleConfig;
    std::unique_ptr<TokenizerOptions> base_analyzer;
  };

  static constexpr std::string_view type_name() noexcept {
    return ShingleTokenizer::type_name();
  }
  static Tokenizer::ptr Make(const Options& options, const MakeContext& ctx);
  static TokenizerOptions Bind(Options def, const duckdb::LogicalType& input,
                               BindContext& ctx);
  static TokenTraits ResolveTraits(const Options& options);
};

template<typename T>
  requires std::is_same_v<std::remove_const_t<T>, ShingleConfig::Options>
auto SerdeFields(T& options) {
  return std::tie(options.base_analyzer, options.min_shingle_size,
                  options.max_shingle_size, options.output_unigrams,
                  options.fallback_unigrams, options.token_separator,
                  options.frequent_words);
}

struct WildcardConfig {
  struct Options {
    using Owner = WildcardConfig;
    std::unique_ptr<TokenizerOptions> base_analyzer;
    size_t ngram_size = 3;
  };
  static constexpr auto kTraits = WildcardTokenizer::kTraits;

  static constexpr std::string_view type_name() noexcept {
    return WildcardTokenizer::type_name();
  }
  static Tokenizer::ptr Make(const Options& options, const MakeContext& ctx);
  static TokenizerOptions Bind(Options def, const duckdb::LogicalType& input,
                               BindContext& ctx);
  static duckdb::LogicalTypeId ResolvePatternTermType(
    const Options& options, duckdb::LogicalTypeId input);
};

}  // namespace irs::analysis
