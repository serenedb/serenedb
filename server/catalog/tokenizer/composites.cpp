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

#include "server/catalog/tokenizer/composites.hpp"

#include "iresearch/analysis/tokenizers/keyword.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/tokenizer/config.hpp"

namespace irs::analysis {
namespace {

class EmptyTokenizer final : public TypedTokenizer<EmptyTokenizer> {
 public:
  static constexpr std::string_view type_name() noexcept { return "empty"; }

  EmptyTokenizer() noexcept : TypedTokenizer{TokenTraits{}} {}

  template<TokenLayout Layout>
  bool DoFill(duckdb::string_t, TokenSink&) const noexcept {
    return true;
  }
};

}  // namespace

Tokenizer::ptr PipelineConfig::Make(const Options& options,
                                    const MakeContext& ctx) {
  auto stages = CreateTokenizers(options.children, ctx.cache);
  if (stages.empty()) {
    return std::make_unique<EmptyTokenizer>();
  }
  return std::make_unique<PipelineTokenizer>(std::move(stages));
}

TokenTraits PipelineConfig::ResolveTraits(const Options& options) {
  if (options.children.empty()) {
    return {};
  }
  return ChainTraits(options.children,
                     [](const auto& child) { return TraitsOf(*child); });
}

TokenizerOptions PipelineConfig::Bind(Options def,
                                      const duckdb::LogicalType& input,
                                      BindContext& ctx) {
  if (def.children.empty()) {
    return {.config = std::move(def),
            .term_type = TextOrBytes(type_name(), input)};
  }
  Options out;
  duckdb::LogicalType stage_input = input;
  out.children.reserve(def.children.size());
  for (auto& child : def.children) {
    if (!child) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("pipeline: null child analyzer config"));
    }
    auto bound = BindConfig(std::move(*child), stage_input, ctx);
    stage_input = duckdb::LogicalType{bound.term_type};
    AppendStage(out.children,
                std::make_unique<TokenizerOptions>(std::move(bound)));
  }
  if (out.children.size() == 1) {
    return std::move(*out.children.front());
  }
  return {.config = std::move(out), .term_type = stage_input.id()};
}

void PipelineConfig::AppendStage(
  std::vector<std::unique_ptr<TokenizerOptions>>& stages,
  std::unique_ptr<TokenizerOptions> stage) {
  SDB_ASSERT(stage);
  if (!stages.empty() && TraitsOf(*stage).keyword) {
    return;
  }
  stages.push_back(std::move(stage));
}

TokenizerOptions UnionConfig::Bind(Options def,
                                   const duckdb::LogicalType& input,
                                   BindContext& ctx) {
  if (def.children.empty()) {
    return {.config = std::move(def),
            .term_type = TextOrBytes(type_name(), input)};
  }
  auto term_type = duckdb::LogicalTypeId::VARCHAR;
  for (auto& child : def.children) {
    if (!child) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("union: null child analyzer config"));
    }
    BindChild(child, input, ctx);
    if (term_type != child->term_type) {
      term_type = duckdb::LogicalTypeId::BLOB;
    }
  }
  return {.config = std::move(def), .term_type = term_type};
}

Tokenizer::ptr UnionConfig::Make(const Options& options,
                                 const MakeContext& ctx) {
  return std::make_unique<UnionTokenizer>(
    CreateTokenizers(options.children, ctx.cache));
}

Tokenizer::ptr ShingleConfig::Make(const Options& options,
                                   const MakeContext& ctx) {
  return std::make_unique<ShingleTokenizer>(
    CreateTokenizer(options.base_analyzer, ctx.cache), options);
}

TokenTraits ShingleConfig::ResolveTraits(const Options& options) {
  return ShingleTokenizer::TraitsOver(options.base_analyzer
                                        ? TraitsOf(*options.base_analyzer)
                                        : KeywordTokenizer::kTraits,
                                      options);
}

TokenizerOptions ShingleConfig::Bind(Options def,
                                     const duckdb::LogicalType& input,
                                     BindContext& ctx) {
  if (!def.base_analyzer) {
    return {.config = std::move(def),
            .term_type = TextOrBytes(type_name(), input)};
  }
  BindChild(def.base_analyzer, input, ctx);
  const auto term_type = def.base_analyzer->term_type;
  return {.config = std::move(def), .term_type = term_type};
}

Tokenizer::ptr WildcardConfig::Make(const Options& options,
                                    const MakeContext& ctx) {
  const bool binary_terms =
    ResolvePatternTermType(options, ctx.input) == duckdb::LogicalTypeId::BLOB;
  return std::make_unique<WildcardTokenizer>(
    CreateTokenizer(options.base_analyzer, ctx.cache), options.ngram_size,
    binary_terms);
}

duckdb::LogicalTypeId WildcardConfig::ResolvePatternTermType(
  const Options& options, duckdb::LogicalTypeId input) {
  return options.base_analyzer ? options.base_analyzer->term_type : input;
}

TokenizerOptions WildcardConfig::Bind(Options def,
                                      const duckdb::LogicalType& input,
                                      BindContext& ctx) {
  TextOrBytes(type_name(), input);
  if (def.base_analyzer) {
    BindChild(def.base_analyzer, input, ctx);
  }
  return {.config = std::move(def), .term_type = duckdb::LogicalTypeId::BLOB};
}

}  // namespace irs::analysis
