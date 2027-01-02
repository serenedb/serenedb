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

#include "server/catalog/tokenizer/config.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/text_chain.hpp"
#include "tests/server/engine_context.hpp"

namespace tests {

inline bool AnyExpression(const duckdb::Expression& /*expr*/) { return true; }

inline irs::analysis::BoundTokenizerOptions Bound(
  const irs::analysis::TokenizerOptions& cfg,
  const duckdb::LogicalType& input = duckdb::LogicalType::VARCHAR,
  duckdb::ClientContext& client = sdb::test::EngineContext()) {
  irs::analysis::BindContext ctx{
    .client = client,
    .row_alone = AnyExpression,
  };
  return irs::analysis::BindConfig(irs::analysis::Clone(cfg), input, ctx);
}

inline irs::analysis::Tokenizer::ptr MakeBound(
  const irs::analysis::TokenizerOptions& cfg,
  const duckdb::LogicalType& input = duckdb::LogicalType::VARCHAR,
  duckdb::ClientContext& client = sdb::test::EngineContext()) {
  return irs::analysis::CreateTokenizer(Bound(cfg, input, client), Cache());
}

inline irs::analysis::TokenizerOptions TextChainConfig(TextChain chain) {
  using namespace irs::analysis;
  const auto locale = duckdb::text::Locale::FromName(chain.locale.c_str());
  PipelineConfig::Options opts;
  const auto add = [&](TokenizerOptions cfg) {
    opts.children.push_back(std::make_unique<TokenizerOptions>(std::move(cfg)));
  };
  add({TextTokenizer::Options{.convert = chain.convert}});
  if (!chain.accent) {
    add({NormalizingTokenizer::Options{.locale = locale, .accent = false}});
  }
  if (!chain.stopwords.empty()) {
    add({StopwordsTokenizer::Options{.stopwords =
                                       tests::Stopwords(chain.stopwords)}});
  }
  if (chain.stemming) {
    add({StemmingTokenizer::Options{.locale = locale}});
  }
  return {std::move(opts)};
}

}  // namespace tests
