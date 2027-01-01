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
#include <string_view>

#include "iresearch/analysis/tokenizers/wildcard.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/tokenizer/tsdictionary.hpp"
#include "server/parser/parser.hpp"
#include "tests/server/engine_context.hpp"

namespace sdb::pg {
namespace {

using duckdb::LogicalType;

catalog::Object DictionaryOf(duckdb::ClientContext& context,
                             std::string_view stages) {
  return {
    .header = {.kind = catalog::Kind::Dictionary, .name = "d"},
    .definition =
      std::make_shared<const catalog::DictionaryDefinition>(CompileDictionary(
        context,
        duckdb::Parser::GetBuiltinParser().ParseSingleExpression(stages), {})),
    .running = std::make_shared<Dictionary>(),
  };
}

TEST(TSDictionaryTest, AnAnalyzerKeepsTheInputItWasBoundFor) {
  auto& context = test::EngineContext();
  context.RunFunctionInTransaction([&] {
    const auto wildcard =
      DictionaryOf(context, "generate_wildcard_ngrams(keyword(), 3)");
    const auto binary_terms = [&](const LogicalType& input) {
      const auto analyzer = irs::analysis::TokenizerPool::Acquire(
        PoolOf(context, wildcard, input), context);
      return irs::utils::downCast<irs::analysis::WildcardTokenizer>(*analyzer)
        .BinaryTerms();
    };
    EXPECT_TRUE(binary_terms(LogicalType::BLOB));
    EXPECT_FALSE(binary_terms(LogicalType::VARCHAR));
    EXPECT_TRUE(binary_terms(LogicalType::BLOB));
    EXPECT_EQ(PoolOf(context, wildcard, LogicalType::BLOB),
              PoolOf(context, wildcard, LogicalType::BLOB));
    EXPECT_NE(PoolOf(context, wildcard, LogicalType::BLOB),
              PoolOf(context, wildcard, LogicalType::VARCHAR));
  });
}

TEST(TSDictionaryTest, DictionariesWithOneBindingShareAPool) {
  auto& context = test::EngineContext();
  context.RunFunctionInTransaction([&] {
    const auto first = DictionaryOf(context, "generate_ngrams(2, 3)");
    const auto second = DictionaryOf(context, "generate_ngrams(2, 3)");
    const auto pool = PoolOf(context, first, LogicalType::VARCHAR);
    EXPECT_EQ(pool, PoolOf(context, second, LogicalType::VARCHAR));
    EXPECT_EQ(pool, search::PoolOf(pool->Config()));
    EXPECT_NE(pool, PoolOf(context, second, LogicalType::BLOB));
  });
}

}  // namespace
}  // namespace sdb::pg
