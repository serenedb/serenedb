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

#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/parser/parsed_data/create_tokenizer_info.hpp>
#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/serializer.hpp>
#include <memory>
#include <string>
#include <variant>

#include "../../engine_context.h"
#include "catalog/entry/tokenizer.h"

namespace sdb::catalog {
namespace {

using irs::analysis::NGramTokenizer;
using NGramMode = NGramTokenizer::NGramMode;

struct PrevNGramOptions {
  size_t min_gram{0};
  size_t max_gram{0};
  bool preserve_original{true};
  NGramTokenizer::InputType stream_bytes_type{
    NGramTokenizer::InputType::Binary};
  irs::bstring start_marker;
  irs::bstring end_marker;
};

struct NextNGramOptions {
  size_t min_gram{0};
  size_t max_gram{0};
  bool preserve_original{true};
  NGramTokenizer::InputType stream_bytes_type{
    NGramTokenizer::InputType::Binary};
  irs::bstring start_marker;
  irs::bstring end_marker;
  NGramMode ngram_mode{NGramMode::All};
  bool lowercase{false};
};

template<typename NGramOptions>
struct ConfigWith {
  std::variant<irs::KeywordTokenizer::Options,
               irs::analysis::StemmingTokenizer::Options,
               irs::analysis::DelimitedTokenizer::Options,
               irs::analysis::MultiDelimitedTokenizer::Options,
               irs::analysis::PatternTokenizer::Options,
               irs::analysis::PathHierarchyTokenizer::Options, NGramOptions>
    config;
};

template<typename Config>
std::string PackAs(const Config& config) {
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer serializer{stream};
  irs::utils::WriteTuple(serializer, config);
  return std::string{reinterpret_cast<const char*>(stream.GetData()),
                     stream.GetPosition()};
}

std::string UnpackError(const std::string& bytes) {
  try {
    UnpackTokenizerOptions("dict", bytes);
  } catch (const std::exception& e) {
    return e.what();
  }
  return {};
}

TEST(TokenizerEntry, OptionMissingFromAnOlderReleaseReadsItsDefault) {
  const auto bytes = PackAs(ConfigWith<PrevNGramOptions>{PrevNGramOptions{
    .min_gram = 2,
    .max_gram = 4,
    .preserve_original = false,
    .start_marker = irs::bstring{irs::byte_type{'^'}},
  }});
  const auto config = UnpackTokenizerOptions("dict", bytes);
  const auto& options = std::get<NGramTokenizer::Options>(config.config);
  EXPECT_EQ(options.min_gram, 2u);
  EXPECT_EQ(options.max_gram, 4u);
  EXPECT_FALSE(options.preserve_original);
  EXPECT_EQ(options.start_marker, irs::bstring{irs::byte_type{'^'}});
  EXPECT_EQ(options.ngram_mode, NGramMode::All);
}

TEST(TokenizerEntry, NewerOptionAtItsDefaultIsReadAsIfAbsent) {
  const auto bytes = PackAs(ConfigWith<NextNGramOptions>{NextNGramOptions{
    .min_gram = 2,
    .max_gram = 3,
    .ngram_mode = NGramMode::Prefix,
  }});
  EXPECT_EQ(bytes, PackTokenizerOptions(
                     irs::analysis::TokenizerOptions{NGramTokenizer::Options{
                       .min_gram = 2,
                       .max_gram = 3,
                       .ngram_mode = NGramMode::Prefix,
                     }}));
  const auto config = UnpackTokenizerOptions("dict", bytes);
  EXPECT_EQ(std::get<NGramTokenizer::Options>(config.config).ngram_mode,
            NGramMode::Prefix);
}

TEST(TokenizerEntry, NewerOptionInUseIsRefused) {
  const auto message =
    UnpackError(PackAs(ConfigWith<NextNGramOptions>{NextNGramOptions{
      .min_gram = 2,
      .max_gram = 3,
      .lowercase = true,
    }}));
  EXPECT_NE(message.find("cannot read text search dictionary \"dict\""),
            std::string::npos)
    << message;
}

TEST(TokenizerEntry, TrailingBytesAreRefused) {
  auto bytes = PackTokenizerOptions(irs::analysis::TokenizerOptions{
    NGramTokenizer::Options{.min_gram = 2, .max_gram = 3}});
  bytes.push_back('\0');
  EXPECT_FALSE(UnpackError(bytes).empty());
}

TEST(TokenizerEntry, AnAnalyzerKeepsTheInputItWasBoundFor) {
  irs::analysis::WildcardTokenizer::Options options;
  options.base_analyzer = std::make_unique<irs::analysis::TokenizerOptions>(
    irs::analysis::TokenizerOptions{.config =
                                      irs::KeywordTokenizer::Options{}});
  const auto wildcard = std::make_shared<Tokenizer>(
    search::Features{},
    irs::analysis::TokenizerOptions{.config = std::move(options)});
  auto& context = sdb::test::EngineContext();
  const auto binary_terms = [&](duckdb::LogicalTypeId input) {
    const auto analyzer = irs::analysis::TokenizerPool::Acquire(
      wildcard->Bind(context, duckdb::LogicalType{input}, {}, {}), context);
    return irs::utils::downCast<irs::analysis::WildcardTokenizer>(*analyzer)
      .BinaryTerms();
  };
  EXPECT_TRUE(binary_terms(duckdb::LogicalTypeId::BLOB));
  EXPECT_FALSE(binary_terms(duckdb::LogicalTypeId::VARCHAR));
  EXPECT_TRUE(binary_terms(duckdb::LogicalTypeId::BLOB));
  EXPECT_EQ(wildcard->Bind(context, duckdb::LogicalType::BLOB, {}, {}),
            wildcard->Bind(context, duckdb::LogicalType::BLOB, {}, {}));
  EXPECT_NE(wildcard->Bind(context, duckdb::LogicalType::BLOB, {}, {}),
            wildcard->Bind(context, duckdb::LogicalType::VARCHAR, {}, {}));
}

TEST(TokenizerEntry, DictionariesAndIndexFieldsWithOneBindingShareAPool) {
  const auto make = [] {
    return std::make_shared<Tokenizer>(
      search::Features{},
      irs::analysis::TokenizerOptions{
        NGramTokenizer::Options{.min_gram = 2, .max_gram = 3}});
  };
  auto& context = sdb::test::EngineContext();
  auto& db = duckdb::DatabaseInstance::GetDatabase(context);
  const auto first =
    make()->Bind(context, duckdb::LogicalType::VARCHAR, {}, {});
  const auto second =
    make()->Bind(context, duckdb::LogicalType::VARCHAR, {}, {});
  EXPECT_EQ(first, second);
  EXPECT_EQ(first, PoolOf(db, first->Config()));
  EXPECT_NE(first, make()->Bind(context, duckdb::LogicalType::BLOB, {}, {}));
}

TEST(TokenizerEntry, AnInfoThatWasNeverParsedCopies) {
  duckdb::CreateTokenizerInfo info;
  info.definition = "keyword()";
  const auto copy = info.Copy();
  const auto& tokenizer = copy->Cast<duckdb::CreateTokenizerInfo>();
  EXPECT_EQ("keyword()", tokenizer.definition);
  EXPECT_FALSE(tokenizer.parsed_definition);
}

}  // namespace
}  // namespace sdb::catalog
