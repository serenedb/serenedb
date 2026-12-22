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

#include "iresearch/analysis/tokenizer_config.hpp"
#include "server/catalog/tokenizer/pool.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/types/value.hpp"
#include "server/function/built_in_functions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/parser/parsed_expression.hpp"
#include <string>
#include <string_view>

#include "server/catalog/entry/tokenizer.hpp"
#include "server/catalog/tokenizer/option_help.hpp"

namespace sdb::connector {

inline constexpr std::string_view kTokenizerValueTypeName = "tokenizer";

const duckdb::LogicalType& TokenizerType();

duckdb::Value DefaultValue(const pg::OptionInfo& info);

duckdb::ScalarFunction MakeTokenizerLexize(duckdb::LogicalType tokenizer);

irs::analysis::BoundTokenizerOptions BindOptions(
  duckdb::ClientContext& context, irs::analysis::TokenizerOptions options,
  const duckdb::LogicalType& input,
  duckdb::optional_ptr<const duckdb::SchemaCatalogEntry> schema = nullptr);

std::shared_ptr<irs::analysis::TokenizerPool> BindDictionaryForCall(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const catalog::TokenizerCatalogEntry& dictionary,
  const duckdb::LogicalType& input);

std::unique_ptr<duckdb::FunctionData> BindDictionaryLexize(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const catalog::TokenizerCatalogEntry& dictionary);

std::unique_ptr<duckdb::FunctionData> DeserializeLexize(
  duckdb::Deserializer& deserializer, duckdb::BoundScalarFunction& fn);

struct CompiledTokenizer {
  irs::analysis::TokenizerOptions options;
  std::string definition;
};

CompiledTokenizer CompileTokenizerDefinition(
  duckdb::ClientContext& context, const duckdb::Identifier& catalog,
  std::string_view definition,
  std::unique_ptr<duckdb::ParsedExpression> parsed);

void RegisterTokenizerFunctions(duckdb::BuiltinFunctions& loader);

}  // namespace sdb::connector
