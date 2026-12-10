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

#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/analysis/tokenizer_pool.hpp>
#include <iresearch/common/serializer/deserializer.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/main/extension/extension_loader.hpp>
#include <iresearch/parser/parsed_expression.hpp>
#include <string>
#include <string_view>

#include "catalog/entry/tokenizer.h"
#include "pg/option_help.h"

namespace sdb::connector {

inline constexpr std::string_view kTokenizerValueTypeName = "tokenizer";

const duckdb::LogicalType& TokenizerType();

duckdb::Value DefaultValue(const pg::OptionInfo& info);

duckdb::ScalarFunction MakeTokenizerLexize(duckdb::LogicalType tokenizer);

irs::analysis::BoundTokenizerOptions BindOptions(
  duckdb::ClientContext& context, irs::analysis::TokenizerOptions options,
  const duckdb::LogicalType& input,
  duckdb::optional_ptr<const duckdb::SchemaCatalogEntry> schema = nullptr);

duckdb::shared_ptr<irs::analysis::TokenizerPool> BindDictionaryForCall(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const catalog::TokenizerCatalogEntry& dictionary,
  const duckdb::LogicalType& input);

duckdb::unique_ptr<duckdb::FunctionData> BindDictionaryLexize(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const catalog::TokenizerCatalogEntry& dictionary);

duckdb::unique_ptr<duckdb::FunctionData> DeserializeLexize(
  duckdb::Deserializer& deserializer, duckdb::BoundScalarFunction& fn);

struct CompiledTokenizer {
  irs::analysis::TokenizerOptions options;
  std::string definition;
};

CompiledTokenizer CompileTokenizerDefinition(
  duckdb::ClientContext& context, const duckdb::Identifier& catalog,
  std::string_view definition,
  duckdb::unique_ptr<duckdb::ParsedExpression> parsed);

void RegisterTokenizerFunctions(duckdb::ExtensionLoader& loader);

}  // namespace sdb::connector
