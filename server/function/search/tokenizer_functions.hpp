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
#include <string>
#include <string_view>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/tokenizer/config.hpp"
#include "server/catalog/tokenizer/option_help.hpp"
#include "server/catalog/tokenizer/pool.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/planner/binder.hpp"

namespace sdb::connector {

inline constexpr std::string_view kTokenizerValueTypeName = "tokenizer";

const duckdb::LogicalType& TokenizerType();

duckdb::Value DefaultValue(const pg::OptionInfo& info);

duckdb::ScalarFunction MakeTokenizerLexize(duckdb::LogicalType tokenizer);

irs::analysis::BoundTokenizerOptions BindOptions(
  duckdb::ClientContext& context, irs::analysis::TokenizerOptions options,
  const duckdb::LogicalType& input);

std::shared_ptr<irs::analysis::TokenizerPool> BindDictionaryForCall(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const catalog::Object& dictionary, const duckdb::LogicalType& input);

std::unique_ptr<duckdb::FunctionData> BindDictionaryLexize(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const catalog::Object& dictionary);

std::unique_ptr<duckdb::FunctionData> DeserializeLexize(
  duckdb::Deserializer& deserializer, duckdb::BoundScalarFunction& fn);

irs::analysis::TokenizerOptions OptionsOf(duckdb::Binder& binder,
                                          const catalog::Object& dictionary,
                                          std::string_view operation);

struct CompiledStages {
  irs::analysis::TokenizerOptions options;
  std::string definition;
};

CompiledStages CompileStages(duckdb::Binder& binder,
                             std::unique_ptr<duckdb::ParsedExpression> stages,
                             std::string_view operation);

std::shared_ptr<const duckdb::ParsedExpression> ParseStages(
  duckdb::Binder& binder, std::string_view definition);

void RegisterTokenizerFunctions(duckdb::BuiltinFunctions& loader);

}  // namespace sdb::connector
