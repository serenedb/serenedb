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

#include "iresearch/analysis/tokenizer_config.hpp"

#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::analysis {

duckdb::LogicalTypeId TextOrBytes(std::string_view stage,
                                  const duckdb::LogicalType& input) {
  const auto id = input.id();
  if (id != duckdb::LogicalTypeId::VARCHAR &&
      id != duckdb::LogicalTypeId::BLOB) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(stage, ": takes text or bytes, not ", input.ToString()));
  }
  return id;
}

namespace {

template<typename Options>
duckdb::LogicalTypeId TermTypeOf(const Options& /*options*/,
                                 const duckdb::LogicalType& input) {
  return TextOrBytes(Options::Owner::type_name(), input);
}

template<typename Options>
  requires requires(const Options& options, const duckdb::LogicalType& input) {
    Options::Owner::TermType(options, input);
  }
duckdb::LogicalTypeId TermTypeOf(const Options& options,
                                 const duckdb::LogicalType& input) {
  return Options::Owner::TermType(options, input);
}

template<typename Options>
BoundTokenizerOptions BindTemplate(Options options,
                                   const duckdb::LogicalType& input,
                                   BindContext& /*ctx*/) {
  const auto term_type = TermTypeOf(options, input);
  return {.config = std::move(options), .term_type = term_type};
}

template<typename Options>
  requires requires { typename Options::Owner::Bound; }
BoundTokenizerOptions BindTemplate(Options options,
                                   const duckdb::LogicalType& input,
                                   BindContext& ctx) {
  return Options::Owner::Bind(std::move(options), input, ctx);
}

}  // namespace

BoundTokenizerOptions BindConfig(TokenizerOptions definition,
                                 const duckdb::LogicalType& input,
                                 BindContext& ctx) {
  auto bound = std::visit(
    [&](auto& options) { return BindTemplate(std::move(options), input, ctx); },
    definition.config);
  bound.input = input.id();
  return bound;
}

}  // namespace irs::analysis
