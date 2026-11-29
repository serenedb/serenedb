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

template<typename T>
struct Binding {
  static BoundTokenizerOptions Bind(typename T::Options options,
                                    const duckdb::LogicalType& input,
                                    BindContext& /*ctx*/) {
    const auto terms = T::Terms(options, input);
    return {.config = std::move(options), .terms = terms};
  }
};

template<typename T>
  requires requires { typename T::Bound; }
struct Binding<T> {
  static BoundTokenizerOptions Bind(typename T::Options options,
                                    const duckdb::LogicalType& input,
                                    BindContext& ctx) {
    return T::Bind(std::move(options), input, ctx);
  }
};

}  // namespace

BoundTokenizerOptions BindConfig(TokenizerOptions definition,
                                 const duckdb::LogicalType& input,
                                 BindContext& ctx) {
  auto bound = std::visit(
    [&]<typename Options>(Options& options) {
      return Binding<typename Options::Owner>::Bind(std::move(options), input,
                                                    ctx);
    },
    definition.config);
  bound.input = input.id();
  return bound;
}

}  // namespace irs::analysis
