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

BoundTokenizerOptions BindConfig(TokenizerOptions definition,
                                 const duckdb::LogicalType& input,
                                 BindContext& ctx) {
  BoundTokenizerOptions bound;
  bound.terms = std::visit(
    [&]<typename Options>(Options& def) {
      using Owner = typename Options::Owner;
      using Bound = typename BoundOf<Owner>::type;
      auto& out = bound.config.template emplace<Bound>();
      if constexpr (!std::is_same_v<Bound, Options>) {
        return Owner::Bind(std::move(def), out, input, ctx);
      } else {
        out = std::move(def);
        if constexpr (requires { Owner::Bind(out, input, ctx); }) {
          return Owner::Bind(out, input, ctx);
        } else {
          return TextOrBytes(Owner::type_name(), input);
        }
      }
    },
    definition.config);
  bound.input = input.id();
  return bound;
}

}  // namespace irs::analysis
