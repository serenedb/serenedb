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

#include "iresearch/analysis/sql_tokenizer.hpp"
#include "iresearch/analysis/tokenizer_config.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

#include "tests/iresearch/test_resources.hpp"

namespace tests {

inline irs::analysis::BoundTokenizerOptions Bound(
  const irs::analysis::TokenizerOptions& cfg,
  const duckdb::LogicalType& input = duckdb::LogicalType::VARCHAR) {
  const auto refuse = [](std::string_view owner, std::string_view text,
                         const duckdb::LogicalType&,
                         auto) -> irs::analysis::BoundSql {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(owner, " has nothing to bind \"", text, "\" with"));
  };
  irs::analysis::BindContext ctx{.bind_sql = refuse};
  return irs::analysis::BindConfig(irs::analysis::Clone(cfg), input, ctx);
}

inline irs::analysis::Tokenizer::ptr MakeBound(
  const irs::analysis::TokenizerOptions& cfg,
  const duckdb::LogicalType& input = duckdb::LogicalType::VARCHAR) {
  return irs::analysis::CreateTokenizer(Bound(cfg, input), Cache());
}

}  // namespace tests
