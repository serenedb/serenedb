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
#include "server/session/client_context.hpp"
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "tests/iresearch/analysis/tokenizer_fuzz_specs.hpp"
#include "tests/server/engine_context.hpp"

namespace sdb::test {

irs::analysis::BoundTokenizerOptions BindSql(
  const irs::analysis::TokenizerOptions& options,
  const duckdb::LogicalType& input = duckdb::LogicalType::VARCHAR,
  duckdb::ClientContext& context = EngineContext());

irs::analysis::Tokenizer::ptr MakeSql(
  const irs::analysis::TokenizerOptions& options,
  const duckdb::LogicalType& input = duckdb::LogicalType::VARCHAR,
  duckdb::ClientContext& context = EngineContext());

::tests::fuzz::Spec SqlSpec(std::string name, std::string expression,
                            std::vector<std::string> dict);

const std::vector<::tests::fuzz::Spec>& SqlSpecs();

}  // namespace sdb::test
