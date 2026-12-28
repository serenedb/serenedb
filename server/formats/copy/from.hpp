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

#include "server/formats/copy/options.hpp"
#include "server/function/copy_function.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

struct CopyFromRules {
  CopyDialectKind dialect = CopyDialectKind::PG_COPY;
  bool detects_dialect = false;
  CopyFormatOptions options;
  std::string table;
  std::vector<std::string> names;
  std::vector<bool> force_not_null;
  std::vector<bool> force_null;
  std::vector<std::unique_ptr<Expression>> defaults;
  bool protocol = true;
  bool end_marker_stripped = false;

  bool Text() const { return options.format == CopyFormat::TEXT; }
};

std::unique_ptr<FunctionData> PostgresCopyFromBind(
  ClientContext& context, CopyFromFunctionBindInput& input,
  std::vector<Identifier>& expected_names,
  std::vector<LogicalType>& expected_types, CopyFormat format,
  bool end_marker_stripped);

}  // namespace duckdb
