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

#include <absl/functional/function_ref.h>

#include <iresearch/analysis/sql_tokenizer.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/common/optional_ptr.hpp>
#include <iresearch/main/client_context.hpp>
#include <string_view>

namespace sdb::connector {

inline constexpr std::string_view kInputColumn = "input";

irs::analysis::BoundSql BindSqlExpression(
  duckdb::ClientContext& ctx,
  duckdb::optional_ptr<const duckdb::SchemaCatalogEntry> schema,
  std::string_view owner, std::string_view text,
  const duckdb::LogicalType& input,
  absl::FunctionRef<duckdb::LogicalType(const duckdb::LogicalType&)>
    result_type);

}  // namespace sdb::connector
