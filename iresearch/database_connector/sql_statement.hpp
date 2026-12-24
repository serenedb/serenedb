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

#include <iresearch/common/identifier.hpp>
#include <iresearch/database_connector/sql_dialect.hpp>
#include <iresearch/parser/parsed_expression.hpp>
#include <iresearch/parser/query_node.hpp>
#include <span>
#include <string>

#include "catalog/object.h"

namespace sdb::remote {

std::string LocalText(const SqlDialect& dialect, const catalog::Object& server,
                      const duckdb::ParsedExpression& expression);
std::string LocalText(const SqlDialect& dialect, const catalog::Object& server,
                      const duckdb::QueryNode& query);
std::string JoinNames(const SqlDialect& dialect,
                      std::span<const duckdb::Identifier> names);

}  // namespace sdb::remote
