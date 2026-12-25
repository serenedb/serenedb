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

#include <iresearch/database_connector/sql_dialect.hpp>
#include <iresearch/parser/parsed_data/write_info.hpp>
#include <iresearch/planner/expression.hpp>
#include <span>
#include <string>
#include <string_view>

namespace sdb::remote {

struct NamePattern {
  std::string_view name;
  bool any_case = false;
};

void AppendName(const SqlDialect& dialect, std::string& out,
                std::string_view name);
void AppendText(const SqlDialect& dialect, std::string& out,
                std::string_view text);
void AppendPath(const SqlDialect& dialect, std::string& out,
                std::span<const std::string> path);
std::string QuotedName(const SqlDialect& dialect, std::string_view name);
std::string QuotedText(const SqlDialect& dialect, std::string_view text);
std::string AndNamed(const SqlDialect& dialect, std::string_view column,
                     const NamePattern& pattern);

bool AppendFilter(const SqlDialect& dialect, std::string& out,
                  std::string_view column, const duckdb::Expression& filter);
bool AppendOnConflict(const SqlDialect& dialect, std::string& out,
                      std::string_view table,
                      const duckdb::OnConflictInfo& conflict);

}  // namespace sdb::remote
