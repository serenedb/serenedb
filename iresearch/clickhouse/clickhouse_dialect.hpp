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
#include <string>
#include <string_view>

namespace sdb::remote {

class ClickHouseDialect final : public SqlDialect {
 public:
  void AppendName(std::string& out, std::string_view name) const final;
  void AppendText(std::string& out, std::string_view text) const final;
  bool AppendConstant(std::string& out,
                      const duckdb::Value& value) const final;
  void AppendField(std::string& out, std::string_view parent,
                   std::string_view name) const final;
  void AppendType(std::string& out,
                  const duckdb::LogicalType& type) const final;
  bool AppendOrder(std::string& out, std::string_view column,
                   const duckdb::LogicalType& type,
                   std::string_view remote_type, duckdb::OrderType order,
                   duckdb::OrderByNullType nulls) const final;

  std::string_view NoColumn() const noexcept final { return "false"; }
  bool NestsEverything() const noexcept final { return true; }
  bool EscapesBackslash() const noexcept final { return true; }
  std::string_view OrderSetting() const noexcept final {
    return "ch_order_pushdown";
  }
  std::string_view FilterSetting() const noexcept final {
    return "ch_experimental_filter_pushdown";
  }
};

inline constexpr ClickHouseDialect kClickHouseDialect;

std::string ClickHouseName(std::string_view name);
std::string ClickHouseText(std::string_view text);

}  // namespace sdb::remote
