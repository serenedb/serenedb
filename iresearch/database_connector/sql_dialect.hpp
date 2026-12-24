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

#include <iresearch/common/enums/order_type.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/planner/expression.hpp>
#include <string>
#include <string_view>

namespace sdb::remote {

class SqlDialect {
 public:
  virtual ~SqlDialect() = default;

  virtual void AppendName(std::string& out, std::string_view name) const = 0;
  virtual void AppendText(std::string& out, std::string_view text) const = 0;
  virtual bool AppendConstant(std::string& out,
                              const duckdb::Value& value) const = 0;
  virtual void AppendField(std::string& out, std::string_view parent,
                           std::string_view name) const = 0;
  virtual void AppendType(std::string& out,
                          const duckdb::LogicalType& type) const = 0;
  virtual bool AppendOrder(std::string& out, std::string_view column,
                           const duckdb::LogicalType& type,
                           std::string_view remote_type,
                           duckdb::OrderType order,
                           duckdb::OrderByNullType nulls) const = 0;
  virtual bool AppendRowIdFilter(std::string& out,
                                 const duckdb::Expression& filter) const {
    return false;
  }

  virtual std::string_view NoColumn() const noexcept { return "NULL"; }
  virtual std::string_view TextCollation() const noexcept { return {}; }
  virtual bool ComparesNulls() const noexcept { return false; }
  virtual bool NestsEverything() const noexcept { return false; }
  virtual bool EscapesBackslash() const noexcept { return false; }
  virtual std::string_view OrderSetting() const noexcept = 0;
  virtual std::string_view FilterSetting() const noexcept = 0;
};

}  // namespace sdb::remote
