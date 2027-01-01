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

#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/sort/order_type.hpp"

namespace sdb::remote {

enum class Escape : uint8_t {
  Double,
  Backslash,
};

struct SqlOrder {
  std::string_view column;
  const duckdb::LogicalType& type;
  std::string_view remote_type;
  duckdb::OrderType direction = duckdb::OrderType::ASCENDING;
  duckdb::OrderByNullType nulls = duckdb::OrderByNullType::NULLS_LAST;
};

struct SqlSyntax {
  std::string_view schema = "SCHEMA";
  std::string_view stored = " GENERATED ALWAYS AS (";
  std::string_view stored_end = ") STORED";
  std::string_view computed = " GENERATED ALWAYS AS (";
  std::string_view computed_end = ")";
  std::string_view security_invoker = " WITH (security_invoker = true)";
  std::string_view change_column = "ALTER COLUMN ";
  std::string_view set_type = " TYPE ";
  std::string_view set_default = " SET DEFAULT ";
  std::string_view drop_default = " DROP DEFAULT";
  std::string_view engine;
  std::string_view integer_division = "/";
  std::string (*literal)(const duckdb::Value& value) = nullptr;
  bool constraints = true;
  bool conversions = true;
  bool cascades = true;
  bool serials = true;
  bool indexes = true;
  bool types = true;
  bool replaces_tables = false;
  bool conditional_views = false;
  bool renames_by_path = false;
  bool comments_by_alter = false;
};

struct SqlDialect {
  char name_quote = '"';
  Escape escape = Escape::Double;
  bool compares_nulls = false;
  bool nests_everything = false;
  bool describes_commands = false;
  std::string_view no_column = "NULL";
  std::string_view text_collation;
  bool (*append_constant)(std::string& out, const duckdb::Value& value);
  void (*append_field)(std::string& out, std::string_view parent,
                       std::string_view name) = nullptr;
  bool (*append_order)(std::string& out, const SqlOrder& order) = nullptr;
  bool (*pushes_filters)(const duckdb::ClientContext& context) = nullptr;
  bool (*pushes_order)(const duckdb::ClientContext& context) = nullptr;
  duckdb::LogicalType (*stored_type)(const duckdb::LogicalType& type) = nullptr;
  std::string (*type_name)(const duckdb::LogicalType& type,
                           bool nullable) = nullptr;
  SqlSyntax syntax;
};

}  // namespace sdb::remote
