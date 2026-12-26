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

#include <concepts>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/role_option.hpp"
#include "iresearch/common/enums/compression_type.hpp"
#include "iresearch/common/enums/trigger_type.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/parser/parsed_data/alter_object_info.hpp"
#include "iresearch/parser/parsed_data/alter_role_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_database_info.hpp"
#include "iresearch/parser/parsed_data/create_function_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/parsed_data/create_role_info.hpp"
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_data/object_name.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/role_spec.hpp"

namespace duckdb {

using SharedExpression = std::shared_ptr<const ParsedExpression>;
using ParameterMode = sdb::catalog::Parameter::Mode;

struct OptionClause {
  Identifier name;
  SharedExpression value;
};

struct NullClause {};

struct DefaultClause {
  SharedExpression value;
};

struct CollationClause {
  std::string name;
};

struct CompressionClause {
  CompressionType type = CompressionType::COMPRESSION_AUTO;
  uint8_t level = 0;
};

using ColumnClause = std::variant<NullClause, DefaultClause, CollationClause,
                                  CompressionClause, ParsedConstraint>;

struct GeneratedClause {
  SharedExpression value;
  sdb::catalog::Column::Content content =
    sdb::catalog::Column::Content::Virtual;
};

struct ColumnWithClauses {
  std::vector<Identifier> parent;
  ParsedColumn column;
  std::vector<ParsedConstraint> constraints;
  std::string conflict;
};

using TableElement = std::variant<ColumnWithClauses, ParsedConstraint>;

struct TableClause {
  std::unique_ptr<CreateTableInfo> info;
  std::string conflict;
};

struct TableActionClause {
  template<typename T>
    requires std::constructible_from<AlterTableInfo::Action, T>
  TableActionClause(T&& action) : action{std::forward<T>(action)} {}

  AlterTableInfo::Action action;
  std::string conflict;
};

struct PartitionAndSort {
  std::vector<SharedExpression> partition;
  std::vector<ParsedSortKey> sort;
};

struct OpclassClause {
  QualifiedName name;
  std::optional<sdb::catalog::Options> options;
};

struct IndexColumnsClause {
  std::vector<ParsedIndexKey> keys;
  std::vector<ParsedIndexKey> included;
};

struct AlterSequenceClause {
  SequenceOptions options;
  std::optional<int64_t> restart_with;
  bool restart = false;
};

struct JobBodyClause {
  std::string script;
  bool quoted = false;
};

struct TriggerEventClause {
  TriggerEventType event = TriggerEventType::INSERT_EVENT;
  std::vector<Identifier> columns;
};

struct TransitionTables {
  Identifier new_table;
  Identifier old_table;
};

struct ParameterClause {
  Identifier name;
  std::optional<LogicalType> type;
  std::unique_ptr<ParsedExpression> value;
  ParameterMode mode = ParameterMode::In;
};

struct FunctionBodyClause {
  decltype(ParsedFunction::body) body;
  std::string text;
};

struct FunctionWithType {
  ParsedFunction function;
  std::string text;
  bool of_language = false;
};

struct FunctionResultClause {
  std::vector<ParsedResultColumn> columns;
  bool is_set = false;
  bool is_table = false;
};

struct FunctionClause {
  FunctionAttributes attributes;
  std::optional<bool> language;
  std::optional<bool> cost;
  std::optional<bool> rows;
  std::optional<bool> parallel;
  std::optional<bool> leakproof;
};

struct DatabaseClauses {
  std::optional<RoleSpec> owner;
  DatabaseOptions options;
};

struct RoleClause {
  RoleAttributes attributes;
  std::vector<RoleSpec> in_roles;
  std::vector<RoleSpec> members;
  std::vector<RoleSpec> admins;
};

struct SettingsClause {
  SettingChange change;
  bool reset_all = false;
};

struct PrivilegeClause {
  std::string keyword;
  std::vector<Identifier> columns;
};

struct GrantTargetClause {
  ObjectType type = ObjectType::Table;
  std::vector<ObjectName> objects;
  bool all_in_schema = false;
};

struct MemberOptionClause {
  std::string name;
  bool value = true;
};

struct AnalyzeTarget {
  QualifiedName table;
  std::vector<Identifier> columns;
};

}  // namespace duckdb
