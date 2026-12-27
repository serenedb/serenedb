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

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "catalog/definition.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/parsed_data/create_database_info.hpp"
#include "iresearch/parser/parsed_data/create_function_info.hpp"
#include "iresearch/parser/parsed_data/create_job_info.hpp"
#include "iresearch/parser/parsed_data/create_server_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb {

struct AlterIndexInfo final : AlterInfoOf<AlterIndexInfo, AlterType::Index> {
  std::string ToString() const final;

  AlterTarget target;
  sdb::catalog::Options set;
  std::vector<std::string> reset;
};

struct AlterSequenceInfo final
  : AlterInfoOf<AlterSequenceInfo, AlterType::Sequence> {
  std::string ToString() const final;

  AlterTarget target;
  std::optional<int64_t> restart_with;
  std::optional<QualifiedColumnName> owned_by;
  bool restart = false;
};

struct AlterFunctionInfo final
  : AlterInfoOf<AlterFunctionInfo, AlterType::Function> {
  std::string ToString() const final;

  AlterTarget target;
  FunctionAttributes attributes;
};

struct AlterDomainInfo final : AlterInfoOf<AlterDomainInfo, AlterType::Domain> {
  struct SetDefault {
    std::shared_ptr<const ParsedExpression> value;
  };
  struct DropNotNull {};
  struct AddConstraint {
    ParsedConstraint constraint;
  };
  struct DropConstraint {
    Identifier name;
    bool if_exists = false;
  };
  struct RenameConstraint {
    Identifier name;
    Identifier new_name;
  };

  using Action = std::variant<SetDefault, DropNotNull, AddConstraint,
                              DropConstraint, RenameConstraint>;

  std::string ToString() const final;

  AlterTarget target;
  Action action;
};

struct AlterJobInfo final : AlterInfoOf<AlterJobInfo, AlterType::Job> {
  std::string ToString() const final;

  AlterTarget target;
  std::optional<ParsedSchedule> schedule;
  bool suspended = false;
};

struct AlterSchemaInfo final : AlterInfoOf<AlterSchemaInfo, AlterType::Schema> {
  std::string ToString() const final;

  AlterTarget target;
  ParsedOptions set;
  std::vector<std::string> reset;
};

struct AlterDatabaseInfo final
  : AlterInfoOf<AlterDatabaseInfo, AlterType::Database> {
  std::string ToString() const final;

  AlterTarget target;
  DatabaseOptions options;
};

struct AlterServerInfo final : AlterInfoOf<AlterServerInfo, AlterType::Server> {
  enum class Action : uint8_t {
    Add,
    Set,
    Drop,
  };
  struct Option {
    Action action = Action::Add;
    std::string name;
    std::string value;
  };

  std::string ToString() const final;

  AlterTarget target;
  std::vector<Option> options;
};

struct AlterSubscriptionInfo final
  : AlterInfoOf<AlterSubscriptionInfo, AlterType::Subscription> {
  enum class Action : uint8_t {
    Enable,
    Disable,
    SetConnection,
    SetPublication,
    AddPublication,
    DropPublication,
    RefreshPublication,
    Skip,
    SetOptions,
  };

  std::string ToString() const final;

  AlterTarget target;
  Action action = Action::Enable;
  std::string connection;
  std::vector<std::string> publications;
  sdb::catalog::Options options;
};

}  // namespace duckdb
