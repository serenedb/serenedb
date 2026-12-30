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

#include "iresearch/types/name/identifier.hpp"
#include "server/catalog/definition.hpp"
#include "server/parser/info/alter.hpp"
#include "server/parser/info/create_database.hpp"
#include "server/parser/info/create_function.hpp"
#include "server/parser/info/create_job.hpp"
#include "server/parser/info/create_server.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"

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

  bool restart = false;
  AlterTarget target;
  std::optional<int64_t> restart_with;
  std::optional<QualifiedColumnName> owned_by;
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

struct AlterEnumInfo final : AlterInfoOf<AlterEnumInfo, AlterType::Enum> {
  enum class Place : uint8_t {
    Before,
    After,
  };
  struct Neighbor {
    Place place = Place::After;
    std::string value;
  };
  struct AddValue {
    std::string value;
    bool if_not_exists = false;
    std::optional<Neighbor> neighbor;
  };
  struct RenameValue {
    std::string value;
    std::string new_value;
  };

  using Action = std::variant<AddValue, RenameValue>;

  std::string ToString() const final;

  AlterTarget target;
  Action action;
};

struct AlterJobInfo final : AlterInfoOf<AlterJobInfo, AlterType::Job> {
  std::string ToString() const final;

  bool suspended = false;
  AlterTarget target;
  std::optional<ParsedSchedule> schedule;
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

  DatabaseOptions options;
  AlterTarget target;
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
  Action action = Action::Enable;
  AlterTarget target;
  std::string connection;
  std::vector<std::string> publications;
  sdb::catalog::Options options;
};

}  // namespace duckdb
