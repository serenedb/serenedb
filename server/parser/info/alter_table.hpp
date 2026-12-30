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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/compression/type.hpp"
#include "server/catalog/trigger_type.hpp"
#include "server/parser/info/alter.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

struct AlterTableInfo final : AlterInfoOf<AlterTableInfo, AlterType::Table> {
  using Path = std::vector<Identifier>;

  struct AddColumn {
    Path parent;
    ParsedColumn column;
    std::vector<ParsedConstraint> constraints;
    bool if_not_exists = false;
  };
  struct DropColumn {
    Path column;
    bool if_exists = false;
    bool cascade = false;
  };
  struct RenameColumn {
    Path column;
    Identifier new_name;
  };
  struct SetColumnType {
    Path column;
    std::optional<LogicalType> type;
    std::shared_ptr<const ParsedExpression> expression;
  };
  struct SetDefault {
    Path column;
    std::shared_ptr<const ParsedExpression> value;
  };
  struct SetNotNull {
    Path column;
    bool not_null = true;
  };
  struct AddIdentity {
    Path column;
    ParsedIdentity identity;
  };
  struct SetIdentity {
    Path column;
    std::optional<ParsedIdentity::Kind> kind;
    SequenceChange change;
  };
  struct DropIdentity {
    Path column;
    bool if_exists = false;
  };
  struct SetCompression {
    Identifier column;
    CompressionType compression = CompressionType::COMPRESSION_AUTO;
    uint8_t level = 0;
  };
  struct AddConstraint {
    ParsedConstraint constraint;
  };
  struct ValidateConstraint {
    Identifier name;
  };
  struct DropConstraint {
    Identifier name;
    bool if_exists = false;
    bool cascade = false;
  };
  struct AlterConstraint {
    Identifier name;
    ConstraintCheckMode check_mode = ConstraintCheckMode::DEFAULT;
  };
  struct RenameConstraint {
    Identifier name;
    Identifier new_name;
  };
  struct SetTriggerFiring {
    Identifier trigger;
    TriggerFiring firing = TriggerFiring::ORIGIN;
  };
  struct SetSort {
    std::vector<ParsedSortKey> sort;
  };
  struct SetPartition {
    std::vector<std::shared_ptr<const ParsedExpression>> partition;
  };
  struct SetOptions {
    ParsedOptions options;
  };
  struct ResetOptions {
    std::vector<std::string> names;
  };

  using Action = std::variant<
    AddColumn, DropColumn, RenameColumn, SetColumnType, SetDefault, SetNotNull,
    AddIdentity, SetIdentity, DropIdentity, SetCompression, AddConstraint,
    ValidateConstraint, DropConstraint, AlterConstraint, RenameConstraint,
    SetTriggerFiring, SetSort, SetPartition, SetOptions, ResetOptions>;

  static std::string ToString(const Action& action);
  std::string ToString() const final;

  AlterTarget target;
  std::vector<Action> actions;
};

}  // namespace duckdb
