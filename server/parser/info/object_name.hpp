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
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "server/catalog/kind.hpp"
#include "server/parser/qualified_name.hpp"

namespace duckdb {

enum class ObjectType : uint8_t {
  Table,
  View,
  Sequence,
  Index,
  Type,
  Domain,
  Function,
  Procedure,
  Routine,
  Macro,
  TableMacro,
  Dictionary,
  Job,
  Trigger,
  Schema,
  Database,
  Server,
  Wrapper,
  Tablespace,
  Role,
  Secret,
  Subscription,
  PropertyGraph,
};

constexpr sdb::catalog::Kind KindOf(ObjectType type) noexcept {
  using sdb::catalog::Kind;
  switch (type) {
    case ObjectType::Table:
      return Kind::Table;
    case ObjectType::View:
      return Kind::View;
    case ObjectType::Sequence:
      return Kind::Sequence;
    case ObjectType::Index:
      return Kind::Index;
    case ObjectType::Type:
    case ObjectType::Domain:
      return Kind::Type;
    case ObjectType::Function:
    case ObjectType::Procedure:
    case ObjectType::Routine:
    case ObjectType::Macro:
    case ObjectType::TableMacro:
      return Kind::Function;
    case ObjectType::Dictionary:
      return Kind::Dictionary;
    case ObjectType::Job:
      return Kind::Job;
    case ObjectType::Trigger:
      return Kind::Trigger;
    case ObjectType::Schema:
      return Kind::Schema;
    case ObjectType::Database:
      return Kind::Database;
    case ObjectType::Server:
      return Kind::Server;
    case ObjectType::Wrapper:
      return Kind::Wrapper;
    case ObjectType::Tablespace:
      return Kind::Tablespace;
    case ObjectType::Role:
      return Kind::Role;
    case ObjectType::Secret:
      return Kind::Secret;
    case ObjectType::Subscription:
      return Kind::Subscription;
    case ObjectType::PropertyGraph:
      return Kind::PropertyGraph;
  }
  return Kind::None;
}

constexpr bool IsRoutine(ObjectType type) noexcept {
  return type >= ObjectType::Function && type <= ObjectType::TableMacro;
}

struct ObjectName {
  ObjectName() = default;
  explicit ObjectName(QualifiedName name) : name{std::move(name)} {}

  std::string ToString() const;

  QualifiedName name;
  std::optional<std::vector<LogicalType>> arguments;
};

std::string ToString(const std::vector<ObjectName>& objects);

}  // namespace duckdb

template<>
constexpr magic_enum::customize::customize_t
magic_enum::customize::enum_name<duckdb::ObjectType>(
  duckdb::ObjectType type) noexcept {
  switch (type) {
    case duckdb::ObjectType::Table:
      return "TABLE";
    case duckdb::ObjectType::View:
      return "VIEW";
    case duckdb::ObjectType::Sequence:
      return "SEQUENCE";
    case duckdb::ObjectType::Index:
      return "INDEX";
    case duckdb::ObjectType::Type:
      return "TYPE";
    case duckdb::ObjectType::Domain:
      return "DOMAIN";
    case duckdb::ObjectType::Function:
      return "FUNCTION";
    case duckdb::ObjectType::Procedure:
      return "PROCEDURE";
    case duckdb::ObjectType::Routine:
      return "ROUTINE";
    case duckdb::ObjectType::Macro:
      return "MACRO";
    case duckdb::ObjectType::TableMacro:
      return "MACRO TABLE";
    case duckdb::ObjectType::Dictionary:
      return "TEXT SEARCH DICTIONARY";
    case duckdb::ObjectType::Job:
      return "JOB";
    case duckdb::ObjectType::Trigger:
      return "TRIGGER";
    case duckdb::ObjectType::Schema:
      return "SCHEMA";
    case duckdb::ObjectType::Database:
      return "DATABASE";
    case duckdb::ObjectType::Server:
      return "SERVER";
    case duckdb::ObjectType::Wrapper:
      return "FOREIGN DATA WRAPPER";
    case duckdb::ObjectType::Tablespace:
      return "TABLESPACE";
    case duckdb::ObjectType::Role:
      return "ROLE";
    case duckdb::ObjectType::Secret:
      return "SECRET";
    case duckdb::ObjectType::Subscription:
      return "SUBSCRIPTION";
    case duckdb::ObjectType::PropertyGraph:
      return "PROPERTY GRAPH";
  }
  return default_tag;
}
