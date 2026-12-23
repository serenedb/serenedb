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

namespace sdb::catalog {

enum class Kind : uint8_t {
  None = 0,
  Role = 1,
  Membership = 2,
  Setting = 3,
  DefaultPrivileges = 4,
  Tablespace = 5,
  Secret = 6,
  Database = 7,
  Server = 8,
  WrapperGrants = 9,
  Origin = 10,
  Schema = 11,
  Subscription = 12,
  Table = 13,
  View = 14,
  Sequence = 15,
  Type = 16,
  Function = 17,
  Dictionary = 18,
  Job = 19,
  Index = 20,
  Trigger = 21,

  ScalarFunction = 64,
  Aggregate = 65,
  WindowFunction = 66,
  TableFunction = 67,
  PragmaFunction = 68,
  CopyFormat = 69,
  Collation = 70,
  CoordinateSystem = 71,
  SecretType = 72,
  SecretProvider = 73,
  Wrapper = 74,
  Language = 75,
  AccessMethod = 76,
  SystemTable = 77,
};

constexpr bool IsLogged(Kind kind) noexcept {
  return kind != Kind::None && kind < Kind::ScalarFunction;
}

constexpr bool IsRelation(Kind kind) noexcept {
  return kind == Kind::Table || kind == Kind::View || kind == Kind::Sequence ||
         kind == Kind::Index || kind == Kind::SystemTable;
}

constexpr bool IsPlace(Kind kind) noexcept {
  return kind == Kind::Database || kind == Kind::Server;
}

constexpr bool IsBuiltinFunction(Kind kind) noexcept {
  return kind >= Kind::ScalarFunction && kind <= Kind::PragmaFunction;
}

enum class NameSet : uint8_t {
  Relations = 1,
  Types = 2,
  Functions = 3,
  Dictionaries = 4,
  Jobs = 5,
  Triggers = 6,
  Constraints = 7,
  Schemas = 8,
  Subscriptions = 9,
  Places = 10,
  Roles = 11,
  Tablespaces = 12,
  Secrets = 13,
  Origins = 14,
  Memberships = 15,
  Settings = 16,
  DefaultPrivileges = 17,
  WrapperGrants = 18,
  Collations = 19,
  CopyFormats = 20,
  Pragmas = 21,
  CoordinateSystems = 22,
  SecretTypes = 23,
  Wrappers = 24,
  Languages = 25,
  AccessMethods = 26,
};

}  // namespace sdb::catalog
