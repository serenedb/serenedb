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

#include <absl/container/inlined_vector.h>

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/version.hpp"
#include "server/catalog/view.hpp"

namespace sdb::catalog {

struct ObjectName {
  bool operator==(const ObjectName&) const = default;

  NameKey key;
  Oid oid = 0;
};

bool IsComposite(const Object& object) noexcept;
bool HasBaseType(const Object& object) noexcept;
std::vector<ObjectName> NamesOf(const Object& object, Oid schema);

std::string_view NounOf(Kind kind) noexcept;
std::string_view NounOf(NameSet set) noexcept;
std::string_view NounOf(const Object& object) noexcept;
std::string NotSupportedFor(Kind relation);
[[noreturn]] void ThrowCannotOpen(std::string_view relation, Kind kind);
int MissingCodeOf(NameSet set) noexcept;

std::string FunctionName(std::string_view name,
                         std::span<const Parameter> parameters);
std::string FunctionName(std::string_view name,
                         std::span<const duckdb::LogicalType> types);
std::string FrontOfMembershipName(Oid role);
std::string MembershipName(Oid role, Oid member, Oid grantor);
std::string SettingName(Oid role);
std::string DefaultPrivilegesName(Oid role, Oid schema, Kind objects);
std::string WrapperGrantsName(Oid wrapper);

using ColumnNames = irs::containers::FlatHashMap<Oid, std::string_view>;

ColumnNames NamesOfColumns(const TableDefinition& table);
ColumnNames NamesOfColumns(const Object& relation);
std::string_view NameOfColumn(const Object& relation, Oid column);

struct OwnTypes {
  Oid type = 0;
  Oid array = 0;
};

OwnTypes OwnTypesOf(const Object& object);

using ArrayNames = irs::containers::NodeHashMap<Oid, std::string>;

std::string ArrayTypeName(const CatalogVersion& version, const Object& element,
                          ArrayNames& known);
absl::InlinedVector<std::string_view, 4> ElementNamesOf(std::string_view array);

struct NamedType {
  const Object* object = nullptr;
  bool array = false;

  explicit operator bool() const noexcept { return object; }
};

Oid OidOf(const NamedType& type);
std::vector<Oid> ColumnsOfRow(const CatalogView& view,
                              const duckdb::LogicalType& type);
std::string DefaultConstraintName(const Header& header,
                                  const ColumnNames& names,
                                  const Constraint& constraint);

[[noreturn]] void ThrowHasThisName(const CatalogView& view,
                                   const Object& object);
void CheckNewNames(const CatalogView& view, const Object& object);
void CheckNewNames(const CatalogView& view, const Object& object, Oid schema);

}  // namespace sdb::catalog
