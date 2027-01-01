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

#include "server/catalog/system/array_table.hpp"

using sdb::catalog::DefaultPrivilegesDefinition;
using sdb::catalog::Kind;
using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr Kind kDefaultPrivileges[] = {Kind::DefaultPrivileges};

constexpr SystemIndex kDefaultAclIndexes[] = {
  {kPgDefaultAclSql["oid"], SystemLookup::Object},
};

char DefaultAclType(Kind kind) {
  switch (kind) {
    case Kind::Sequence:
      return 'S';
    case Kind::Function:
      return 'f';
    case Kind::Type:
      return 'T';
    case Kind::Schema:
      return 'n';
    default:
      return 'r';
  }
}

template<auto Field>
constexpr auto kField = [](const Object& privileges) {
  return privileges.As<DefaultPrivilegesDefinition>().*Field;
};

class PgDefaultAcl final : public SystemTableScan<kPgDefaultAclSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Place,
    .kinds = kDefaultPrivileges,
    .indexes = kDefaultAclIndexes,
  }};

  static constexpr auto kDefaultAcl = Shape<kSql, const Object>(
    Col<"oid">(kOid),
    Col<"defaclrole">(kField<&DefaultPrivilegesDefinition::role>),
    Col<"defaclnamespace">(kField<&DefaultPrivilegesDefinition::schema>),
    Col<"defaclobjtype">([](const auto& privileges) {
      return DefaultAclType(
        privileges.template As<DefaultPrivilegesDefinition>().objects);
    }),
    Col<"defaclacl">(
      [](const auto& row) -> const auto& { return row.header.grants; }));

  void Row(const Object& object,
           const DefaultPrivilegesDefinition& privileges) {
    const auto& schema = View().Find(privileges.schema);
    if (privileges.schema == 0 || (schema && Sees(*schema))) {
      Emit<kDefaultAcl>(object);
    }
  }
};

}  // namespace

constinit const SystemTable gPgDefaultAcl = SystemTableOf<PgDefaultAcl>();

}  // namespace sdb::pg
