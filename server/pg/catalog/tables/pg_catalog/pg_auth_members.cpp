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

#include "pg/catalog/tables/tables.h"

using sdb::catalog::MembershipDefinition;
using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr catalog::Kind kMemberships[] = {catalog::Kind::Membership};

constexpr SystemIndex kMemberIndexes[] = {
  {kPgAuthMembersSql["oid"], SystemLookup::Object},
  {kPgAuthMembersSql["member"], SystemLookup::Dependents},
};

template<auto Field>
constexpr auto kField = [](const Object& membership) {
  return membership.As<MembershipDefinition>().*Field;
};

class PgAuthMembers final : public SystemTableScan<kPgAuthMembersSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Instance,
    .kinds = kMemberships,
    .builtin = true,
  }};

  static constexpr auto kMember = Shape<kSql, const Object>(
    Col<"oid">(kOid), Col<"roleid">(kField<&MembershipDefinition::role>),
    Col<"member">(kField<&MembershipDefinition::member>),
    Col<"grantor">(kField<&MembershipDefinition::grantor>),
    Col<"admin_option">(kField<&MembershipDefinition::admin_option>),
    Col<"inherit_option">(kField<&MembershipDefinition::inherit_option>),
    Col<"set_option">(kField<&MembershipDefinition::set_option>));

  void Row(const Object& object, const MembershipDefinition&) {
    Emit<kMember>(object);
  }
};

}  // namespace

constinit const SystemTable gPgAuthMembers = SystemTableOf<PgAuthMembers>();

}  // namespace sdb::pg
