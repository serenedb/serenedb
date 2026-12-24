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

#include "catalog/statement/describe.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/kind.h"
#include "catalog/print.h"
#include "catalog/privileges.h"

namespace sdb::catalog {
namespace {

template<typename Parts>
const auto* PartWith(const Parts& parts, Oid oid) noexcept {
  const auto it =
    absl::c_find_if(parts, [&](const auto& part) { return part.oid == oid; });
  return it == parts.end() ? nullptr : &*it;
}

std::string DescribePart(const Lookup& names, const Object& object, Oid part) {
  if (const auto* table = object.If<TableDefinition>()) {
    if (const auto* column = PartWith(table->columns, part)) {
      return absl::StrCat("column ", column->name, " of ",
                          Describe(names, object));
    }
    if (const auto* constraint = PartWith(table->constraints, part)) {
      return absl::StrCat("constraint ", constraint->name, " on ",
                          Describe(names, object));
    }
    const auto key =
      absl::c_find_if(table->constraints, [&](const Constraint& constraint) {
        return constraint.index == part;
      });
    if (key != table->constraints.end()) {
      return absl::StrCat("index ", key->name);
    }
    return absl::StrCat("type ", object.header.name);
  }
  if (const auto* view = object.If<ViewDefinition>()) {
    const auto* column = PartWith(view->columns, part);
    return absl::StrCat(
      column ? absl::StrCat("column ", column->name, " of ") : "",
      Describe(names, object));
  }
  if (const auto* type = object.If<TypeDefinition>(); type && type->domain) {
    if (const auto* check = PartWith(type->domain->checks, part)) {
      return absl::StrCat("constraint ", check->name, " on ",
                          Describe(names, object));
    }
  }
  return Describe(names, object);
}

}  // namespace

std::string_view NounOf(const Object& object) noexcept {
  switch (object.header.kind) {
    case Kind::Function:
      return object.As<FunctionDefinition>().type ==
                 FunctionDefinition::Type::Procedure
               ? "procedure"
               : "function";
    case Kind::Server:
      return "server";
    case Kind::Role:
      return "role";
    case Kind::Job:
      return "job";
    case Kind::Trigger:
      return "trigger";
    case Kind::Secret:
      return "secret";
    case Kind::Setting:
      return "setting";
    case Kind::Membership:
      return "membership";
    case Kind::DefaultPrivileges:
      return "default privileges";
    case Kind::Origin:
      return "replication origin";
    default:
      return RightsOf(object.header.kind).noun;
  }
}

std::string Describe(const Lookup& names, const Object& object, Oid part) {
  if (part != 0) {
    return DescribePart(names, object, part);
  }
  const auto& view = names.View();
  const Printer printer{view, view.PlaceOf(object)};
  switch (object.header.kind) {
    case Kind::Function:
      return absl::StrCat("function ", printer.Signature(object));
    case Kind::Trigger:
      return absl::StrCat("trigger ", object.header.name, " on ",
                          Describe(names, view.Get(object.header.parent)));
    case Kind::Setting: {
      const auto& setting = object.As<SettingDefinition>();
      const auto& of = setting.role ? setting.role : setting.database;
      return absl::StrCat("settings of ", Describe(names, view.Get(of)));
    }
    case Kind::Membership: {
      const auto& membership = object.As<MembershipDefinition>();
      return absl::StrCat("membership of ",
                          Describe(names, view.Get(membership.member)), " in ",
                          Describe(names, view.Get(membership.role)));
    }
    case Kind::DefaultPrivileges: {
      const auto& privileges = object.As<DefaultPrivilegesDefinition>();
      const auto in =
        privileges.schema == 0
          ? std::string{}
          : absl::StrCat(" in ",
                         Describe(names, view.Get(privileges.schema)));
      return absl::StrCat("default privileges on new ",
                          RightsOf(privileges.objects).noun,
                          "s belonging to ",
                          Describe(names, view.Get(privileges.role)), in);
    }
    case Kind::WrapperGrants: {
      const auto wrapper = object.As<WrapperGrantsDefinition>().wrapper;
      return absl::StrCat("foreign-data wrapper ",
                          view.Get(wrapper).header.name);
    }
    default:
      return absl::StrCat(NounOf(object), " ",
                          IsSession(object.header.oid) ? printer.Name(object)
                                                       : names.NameFor(object));
  }
}

}  // namespace sdb::catalog
