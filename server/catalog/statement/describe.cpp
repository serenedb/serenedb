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
#include <absl/strings/str_join.h>

#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/common/types.hpp>
#include <vector>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/kind.h"
#include "catalog/names.h"
#include "catalog/print.h"
#include "catalog/privileges.h"
#include "catalog/search_path.h"

namespace sdb::catalog {
namespace {

bool IsTemporary(const CatalogView& view, const Object& object) {
  const auto oid = object.header.oid;
  const auto place = view.PlaceOf(object);
  return IsSession(oid) && (place == 0 || place == oid);
}

std::string NameOf(const Lookup& names, const Object& object) {
  const auto& view = names.View();
  const auto& header = object.header;
  const auto home = names.Scope().place;
  if (IsTemporary(view, object) ||
      (header.kind == Kind::Schema && header.parent != home)) {
    return Printer{view, home}.Name(object);
  }
  switch (SetOf(header.kind)) {
    using enum NameSet;
    case Relations:
    case Types:
    case Functions:
    case Dictionaries:
    case Jobs:
      return names.NameFor(object);
    default:
      return header.name;
  }
}

std::string NameOfPart(const Lookup& names, const Object& object, NameSet set,
                       std::string_view name) {
  const auto& view = names.View();
  return IsTemporary(view, object)
           ? absl::StrCat(kTemporarySchema, ".",
                          duckdb::SQLIdentifier::ToString(name))
           : names.NameFor(view.SchemaOf(object), set, name);
}

std::string TypeName(const Lookup& names, const duckdb::LogicalType& type) {
  if (type.id() == duckdb::LogicalTypeId::LIST && !type.IsNamed() &&
      type.HasParameters()) {
    return absl::StrCat(
      TypeName(names, duckdb::ListType::GetChildType(type)), "[]");
  }
  const auto& view = names.View();
  if (!IsBuiltin(type.Oid())) {
    if (const auto& own = view.Holding(type.Oid())) {
      return NameOfPart(names, *own, NameSet::Types, own->header.name);
    }
  }
  return Printer{view, names.Scope().place}.SqlType(type);
}

std::string DescribeFunction(const Lookup& names, const Object& function) {
  std::vector<std::string> types;
  for (const auto& parameter :
       function.As<FunctionDefinition>().parameters) {
    if (parameter.IsInput()) {
      types.push_back(parameter.type ? TypeName(names, *parameter.type)
                                     : "unknown");
    }
  }
  return absl::StrCat("function ", NameOf(names, function), "(",
                      absl::StrJoin(types, ","), ")");
}

template<typename Parts>
const auto* PartWith(const Parts& parts, Oid oid) noexcept {
  const auto it =
    absl::c_find_if(parts, [&](const auto& part) { return part.oid == oid; });
  return it == parts.end() ? nullptr : &*it;
}

std::string DescribeColumn(const Lookup& names, const Object& relation,
                           std::string_view column) {
  return absl::StrCat("column ", column, " of ", Describe(names, relation));
}

std::string DescribePart(const Lookup& names, const Object& object, Oid part) {
  if (const auto* type = object.If<TypeDefinition>(); type && type->domain) {
    const auto& domain = *type->domain;
    const auto* check = PartWith(domain.checks, part);
    return absl::StrCat("constraint ",
                        check ? check->name : domain.not_null_name);
  }
  if (const auto* table = object.If<TableDefinition>()) {
    if (const auto* column = PartWith(table->columns, part)) {
      return DescribeColumn(names, object, column->name);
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
      return absl::StrCat(
        "index ", NameOfPart(names, object, NameSet::Relations, key->name));
    }
  } else if (const auto* view = object.If<ViewDefinition>()) {
    if (const auto* column = PartWith(view->columns, part)) {
      return DescribeColumn(names, object, column->name);
    }
  }
  return absl::StrCat(
    "type ", NameOfPart(names, object, NameSet::Types, object.header.name));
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
  switch (object.header.kind) {
    case Kind::Function:
      return DescribeFunction(names, object);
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
                          privileges.objects == Kind::Table
                            ? "relation"
                            : RightsOf(privileges.objects).noun,
                          "s belonging to ",
                          Describe(names, view.Get(privileges.role)), in);
    }
    case Kind::WrapperGrants: {
      const auto wrapper = object.As<WrapperGrantsDefinition>().wrapper;
      return absl::StrCat("foreign-data wrapper ",
                          view.Get(wrapper).header.name);
    }
    default:
      return absl::StrCat(NounOf(object), " ", NameOf(names, object));
  }
}

}  // namespace sdb::catalog
