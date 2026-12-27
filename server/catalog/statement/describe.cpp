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

#include "server/catalog/statement/describe.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/current_names.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/search_path.hpp"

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

std::string DescribeColumn(const Lookup& names, const Object& relation,
                           std::string_view column) {
  return absl::StrCat("column ", column, " of ", Describe(names, relation));
}

std::string DescribeGraphPart(const Lookup& names, const Object& object,
                              const PropertyGraphDefinition& graph, Oid part) {
  if (const auto* label = PartWith(graph.labels, part)) {
    return absl::StrCat("label ", label->name, " of ", Describe(names, object));
  }
  if (const auto* property = PartWith(graph.properties, part)) {
    return absl::StrCat("property ", property->name, " of ",
                        Describe(names, object));
  }
  const auto holds = [&](const GraphElementLabel& label) {
    return label.oid == part || PartWith(label.properties, part);
  };
  const auto element =
    absl::c_find_if(graph.elements, [&](const GraphElement& each) {
      return each.oid == part || absl::c_any_of(each.labels, holds);
    });
  SDB_ASSERT(element != graph.elements.end());
  const auto of_element =
    absl::StrCat(element->edge ? "edge " : "vertex ", element->alias, " of ",
                 Describe(names, object));
  const auto label = absl::c_find_if(element->labels, holds);
  if (label == element->labels.end()) {
    return of_element;
  }
  const auto of_label = absl::StrCat(
    "label ", PartWith(graph.labels, label->label)->name, " of ", of_element);
  const auto* property = PartWith(label->properties, part);
  return property
           ? absl::StrCat("property ",
                          PartWith(graph.properties, property->property)->name,
                          " of ", of_label)
           : of_label;
}

std::string DescribePart(const Lookup& names, const Object& object, Oid part) {
  if (const auto* graph = object.If<PropertyGraphDefinition>()) {
    return DescribeGraphPart(names, object, *graph, part);
  }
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
    const auto key = absl::c_find_if(
      table->constraints,
      [&](const Constraint& constraint) { return constraint.index == part; });
    if (key != table->constraints.end()) {
      return absl::StrCat(
        "index ", NameOfPart(names, object, NameSet::Relations, key->name));
    }
  } else if (const auto column = NameOfColumn(object, part); !column.empty()) {
    return DescribeColumn(names, object, column);
  }
  return absl::StrCat(
    "type ", NameOfPart(names, object, NameSet::Types, object.header.name));
}

}  // namespace

std::string Describe(const Lookup& names, const Object& object, Oid part) {
  if (part != 0) {
    return DescribePart(names, object, part);
  }
  const auto& view = names.View();
  switch (object.header.kind) {
    case Kind::Function:
    case Kind::ScalarFunction:
    case Kind::Aggregate:
    case Kind::WindowFunction:
    case Kind::TableFunction:
      return absl::StrCat("function ", SignatureOf(names, object));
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
          : absl::StrCat(" in ", Describe(names, view.Get(privileges.schema)));
      return absl::StrCat(
        "default privileges on new ",
        privileges.objects == Kind::Table ? "relation"
                                          : RightsOf(privileges.objects).noun,
        "s belonging to ", Describe(names, view.Get(privileges.role)), in);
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

std::string DescribeDependent(const Lookup& names, const Object& dependent) {
  return names.Sees(dependent) ? Describe(names, dependent) : OtherObjects(1);
}

std::string DescribeDefinition(const Lookup& names, const Object& dependent,
                               Oid part) {
  if (!names.Sees(dependent)) {
    return OtherObjects(1);
  }
  const auto kind = dependent.header.kind;
  const bool has_parts =
    kind == Kind::Table || kind == Kind::Type || kind == Kind::PropertyGraph;
  const auto described = Describe(names, dependent, has_parts ? part : 0);
  const auto* table = dependent.If<TableDefinition>();
  const auto* column = table ? ColumnOf(*table, part) : nullptr;
  return column && column->content == Column::Content::Default
           ? absl::StrCat("default value for ", described)
           : described;
}

std::string OtherObjects(size_t count) {
  return count == 1 ? std::string{"1 other object"}
                    : absl::StrCat(count, " other objects");
}

std::string TypeName(const Lookup& names, const duckdb::LogicalType& type) {
  if (type.id() == duckdb::LogicalTypeId::LIST && !type.IsNamed() &&
      type.HasParameters()) {
    return absl::StrCat(TypeName(names, duckdb::ListType::GetChildType(type)),
                        "[]");
  }
  const auto& view = names.View();
  if (!IsBuiltin(type.Oid())) {
    if (const auto& own = view.Holding(type.Oid())) {
      return NameOfPart(names, *own, NameSet::Types, own->header.name);
    }
  }
  return Printer{view, names.Scope().place}.SqlType(type);
}

std::string SignatureOf(const Lookup& names, const Object& function) {
  std::vector<std::string> types;
  if (const auto* own = function.If<FunctionDefinition>()) {
    for (const auto& parameter : own->parameters) {
      if (parameter.IsInput()) {
        types.push_back(parameter.type ? TypeName(names, *parameter.type)
                                       : "unknown");
      }
    }
  } else if (const auto* only = OnlySignature(function)) {
    for (size_t i = 0; i != only->GetPositionalParameterCount(); ++i) {
      types.push_back(TypeName(names, only->GetParameter(i).GetType()));
    }
  } else {
    return NameOf(names, function);
  }
  return absl::StrCat(NameOf(names, function), "(", absl::StrJoin(types, ","),
                      ")");
}

const duckdb::FunctionSignature* OnlySignature(const Object& builtin) {
  return irs::Resolve<BuiltinFunctionAxis>(
    builtin.header.kind, [&]<typename D> -> const duckdb::FunctionSignature* {
      const auto& overloads = builtin.As<D>().functions.functions;
      return overloads.size() == 1 ? &overloads.front()->GetSignature()
                                   : nullptr;
    });
}

}  // namespace sdb::catalog
