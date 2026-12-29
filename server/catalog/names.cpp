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

#include "server/catalog/names.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>

#include <magic_enum/magic_enum.hpp>
#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/search_path.hpp"

namespace sdb::catalog {
namespace {

std::string FrontOfFunctionName(std::string_view name) {
  std::string front{name};
  front.push_back(kEndOfFunctionName);
  return front;
}

void AppendOid(std::string& out, Oid oid) {
  char bytes[sizeof(Oid)];
  absl::big_endian::Store32(bytes, oid);
  out.append(bytes, sizeof(bytes));
}

void AppendField(std::string& out, std::string_view name) {
  absl::StrAppend(&out, name.size(), ":", name);
}

void AppendType(std::string& out, const duckdb::LogicalType& type) {
  if (const auto oid = type.Oid()) {
    absl::StrAppend(&out, "#", oid, ";");
    return;
  }
  absl::StrAppend(&out, static_cast<uint32_t>(type.id()));
  if (type.id() == duckdb::LogicalTypeId::ENUM) {
    AppendField(out, type.ToString());
  }
  duckdb::TypeVisitor::AnyChild(
    type, [&](std::string_view name, const duckdb::LogicalType& child) {
      AppendField(out, name);
      AppendType(out, child);
      return false;
    });
  out.push_back(';');
}

[[noreturn]] void ThrowNameTaken(const CatalogView& view, const Object& object,
                                 const ObjectName& name, Oid holder) {
  const auto& header = object.header;
  switch (name.key.set) {
    case NameSet::Relations:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_TABLE),
        ERR_MSG("relation \"", name.key.name, "\" already exists"));
    case NameSet::Types:
      if (IsRelation(header.kind)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
          ERR_MSG("type \"", name.key.name, "\" already exists"),
          ERR_HINT("A relation has an associated type of the same name, so you "
                   "must use a name that doesn't conflict with any existing "
                   "type."));
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
                      ERR_MSG("type \"", name.key.name, "\" already exists"));
    case NameSet::Functions:
      if (!view.Find(header.oid)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_FUNCTION),
                        ERR_MSG("function \"", header.name,
                                "\" already exists with same argument types"));
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_FUNCTION),
        ERR_MSG("function ", header.name, "(",
                Printer{view, view.PlaceOf(object)}.ArgumentTypes(object),
                ") already exists in schema \"",
                view.Get(header.parent).header.name, "\""));
    case NameSet::Triggers:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
        ERR_MSG("trigger \"", header.name, "\" for relation \"",
                view.Get(header.parent).header.name, "\" already exists"));
    case NameSet::Schemas:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_SCHEMA),
                      ERR_MSG("schema \"", header.name, "\" already exists"));
    default: {
      const auto kind = view.Get(holder).header.kind;
      THROW_SQL_ERROR(
        ERR_CODE(kind == Kind::Database ? ERRCODE_DUPLICATE_DATABASE
                                        : ERRCODE_DUPLICATE_OBJECT),
        ERR_MSG(NounOf(kind), " \"", header.name, "\" already exists"));
    }
  }
}

[[noreturn]] void ThrowReserved(Kind kind, std::string_view name,
                                std::string_view what) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_RESERVED_NAME),
    ERR_MSG("unacceptable ", NounOf(kind), " name \"", name, "\""),
    ERR_DETAIL("The prefix \"pg_\" is reserved for system ", what, "."));
}

void CheckReserved(const Header& header) {
  const std::string_view name = header.name;
  switch (header.kind) {
    case Kind::Schema:
      if (name.starts_with("pg_")) {
        ThrowReserved(header.kind, name, "schemas");
      }
      if (Builtins::Get().Find(NameSet::Schemas, name)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_SCHEMA),
                        ERR_MSG("schema \"", name, "\" already exists"));
      }
      return;
    case Kind::Tablespace:
      if (name.starts_with("pg_")) {
        ThrowReserved(header.kind, name, "tablespaces");
      }
      return;
    case Kind::Database:
    case Kind::Server:
      if (name == kTemporarySchema) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_RESERVED_NAME),
          ERR_MSG("unacceptable ", NounOf(header.kind), " name \"", name, "\""),
          ERR_DETAIL("\"", name,
                     "\" stands for the temporary objects of a session."));
      }
      return;
    case Kind::Role:
      if (name == kPublicSchema || name == "none") {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
                        ERR_MSG("role name \"", name, "\" is reserved"));
      }
      if (name.starts_with("pg_")) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_RESERVED_NAME),
          ERR_MSG("role name \"", name, "\" is reserved"),
          ERR_DETAIL("Role names starting with \"pg_\" are reserved."));
      }
      return;
    default:
      return;
  }
}

}  // namespace

NameSet SetOf(Kind kind) noexcept {
  switch (kind) {
    case Kind::Table:
    case Kind::View:
    case Kind::Sequence:
    case Kind::Index:
    case Kind::SystemTable:
    case Kind::PropertyGraph:
      return NameSet::Relations;
    case Kind::Type:
      return NameSet::Types;
    case Kind::Function:
    case Kind::ScalarFunction:
    case Kind::Aggregate:
    case Kind::WindowFunction:
    case Kind::TableFunction:
      return NameSet::Functions;
    case Kind::Dictionary:
      return NameSet::Dictionaries;
    case Kind::Job:
      return NameSet::Jobs;
    case Kind::Trigger:
      return NameSet::Triggers;
    case Kind::Schema:
      return NameSet::Schemas;
    case Kind::Subscription:
      return NameSet::Subscriptions;
    case Kind::Database:
    case Kind::Server:
      return NameSet::Places;
    case Kind::Role:
      return NameSet::Roles;
    case Kind::Tablespace:
      return NameSet::Tablespaces;
    case Kind::Secret:
      return NameSet::Secrets;
    case Kind::Origin:
      return NameSet::Origins;
    case Kind::Membership:
      return NameSet::Memberships;
    case Kind::Setting:
      return NameSet::Settings;
    case Kind::DefaultPrivileges:
      return NameSet::DefaultPrivileges;
    case Kind::WrapperGrants:
      return NameSet::WrapperGrants;
    case Kind::Collation:
      return NameSet::Collations;
    case Kind::CopyFormat:
      return NameSet::CopyFormats;
    case Kind::PragmaFunction:
      return NameSet::Pragmas;
    case Kind::GraphFunction:
      return NameSet::GraphFunctions;
    case Kind::CoordinateSystem:
      return NameSet::CoordinateSystems;
    case Kind::SecretType:
    case Kind::SecretProvider:
      return NameSet::SecretTypes;
    case Kind::Wrapper:
      return NameSet::Wrappers;
    case Kind::Language:
      return NameSet::Languages;
    case Kind::AccessMethod:
      return NameSet::AccessMethods;
    case Kind::None:
      break;
  }
  SDB_ASSERT(false);
  return NameSet::Relations;
}

bool IsComposite(const Object& object) noexcept {
  const auto* type = object.If<TypeDefinition>();
  return type && !IsBuiltin(object.header.oid) && !type->domain &&
         !type->type.IsNamed() && duckdb::StructType::IsStruct(type->type);
}

bool HasBaseType(const Object& object) noexcept {
  const auto* type = object.If<TypeDefinition>();
  return type && !IsBuiltin(object.header.oid) &&
         (type->domain || type->type.IsNamed() ||
          (type->type.id() != duckdb::LogicalTypeId::ENUM &&
           !IsComposite(object)));
}

std::string_view NounOf(Kind kind) noexcept {
  switch (kind) {
    case Kind::Server:
      return "server";
    case Kind::Role:
      return "role";
    case Kind::Membership:
      return "membership";
    case Kind::Setting:
      return "setting";
    case Kind::DefaultPrivileges:
      return "default privileges";
    case Kind::Secret:
      return "secret";
    case Kind::Origin:
      return "replication origin";
    case Kind::Job:
      return "job";
    case Kind::Trigger:
      return "trigger";
    case Kind::PragmaFunction:
      return "pragma";
    case Kind::GraphFunction:
      return "graph function";
    case Kind::CopyFormat:
      return "COPY format";
    case Kind::Collation:
      return "collation";
    case Kind::CoordinateSystem:
      return "coordinate system";
    case Kind::SecretType:
      return "secret type";
    case Kind::SecretProvider:
      return "secret provider";
    case Kind::Language:
      return "language";
    case Kind::AccessMethod:
      return "access method";
    case Kind::SystemTable:
      return "table";
    default:
      return RightsOf(kind).noun;
  }
}

std::string_view NounOf(NameSet set) noexcept {
  if (set == NameSet::Relations) {
    return "relation";
  }
  for (const auto kind : magic_enum::enum_values<Kind>()) {
    if (kind != Kind::None && SetOf(kind) == set) {
      return NounOf(kind);
    }
  }
  SDB_ASSERT(false);
  return "object";
}

std::string_view NounOf(const Object& object) noexcept {
  const auto* function = object.If<FunctionDefinition>();
  return function && function->type == FunctionDefinition::Type::Procedure
           ? "procedure"
           : NounOf(object.header.kind);
}

std::string NotSupportedFor(Kind relation) {
  const auto relations = [&] -> std::string_view {
    switch (relation) {
      case Kind::Index:
        return "indexes";
      case Kind::View:
        return "views";
      case Kind::Sequence:
        return "sequences";
      case Kind::PropertyGraph:
        return "property graphs";
      case Kind::Type:
        return "composite types";
      default:
        return "tables";
    }
  }();
  return absl::StrCat("This operation is not supported for ", relations, ".");
}

void ThrowCannotOpen(std::string_view relation, Kind kind) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                  ERR_MSG("cannot open relation \"", relation, "\""),
                  ERR_DETAIL(NotSupportedFor(kind)));
}

int MissingCodeOf(NameSet set) noexcept {
  switch (set) {
    case NameSet::Relations:
      return ERRCODE_UNDEFINED_TABLE;
    case NameSet::Functions:
      return ERRCODE_UNDEFINED_FUNCTION;
    case NameSet::Schemas:
      return ERRCODE_UNDEFINED_SCHEMA;
    case NameSet::Places:
      return ERRCODE_UNDEFINED_DATABASE;
    default:
      return ERRCODE_UNDEFINED_OBJECT;
  }
}

std::string FunctionName(std::string_view name,
                         std::span<const Parameter> parameters) {
  const duckdb::LogicalType untyped{duckdb::LogicalTypeId::UNKNOWN};
  auto key = FrontOfFunctionName(name);
  for (const auto& parameter : parameters) {
    if (parameter.IsInput()) {
      AppendType(key, parameter.type ? *parameter.type : untyped);
    }
  }
  return key;
}

std::string FunctionName(std::string_view name,
                         std::span<const duckdb::LogicalType> types) {
  auto key = FrontOfFunctionName(name);
  for (const auto& type : types) {
    AppendType(key, type);
  }
  return key;
}

std::string FrontOfMembershipName(Oid role) {
  std::string name;
  AppendOid(name, role);
  return name;
}

std::string MembershipName(Oid role, Oid member, Oid grantor) {
  auto name = FrontOfMembershipName(role);
  AppendOid(name, member);
  AppendOid(name, grantor);
  return name;
}

std::string SettingName(Oid role) {
  std::string name;
  AppendOid(name, role);
  return name;
}

std::string DefaultPrivilegesName(Oid role, Oid schema, Kind objects) {
  std::string name;
  AppendOid(name, role);
  AppendOid(name, schema);
  name.push_back(static_cast<char>(objects));
  return name;
}

std::string WrapperGrantsName(Oid wrapper) {
  std::string name;
  AppendOid(name, wrapper);
  return name;
}

ColumnNames NamesOfColumns(const TableDefinition& table) {
  ColumnNames names;
  names.reserve(table.columns.size());
  for (const auto& column : table.columns) {
    names.emplace(column.oid, column.name);
  }
  return names;
}

ColumnNames NamesOfColumns(const Object& relation) {
  ColumnNames names;
  ForEachColumn(relation, [&](const auto& column) {
    names.emplace(column.oid, column.name);
  });
  return names;
}

std::string_view NameOfColumn(const Object& relation, Oid column) {
  std::string_view name;
  ForEachColumn(relation, [&](const auto& each) {
    if (each.oid == column) {
      name = each.name;
    }
  });
  return name;
}

OwnTypes OwnTypesOf(const Object& object) {
  if (const auto* table = object.If<TableDefinition>()) {
    return {table->row_type, table->array_type};
  }
  if (const auto* view = object.If<ViewDefinition>()) {
    return {view->row_type, view->array_type};
  }
  const auto* type = object.If<TypeDefinition>();
  return type ? OwnTypes{object.header.oid, type->array_type} : OwnTypes{};
}

absl::InlinedVector<std::string_view, 4> ElementNamesOf(
  std::string_view array) {
  absl::InlinedVector<std::string_view, 4> names;
  while (absl::ConsumePrefix(&array, "_")) {
    names.push_back(array);
    const auto end = array.find_last_not_of("0123456789");
    if (end != std::string_view::npos && end + 1 != array.size() &&
        array[end] == '_') {
      names.push_back(array.substr(0, end));
    }
  }
  return names;
}

std::string ArrayTypeName(const CatalogVersion& version, const Object& element,
                          ArrayNames& known) {
  const auto schema = version.SchemaOf(element);
  const auto find = [&](std::string_view name) {
    return version.Find(NameView{schema, NameSet::Types, name});
  };
  const auto name_of = [&](this const auto& self, std::string_view name,
                           Oid type) -> std::string {
    auto front = absl::StrCat("_", name);
    while (find(front) > type) {
      front.insert(front.begin(), '_');
    }
    const auto is_array_of = [&](std::string_view array,
                                 std::string_view other) {
      const auto oid = find(other);
      if (oid == 0 || oid >= type) {
        return false;
      }
      auto it = known.find(oid);
      if (it == known.end()) {
        it = known.emplace(oid, self(other, oid)).first;
      }
      return it->second == array;
    };
    const auto is_taken = [&](std::string_view array) {
      return find(array) != 0 ||
             absl::c_any_of(ElementNamesOf(array), [&](std::string_view other) {
               return is_array_of(array, other);
             });
    };
    auto array = front;
    for (size_t number = 1; is_taken(array); ++number) {
      array = absl::StrCat(front, "_", number);
    }
    return array;
  };
  return name_of(element.header.name, OwnTypesOf(element).type);
}

Oid OidOf(const NamedType& type) {
  const auto own = OwnTypesOf(*type.object);
  return type.array ? own.array : own.type;
}

std::vector<Oid> ColumnsOfRow(const CatalogView& view,
                              const duckdb::LogicalType& type) {
  std::vector<Oid> columns;
  if (type.id() != duckdb::LogicalTypeId::STRUCT || IsBuiltin(type.BaseOid())) {
    return columns;
  }
  const auto& relation = view.Holding(type.BaseOid());
  if (!relation) {
    return columns;
  }
  const auto& fields = duckdb::StructType::GetChildTypes(type);
  bool is_of_now = true;
  ForEachColumn(*relation, [&](const auto& column) {
    const auto at = columns.size();
    is_of_now &= at < fields.size() && fields[at].first == column.name &&
                 fields[at].second == column.type;
    columns.push_back(column.oid);
  });
  if (!is_of_now || columns.size() != fields.size()) {
    columns.clear();
  }
  return columns;
}

std::string DefaultConstraintName(const Header& header,
                                  const ColumnNames& names,
                                  const Constraint& constraint) {
  const auto columns = [&] {
    return absl::StrJoin(
      constraint.columns, "_",
      [&](std::string* out, Oid column) { out->append(names.at(column)); });
  };
  switch (constraint.type) {
    using enum Constraint::Type;
    case NotNull:
      return absl::StrCat(header.name, "_", columns(), "_not_null");
    case Primary:
      return absl::StrCat(header.name, "_pkey");
    case Unique:
      return absl::StrCat(header.name, "_", columns(), "_key");
    case Foreign:
      return absl::StrCat(header.name, "_", columns(), "_fkey");
    case Check: {
      auto only = names.end();
      for (const auto used : UsesOf(*constraint.check)) {
        if (const auto it = names.find(used); it != names.end()) {
          if (only != names.end()) {
            return absl::StrCat(header.name, "_check");
          }
          only = it;
        }
      }
      return only == names.end()
               ? absl::StrCat(header.name, "_check")
               : absl::StrCat(header.name, "_", only->second, "_check");
    }
  }
}

std::vector<ObjectName> NamesOf(const Object& object, Oid schema) {
  const auto& header = object.header;
  const auto set = SetOf(header.kind);
  std::vector<ObjectName> names;
  const auto add = [&](Oid scope, NameSet in, std::string name, Oid oid) {
    names.emplace_back(NameKey{scope, in, std::move(name)}, oid);
  };
  switch (header.kind) {
    case Kind::Membership: {
      const auto& definition = object.As<MembershipDefinition>();
      add(
        0, set,
        MembershipName(definition.role, definition.member, definition.grantor),
        header.oid);
      break;
    }
    case Kind::Setting: {
      const auto& definition = object.As<SettingDefinition>();
      add(definition.database, set, SettingName(definition.role), header.oid);
      break;
    }
    case Kind::DefaultPrivileges: {
      const auto& definition = object.As<DefaultPrivilegesDefinition>();
      add(header.parent, set,
          DefaultPrivilegesName(definition.role, definition.schema,
                                definition.objects),
          header.oid);
      break;
    }
    case Kind::WrapperGrants:
      add(0, set,
          WrapperGrantsName(object.As<WrapperGrantsDefinition>().wrapper),
          header.oid);
      break;
    case Kind::Function:
      add(header.parent, set,
          FunctionName(header.name, object.As<FunctionDefinition>().parameters),
          header.oid);
      break;
    case Kind::ScalarFunction:
    case Kind::Aggregate:
    case Kind::WindowFunction:
    case Kind::TableFunction: {
      auto name = FrontOfFunctionName(header.name);
      name.push_back(static_cast<char>(header.kind));
      add(header.parent, set, std::move(name), header.oid);
      break;
    }
    case Kind::Index:
      add(schema, set, header.name, header.oid);
      break;
    case Kind::Table: {
      const auto& definition = object.As<TableDefinition>();
      add(header.parent, set, header.name, header.oid);
      if (definition.row_type) {
        add(header.parent, NameSet::Types, header.name, definition.row_type);
      }
      for (const auto& constraint : definition.constraints) {
        if (constraint.IsKey() && constraint.index) {
          add(header.parent, set, constraint.name, constraint.index);
        }
      }
      break;
    }
    case Kind::View: {
      add(header.parent, set, header.name, header.oid);
      if (const auto row_type = object.As<ViewDefinition>().row_type) {
        add(header.parent, NameSet::Types, header.name, row_type);
      }
      break;
    }
    case Kind::Type:
      add(header.parent, set, header.name, header.oid);
      if (IsComposite(object)) {
        add(header.parent, NameSet::Relations, header.name, header.oid);
      }
      break;
    default:
      add(header.parent, set, header.name, header.oid);
      break;
  }
  return names;
}

void ThrowHasThisName(const CatalogView& view, const Object& object) {
  const auto names = NamesOf(object, view.SchemaOf(object));
  ThrowNameTaken(view, object, names.front(), object.header.oid);
}

void CheckNewNames(const CatalogView& view, const Object& object) {
  CheckNewNames(view, object, view.SchemaOf(object));
}

void CheckNewNames(const CatalogView& view, const Object& object, Oid schema) {
  const auto& header = object.header;
  const auto& before = view.Find(header.oid);
  if (!before || before->header.name != header.name) {
    CheckReserved(header);
  }
  const auto& version = view.VersionOf(header.oid);
  const auto names = NamesOf(object, schema);
  const NameView own = names.front().key;
  for (const auto& name : names) {
    const NameView key = name.key;
    const auto holder = version.Find(key);
    if ((holder != 0 && holder != name.oid) ||
        (&name != &names.front() && key == own)) {
      ThrowNameTaken(view, object, name, holder);
    }
  }
}

}  // namespace sdb::catalog
