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

#include "pg/catalog/utils/acl.h"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_split.h>

#include <array>
#include <iresearch/common/vector/vector_iterator.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/common/vector_operations/variadic_executor.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/builtin.h"
#include "catalog/names.h"
#include "catalog/privileges.h"
#include "catalog/relation.h"
#include "catalog/rights.h"
#include "pg/catalog/engine/builtin_functions.h"
#include "pg/catalog/functions/functions.h"
#include "pg/catalog/functions/pg_catalog/regproc.h"
#include "pg/catalog/oids.h"
#include "pg/catalog/utils/columns.h"
#include "pg/catalog/utils/comments.h"
#include "pg/catalog/utils/lookup.h"

using irs::pg::ACLITEM;
using irs::pg::OID;
using irs::pg::RegKind;
using sdb::catalog::AclMode;
using sdb::catalog::Grant;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr bool Any(AclMode modes) noexcept {
  return modes != AclMode::NoRights;
}

struct DefaultAcl {
  char objtype;
  AclMode world;
  AclMode owner;
};

#include "pg/catalog/generated/acl_defaults.gen.inc"

const DefaultAcl* FindDefaultAcl(std::string_view type) {
  const auto it = absl::c_find_if(kDefaultAcls, [&](const DefaultAcl& acl) {
    return !type.empty() && type[0] == acl.objtype;
  });
  return it == std::end(kDefaultAcls) ? nullptr : &*it;
}

std::unique_ptr<duckdb::FunctionData> AclDefaultBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto objtype = input.TryGetConstant(0);
  if (!objtype || (!objtype->IsNull() &&
                   !FindDefaultAcl(duckdb::StringValue::Get(*objtype)))) {
    input.GetBoundFunction().SetFallible();
  }
  return nullptr;
}

void WriteAclTexts(
  duckdb::VectorWriter<duckdb::VectorListType<duckdb::string_t>>& writer,
  std::span<const Grant> grants, const catalog::CatalogView& view,
  std::string& text) {
  auto grant = grants.begin();
  for (auto& child : writer.WriteList(grants.size())) {
    text.clear();
    AppendAcl(text, *grant++, view);
    child.WriteValue(duckdb::string_t{text});
  }
}

void AclDefaultFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                        duckdb::Vector& result) {
  const auto& view = state.GetContext().View();
  const auto count = args.size();
  const auto objtypes = args.data[0].Values<duckdb::string_t>();
  const auto owners = args.data[1].Values<int64_t>();
  auto writer =
    duckdb::FlatVector::Writer<duckdb::VectorListType<duckdb::string_t>>(result,
                                                                         count);
  std::string text;
  for (duckdb::idx_t row = 0; row < count; ++row) {
    const auto objtype = objtypes[row];
    const auto owner = owners[row];
    if (!objtype.IsValid() || !owner.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto type = objtype.GetValue().AsView();
    const auto* rights = FindDefaultAcl(type);
    if (!rights) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("unrecognized object type abbreviation: ", type));
    }
    const auto role = static_cast<Oid>(owner.GetValue());
    absl::InlinedVector<Grant, 2> grants;
    if (Any(rights->world)) {
      grants.emplace_back(catalog::kPublic, role, rights->world);
    }
    if (Any(rights->owner)) {
      grants.emplace_back(role, role, rights->owner);
    }
    WriteAclTexts(writer, grants, view, text);
  }
}

struct ExplodedAcl {
  int64_t grantor;
  int64_t grantee;
  std::string_view privilege;
  bool grantable;
};

void ExplodeAcl(const catalog::CatalogView& view, std::string_view text,
                std::vector<ExplodedAcl>& rows) {
  Grant grant;
  if (auto error = ParseAcl(text, view, true, grant)) {
    THROW_SQL_ERROR_FROM_DATA(std::move(*error));
  }
  for (const auto& privilege : catalog::kAclPrivileges) {
    if (Any(grant.rights & privilege.mode)) {
      rows.emplace_back(ExplodedAcl{
        .grantor = grant.grantor,
        .grantee = grant.role,
        .privilege = privilege.keyword,
        .grantable = Any(grant.options & privilege.mode),
      });
    }
  }
}

std::unique_ptr<duckdb::FunctionData> AclExplodeBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  names = {"grantor", "grantee", "privilege_type", "is_grantable"};
  types = {OID(), OID(), duckdb::LogicalType::VARCHAR,
           duckdb::LogicalType::BOOLEAN};
  return std::make_unique<duckdb::TableFunctionData>();
}

void LoadAcls(duckdb::ClientContext& context, duckdb::DataChunk& input,
              std::vector<ExplodedAcl>& rows) {
  const auto& view = context.View();
  const auto lists =
    input.data[0].Values<duckdb::VectorListType<duckdb::string_t>>();
  for (duckdb::idx_t row = 0; row < input.size(); ++row) {
    const auto list = lists[row];
    if (!list.IsValid()) {
      continue;
    }
    for (const auto item : list.GetChildValues()) {
      if (!item.IsValid()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG("ACL arrays must not contain null values"));
      }
      ExplodeAcl(view, item.GetValue().AsView(), rows);
    }
  }
}

void WriteAcls(std::span<const ExplodedAcl> rows, duckdb::DataChunk& output) {
  const auto count = rows.size();
  auto grantors = duckdb::FlatVector::Writer<int64_t>(output.data[0], count);
  auto grantees = duckdb::FlatVector::Writer<int64_t>(output.data[1], count);
  auto privileges =
    duckdb::FlatVector::Writer<duckdb::string_t>(output.data[2], count);
  auto grantables = duckdb::FlatVector::Writer<bool>(output.data[3], count);
  for (const auto& row : rows) {
    grantors.WriteValue(row.grantor);
    grantees.WriteValue(row.grantee);
    privileges.WriteValue(duckdb::string_t{
      row.privilege.data(), static_cast<uint32_t>(row.privilege.size())});
    grantables.WriteValue(row.grantable);
  }
}

AclMode ModeOf(std::string_view keyword, AclMode allowed) {
  const auto written = keyword;
  if (absl::EqualsIgnoreCase(keyword, "TEMP")) {
    keyword = "TEMPORARY";
  }
  const auto it = absl::c_find_if(
    catalog::kAclPrivileges, [&](const catalog::AclPrivilege& privilege) {
      return absl::EqualsIgnoreCase(privilege.keyword, keyword);
    });
  if (it == std::end(catalog::kAclPrivileges) || !Any(it->mode & allowed)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("unrecognized privilege type: \"", written, "\""));
  }
  return it->mode;
}

struct Requested {
  AclMode rights = AclMode::NoRights;
  AclMode options = AclMode::NoRights;
};

Requested ParsePrivileges(std::string_view text, AclMode allowed) {
  constexpr std::string_view kGrantOption = " WITH GRANT OPTION";
  Requested requested;
  for (const std::string_view token : absl::StrSplit(text, ',')) {
    const auto chunk = absl::StripAsciiWhitespace(token);
    if (absl::EndsWithIgnoreCase(chunk, kGrantOption)) {
      requested.options |=
        ModeOf(chunk.substr(0, chunk.size() - kGrantOption.size()), allowed);
    } else {
      requested.rights |= ModeOf(chunk, allowed);
    }
  }
  return requested;
}

void MakeAclItemFunction(duckdb::DataChunk& args,
                         duckdb::ExpressionState& state,
                         duckdb::Vector& result) {
  const auto& view = state.GetContext().View();
  std::string text;
  duckdb::VariadicExecutor::Execute<duckdb::string_t, int64_t, int64_t,
                                    duckdb::string_t, bool>(
    args, result,
    [&](int64_t grantee, int64_t grantor, duckdb::string_t privileges,
        bool grant_option) {
      auto rights = AclMode::NoRights;
      for (const std::string_view token :
           absl::StrSplit(privileges.AsView(), ',')) {
        rights |=
          ModeOf(absl::StripAsciiWhitespace(token), catalog::kGrantable);
      }
      text.clear();
      AppendAcl(text,
                {.role = static_cast<Oid>(grantee),
                 .grantor = static_cast<Oid>(grantor),
                 .rights = rights,
                 .options = grant_option ? rights : AclMode::NoRights},
                view);
      return duckdb::StringVector::AddString(result, text);
    });
}

struct Target {
  const Object* object = nullptr;
  AclMode everyone = AclMode::NoRights;
  AclMode needs = AclMode::NoRights;
  std::optional<Oid> column;
  bool of_columns = false;
};

bool Holds(const catalog::CatalogView& view, const catalog::RoleAccess& role,
           const Target& target, const Requested& requested) {
  if (!target.object) {
    return Any(target.everyone & requested.rights) ||
           role.MemberOf(catalog::kBootstrapRole);
  }
  const auto& object = *target.object;
  if (Any(target.needs)) {
    return static_cast<bool>(Check(view, role, object, target.needs));
  }
  const auto holds = [&](AclMode modes) {
    if (!target.of_columns) {
      return static_cast<bool>(Check(view, role, object, modes));
    }
    const auto columns =
      target.column ? std::span{&*target.column, 1} : std::span<const Oid>{};
    return static_cast<bool>(Check(view, role, object, columns, modes));
  };
  if (Any(requested.rights) && holds(requested.rights | AclMode::Any)) {
    return true;
  }
  if (!Any(requested.options)) {
    return false;
  }
  return catalog::IsBuiltinFunction(object.header.kind)
           ? static_cast<bool>(Check(view, role, object, AclMode::Own))
           : holds(requested.options | AclMode::GrantOption | AclMode::Any);
}

using Given = std::variant<std::string_view, uint64_t>;
using Column = std::variant<std::string_view, int16_t>;

struct RelationTarget {
  Relation relation;
  const Object* server = nullptr;
};

std::optional<RelationTarget> FindRelation(const Session& session,
                                           const Given& given) {
  if (const auto* oid = std::get_if<uint64_t>(&given)) {
    const auto relation = FindRelation(session, *oid);
    return relation ? std::optional{RelationTarget{.relation = relation}}
                    : std::nullopt;
  }
  const auto name =
    duckdb::QualifiedName::Parse(std::get<std::string_view>(given));
  const auto found = session.lookup.GetRelation({.name = name});
  const auto of_server = [&](Oid server) {
    return RelationTarget{.server = &session.View().Get(server)};
  };
  return std::visit(
    absl::Overload{
      [&](const catalog::LocalRelation& local) {
        const auto& object = *local.object;
        return local.directory
                 ? of_server(local.version->PlaceOf(object))
                 : RelationTarget{
                     .relation = {.object = &object,
                                  .key = KeyOfIndex(object, local.part)}};
      },
      [&](const catalog::SystemRelation& system) {
        return RelationTarget{.relation = {.object = system.object}};
      },
      [&](const catalog::RemoteRelation& remote) {
        return of_server(remote.server->header.oid);
      },
    },
    found);
}

bool OwnerOnly(const Relation& relation) {
  const auto kind = relation.object->header.kind;
  return relation.key || kind == Kind::Index || kind == Kind::Type;
}

std::string_view NameOf(const Relation& relation) {
  return relation.key ? relation.key->name : relation.object->header.name;
}

Target OfRelation(const RelationTarget& found) {
  if (found.server) {
    return {.object = found.server, .needs = AclMode::Usage};
  }
  return {
    .object = found.relation.object,
    .needs = OwnerOnly(found.relation) ? AclMode::Own : AclMode::NoRights,
  };
}

std::optional<Target> OfTable(const Session& session, const Given& given,
                              const Column*) {
  const auto found = FindRelation(session, given);
  return found ? std::optional{OfRelation(*found)} : std::nullopt;
}

std::optional<Target> OfAnyColumn(const Session& session, const Given& given,
                                  const Column*) {
  const auto found = FindRelation(session, given);
  if (!found) {
    return std::nullopt;
  }
  auto target = OfRelation(*found);
  target.of_columns = target.object->header.kind != Kind::Sequence;
  return target;
}

template<typename Columns, typename Name>
std::optional<size_t> PositionOf(const Columns& columns, const Column& asked,
                                 const Name& name_of) {
  if (const auto* number = std::get_if<int16_t>(&asked)) {
    return *number >= 1 && static_cast<size_t>(*number) <= columns.size()
             ? std::optional<size_t>{*number - 1}
             : std::nullopt;
  }
  const auto it = absl::c_find_if(columns, [&](const auto& column) {
    return name_of(column) == std::get<std::string_view>(asked);
  });
  return it == columns.end() ? std::nullopt
                             : std::optional<size_t>{it - columns.begin()};
}

std::optional<Target> OfColumn(const Session& session, const Given& given,
                               const Column* asked) {
  const auto found = FindRelation(session, given);
  if (!found) {
    return std::nullopt;
  }
  auto target = OfRelation(*found);
  if (found->server) {
    return target;
  }
  const auto& relation = found->relation;
  const auto& object = *relation.object;
  const auto pick = [&](const auto& columns) {
    const auto position =
      PositionOf(columns, *asked,
                 [](const auto& column) -> std::string_view {
                   return column.name;
                 });
    if (position) {
      target.of_columns = true;
      target.column = columns[*position].oid;
    }
    return static_cast<bool>(position);
  };
  const bool exists = [&] {
    if (!OwnerOnly(relation)) {
      if (const auto* table = object.If<catalog::TableDefinition>()) {
        return pick(table->columns);
      }
      if (const auto* system = object.If<catalog::SystemTableDefinition>()) {
        return pick(system->columns);
      }
      if (object.header.kind == Kind::View) {
        return pick(ViewColumns(*session.context, object));
      }
    }
    return static_cast<bool>(
      PositionOf(AttributesOf(*session.context, session.View(), relation),
                 *asked, [](const Attribute& attribute) -> std::string_view {
                   return attribute.name;
                 }));
  }();
  if (exists) {
    return target;
  }
  if (const auto* name = std::get_if<std::string_view>(asked)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("column \"", *name, "\" of relation \"",
                            NameOf(relation), "\" does not exist"));
  }
  return std::nullopt;
}

std::optional<Target> OfSequence(const Session& session, const Given& given,
                                 const Column*) {
  const auto found = FindRelation(session, given);
  if (!found) {
    return std::nullopt;
  }
  if (!found->server &&
      found->relation.object->header.kind != Kind::Sequence) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("\"", NameOf(found->relation), "\" is not a sequence"));
  }
  return OfRelation(*found);
}

struct KindName {
  std::string_view noun;
  int code = ERRCODE_UNDEFINED_OBJECT;
};

constexpr KindName NameOf(Kind kind) {
  switch (kind) {
    case Kind::Schema:
      return {"schema", ERRCODE_UNDEFINED_SCHEMA};
    case Kind::Database:
      return {"database", ERRCODE_UNDEFINED_DATABASE};
    case Kind::Server:
      return {"server"};
    case Kind::Language:
      return {"language"};
    default:
      return {catalog::RightsOf(kind).noun};
  }
}

const Object* FindObject(const Session& session, Kind kind,
                         const Given& given) {
  if (const auto* oid = std::get_if<uint64_t>(&given)) {
    return FindShown(session, *oid, kind);
  }
  const auto text = std::get<std::string_view>(given);
  const duckdb::QualifiedName name{duckdb::Identifier{text}};
  const auto* found =
    session.lookup.Find(catalog::SetOf(kind), {.name = name});
  if (found && found->header.kind == kind) {
    return found->header.oid == 0 ? &session.View().Get(found->header.parent)
                                  : found;
  }
  const auto missing = NameOf(kind);
  THROW_SQL_ERROR(
    ERR_CODE(missing.code),
    ERR_MSG(missing.noun, " \"", text, "\" does not exist"));
}

template<Kind K>
std::optional<Target> OfObject(const Session& session, const Given& given,
                               const Column*) {
  const auto* object = FindObject(session, K, given);
  if (!object) {
    return std::nullopt;
  }
  return Target{
    .object = object,
    .needs = object->header.kind == K ? AclMode::NoRights : AclMode::Usage,
  };
}

std::optional<Target> OfLanguage(const Session& session, const Given& given,
                                 const Column*) {
  return FindObject(session, Kind::Language, given)
           ? std::optional{Target{.everyone = AclMode::Usage}}
           : std::nullopt;
}

uint64_t OidOf(const Session& session, RegKind kind, const Given& given) {
  const auto* oid = std::get_if<uint64_t>(&given);
  return oid ? *oid
             : *RegIn(session, kind, std::get<std::string_view>(given),
                      nullptr);
}

std::optional<Target> OfFunction(const Session& session, const Given& given,
                                 const Column*) {
  const auto oid = OidOf(session, RegKind::Procedure, given);
  if (const auto* builtin = BuiltinFunctions::Get().Find(oid)) {
    return Target{.object = builtin->object, .everyone = AclMode::Execute};
  }
  const auto* function = FindShown(session, oid, Kind::Function);
  return function ? std::optional{Target{.object = function}} : std::nullopt;
}

std::optional<Target> OfType(const Session& session, const Given& given,
                             const Column*) {
  const auto oid = OidOf(session, RegKind::Type, given);
  const Target everyone{.everyone = AclMode::Usage};
  if (!TypeExists(session, oid)) {
    return std::nullopt;
  }
  const auto* object = FindShownOwner(session, oid);
  return object && object->header.kind == Kind::Type &&
             !catalog::IsBuiltin(object->header.oid)
           ? Target{.object = object}
           : everyone;
}

std::optional<Target> OfParameter(const Session&, const Given&, const Column*) {
  return Target{};
}

std::optional<Target> OfLargeObject(const Session&, const Given&,
                                    const Column*) {
  return std::nullopt;
}

struct PrivilegeKind {
  std::string_view name;
  AclMode allowed = AclMode::NoRights;
  std::optional<Target> (*find)(const Session&, const Given&,
                                const Column*) = nullptr;
  bool superuser_first = false;
  bool of_column = false;
};

constexpr PrivilegeKind kObjectPrivileges[] = {
  {"has_table_privilege", catalog::RightsOf(Kind::Table).privileges, OfTable},
  {"has_any_column_privilege", catalog::kColumnPrivileges, OfAnyColumn},
  {"has_sequence_privilege", catalog::RightsOf(Kind::Sequence).privileges,
   OfSequence},
  {"has_schema_privilege", catalog::RightsOf(Kind::Schema).privileges,
   OfObject<Kind::Schema>, true},
  {"has_function_privilege", catalog::RightsOf(Kind::Function).privileges,
   OfFunction, true},
  {"has_type_privilege", catalog::RightsOf(Kind::Type).privileges, OfType,
   true},
  {"has_database_privilege", catalog::RightsOf(Kind::Database).privileges,
   OfObject<Kind::Database>, true},
  {"has_server_privilege", catalog::RightsOf(Kind::Server).privileges,
   OfObject<Kind::Server>, true},
  {"has_foreign_data_wrapper_privilege",
   catalog::RightsOf(Kind::Wrapper).privileges, OfObject<Kind::Wrapper>, true},
  {"has_tablespace_privilege", catalog::RightsOf(Kind::Tablespace).privileges,
   OfObject<Kind::Tablespace>, true},
  {"has_language_privilege", AclMode::Usage, OfLanguage, true},
  {"pg_has_role"},
};

constexpr PrivilegeKind kColumnPrivilege{
  "has_column_privilege", catalog::kColumnPrivileges, OfColumn, false, true};

constexpr PrivilegeKind kParameterPrivilege{
  "has_parameter_privilege", AclMode::Set | AclMode::AlterSystem, OfParameter};

constexpr PrivilegeKind kLargeObjectPrivilege{
  "has_largeobject_privilege", AclMode::Select | AclMode::Update,
  OfLargeObject};

#include "pg/catalog/generated/object_classes.gen.inc"

std::optional<std::span<const Grant>> AclOf(const Session& session,
                                            uint64_t classid, uint64_t objid,
                                            int32_t objsubid) {
  if (classid == kPgProcTable) {
    if (const auto* builtin = BuiltinFunctions::Get().Find(objid)) {
      return GrantsOf(*builtin);
    }
  }
  const auto* object = FindShown(session, objid);
  if (!object || ClassOf(object->header.kind) != classid) {
    return std::nullopt;
  }
  const auto& view = session.View();
  if (object->header.kind == Kind::Wrapper) {
    const auto& stored = view.Stored();
    const auto name = catalog::WrapperGrantsName(object->header.oid);
    const auto& grants =
      stored.Find(stored.Find({0, NameSet::WrapperGrants, name}));
    return grants ? GrantsOf(*grants) : std::nullopt;
  }
  if (classid != kPgClassTable || objsubid == 0) {
    return GrantsOf(*object);
  }
  if (!std::in_range<int16_t>(objsubid)) {
    return std::nullopt;
  }
  const Column number = static_cast<int16_t>(objsubid);
  const auto column = OfColumn(session, objid, &number);
  return column && column->column ? GrantsOf(*object, *column->column)
                                  : std::nullopt;
}

void PgGetAclFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                      duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  const auto classids = args.data[0].Values<int64_t>();
  const auto objids = args.data[1].Values<int64_t>();
  const auto objsubids = args.data[2].Values<int32_t>();
  const auto count = args.size();
  auto writer =
    duckdb::FlatVector::Writer<duckdb::VectorListType<duckdb::string_t>>(result,
                                                                         count);
  std::string text;
  for (duckdb::idx_t row = 0; row < count; ++row) {
    const auto classid = classids[row];
    const auto objid = objids[row];
    const auto objsubid = objsubids[row];
    if (!classid.IsValid() || !objid.IsValid() || !objsubid.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto oid = static_cast<uint64_t>(classid.GetValue());
    if (!absl::c_linear_search(kAclClasses, oid)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("unrecognized class ID: ", oid));
    }
    if (const auto acl =
          AclOf(session, oid, static_cast<uint64_t>(objid.GetValue()),
                objsubid.GetValue())) {
      WriteAclTexts(writer, *acl, session.View(), text);
    } else {
      writer.WriteNull();
    }
  }
}

struct RoleModes {
  bool usage = false;
  bool member = false;
  bool set = false;
  bool admin = false;
};

RoleModes ParseRoleModes(std::string_view text) {
  RoleModes mask;
  for (std::string_view tok : absl::StrSplit(text, ',')) {
    const auto stripped = absl::StripAsciiWhitespace(tok);
    auto privilege = stripped;
    const bool option =
      absl::c_any_of(std::array<std::string_view, 2>{" WITH GRANT OPTION",
                                                     " WITH ADMIN OPTION"},
                     [&](std::string_view suffix) {
                       if (!absl::EndsWithIgnoreCase(privilege, suffix)) {
                         return false;
                       }
                       privilege.remove_suffix(suffix.size());
                       return true;
                     });
    bool* held = absl::EqualsIgnoreCase(privilege, "USAGE")    ? &mask.usage
                 : absl::EqualsIgnoreCase(privilege, "MEMBER") ? &mask.member
                 : absl::EqualsIgnoreCase(privilege, "SET")    ? &mask.set
                                                               : nullptr;
    if (!held) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("unrecognized privilege type: \"", stripped, "\""));
    }
    *(option ? &mask.admin : held) = true;
  }
  return mask;
}

struct PrivilegeKindInfo final : duckdb::ScalarFunctionInfo {
  explicit PrivilegeKindInfo(const PrivilegeKind& kind) : kind{kind} {}

  const PrivilegeKind& kind;
};

bool ByName(const duckdb::UnifiedVectorFormat& argument) {
  return argument.physical_type == duckdb::PhysicalType::VARCHAR;
}

const duckdb::string_t& NameAt(const duckdb::UnifiedVectorFormat& argument,
                               duckdb::idx_t index) {
  return duckdb::UnifiedVectorFormat::GetDataUnsafe<duckdb::string_t>(
    argument)[index];
}

uint64_t OidAt(const duckdb::UnifiedVectorFormat& argument,
               duckdb::idx_t index) {
  return static_cast<uint64_t>(
    duckdb::UnifiedVectorFormat::GetDataUnsafe<int64_t>(argument)[index]);
}

Given GivenAt(const duckdb::UnifiedVectorFormat& argument,
              duckdb::idx_t index) {
  if (ByName(argument)) {
    return NameAt(argument, index).AsView();
  }
  return OidAt(argument, index);
}

Column ColumnAt(const duckdb::UnifiedVectorFormat& argument,
                duckdb::idx_t index) {
  if (ByName(argument)) {
    return NameAt(argument, index).AsView();
  }
  return duckdb::UnifiedVectorFormat::GetDataUnsafe<int16_t>(argument)[index];
}

class PrivilegeCheck final : public duckdb::FunctionLocalState {
 public:
  PrivilegeCheck(duckdb::ClientContext& context,
                 const duckdb::BoundFunctionExpression& expr)
    : _session{context, expr.Scope().get()},
      _view{_session.View()},
      _kind{
        expr.Function().GetExtraFunctionInfo().Cast<PrivilegeKindInfo>().kind} {
  }

  void Execute(duckdb::DataChunk& args, duckdb::Vector& result) {
    _role_name.reset();
    _requested.reset();
    _role_modes.reset();
    _last.reset();
    std::array<duckdb::UnifiedVectorFormat, 4> formats;
    const auto width = args.ColumnCount();
    for (duckdb::idx_t i = 0; i < width; ++i) {
      args.data[i].ToUnifiedFormat(formats[i]);
    }
    const bool role_given = width == (_kind.of_column ? 4 : 3);
    const duckdb::idx_t object = role_given ? 1 : 0;
    const Arguments arguments{
      .role = role_given ? &formats[0] : nullptr,
      .object = formats[object],
      .column = _kind.of_column ? &formats[object + 1] : nullptr,
      .privileges = formats[width - 1],
      .nullable =
        absl::c_any_of(std::span{formats.data(), width},
                       [](const duckdb::UnifiedVectorFormat& argument) {
                         return argument.validity.CanHaveNull();
                       }),
    };
    const auto count = args.size();
    if (absl::c_all_of(args.data, [](const duckdb::Vector& vector) {
          return vector.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
        })) {
      if (const auto answer = Row(arguments, 0)) {
        result.Reference(duckdb::Value::BOOLEAN(*answer),
                         duckdb::count_t(count));
      } else {
        duckdb::ConstantVector::SetNull(result, duckdb::count_t(count));
      }
      return;
    }
    auto writer = duckdb::FlatVector::Writer<bool>(result, count);
    for (duckdb::idx_t row = 0; row < count; ++row) {
      if (const auto answer = Row(arguments, row)) {
        writer.WriteValue(*answer);
      } else {
        writer.WriteNull();
      }
    }
  }

 private:
  struct RoleName {
    duckdb::string_t name;
    uint64_t role;
  };

  template<typename T>
  struct Parsed {
    duckdb::string_t text;
    T modes;
  };

  struct RoleAnswer {
    uint64_t member;
    uint64_t role;
    bool answer;
  };

  struct Arguments {
    const duckdb::UnifiedVectorFormat* role;
    const duckdb::UnifiedVectorFormat& object;
    const duckdb::UnifiedVectorFormat* column;
    const duckdb::UnifiedVectorFormat& privileges;
    bool nullable;
  };

  IRS_FORCE_INLINE std::optional<bool> Row(const Arguments& arguments,
                                           duckdb::idx_t row) {
    const auto object = arguments.object.sel->get_index(row);
    const auto privileges = arguments.privileges.sel->get_index(row);
    const auto role = arguments.role ? arguments.role->sel->get_index(row) : 0;
    const auto column =
      arguments.column ? arguments.column->sel->get_index(row) : 0;
    if (arguments.nullable &&
        (!arguments.object.validity.RowIsValid(object) ||
         !arguments.privileges.validity.RowIsValid(privileges) ||
         (arguments.role && !arguments.role->validity.RowIsValid(role)) ||
         (arguments.column &&
          !arguments.column->validity.RowIsValid(column)))) {
      return std::nullopt;
    }
    const auto& access = arguments.role
                           ? AccessOf(RoleOf(*arguments.role, role))
                           : _session.Role();
    const auto& text = NameAt(arguments.privileges, privileges);
    if (!_kind.find) {
      return DecideRole(access, text, RoleOf(arguments.object, object));
    }
    std::optional<Column> asked;
    if (arguments.column) {
      asked = ColumnAt(*arguments.column, column);
    }
    return Decide(access, text,
                  _kind.find(_session, GivenAt(arguments.object, object),
                             asked ? &*asked : nullptr));
  }

  IRS_FORCE_INLINE uint64_t RoleOf(const duckdb::UnifiedVectorFormat& role,
                                   duckdb::idx_t index) {
    if (!ByName(role)) {
      return OidAt(role, index);
    }
    const auto& name = NameAt(role, index);
    if (!_role_name || name != _role_name->name) {
      _role_name = RoleName{.name = name, .role = RoleNamed(name.AsView())};
    }
    return _role_name->role;
  }

  uint64_t RoleNamed(std::string_view name) const {
    if (_kind.find && name == irs::StaticStrings::kPublic) {
      return catalog::kPublic;
    }
    const auto* role = FindRole(_view, name);
    if (!role) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("role \"", name, "\" does not exist"));
    }
    return role->header.oid;
  }

  IRS_FORCE_INLINE const catalog::RoleAccess& AccessOf(uint64_t role) {
    if (!_access || _access_of != role) {
      _access_of = role;
      _unknown.role = std::in_range<Oid>(role) ? static_cast<Oid>(role)
                                               : std::numeric_limits<Oid>::max();
      _access = _view.Role(_unknown.role, _session.lookup.Scope().place);
      if (!_access) {
        _access = &_unknown;
      }
    }
    return *_access;
  }

  std::optional<bool> Decide(const catalog::RoleAccess& access,
                             duckdb::string_t text,
                             const std::optional<Target>& target) {
    if (!_requested || text != _requested->text) {
      _requested = {.text = text,
                    .modes = ParsePrivileges(text.AsView(), _kind.allowed)};
    }
    if (target) {
      return Holds(_view, access, *target, _requested->modes);
    }
    return _kind.superuser_first && access.superuser ? std::optional{true}
                                                     : std::nullopt;
  }

  bool DecideRole(const catalog::RoleAccess& access, duckdb::string_t text,
                  uint64_t role) {
    if (!_role_modes || text != _role_modes->text) {
      _role_modes = {.text = text, .modes = ParseRoleModes(text.AsView())};
      _last.reset();
    }
    if (!_last || _last->member != access.role || _last->role != role) {
      _last = RoleAnswer{.member = access.role,
                         .role = role,
                         .answer = HoldsRole(access, role)};
    }
    return _last->answer;
  }

  bool HoldsRole(const catalog::RoleAccess& access, uint64_t role) const {
    const auto* object = FindShown(_session, role, Kind::Role);
    if (!object) {
      return access.superuser;
    }
    const auto& mask = _role_modes->modes;
    const auto holds = [&](bool asked, AclMode mode) {
      return asked && Check(_view, access, *object, mode);
    };
    return holds(mask.usage, AclMode::Usage) ||
           holds(mask.member, AclMode::Member) ||
           holds(mask.set, AclMode::SetRole) ||
           holds(mask.admin, AclMode::Admin);
  }

  Session _session;
  const catalog::CatalogView& _view;
  const PrivilegeKind& _kind;
  uint64_t _access_of = 0;
  const catalog::RoleAccess* _access = nullptr;
  catalog::RoleAccess _unknown;
  std::optional<RoleName> _role_name;
  std::optional<Parsed<Requested>> _requested;
  std::optional<Parsed<RoleModes>> _role_modes;
  std::optional<RoleAnswer> _last;
};

void ExecutePrivilegeCheck(duckdb::DataChunk& args,
                           duckdb::ExpressionState& state,
                           duckdb::Vector& result) {
  duckdb::ExecuteFunctionState::GetFunctionState(state)
    ->Cast<PrivilegeCheck>()
    .Execute(args, result);
}

std::unique_ptr<duckdb::FunctionLocalState> InitPrivilegeCheck(
  duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression& expr,
  duckdb::FunctionData*) {
  return std::make_unique<PrivilegeCheck>(state.GetContext(), expr);
}

void RegisterPrivilegeFunctions(
  duckdb::BuiltinFunctions& loader, const PrivilegeKind& kind,
  std::span<const std::vector<duckdb::LogicalType>> shapes) {
  const auto info = std::make_shared<PrivilegeKindInfo>(kind);
  const std::array<std::vector<duckdb::LogicalType>, 3> roles{
    {{duckdb::LogicalType::VARCHAR}, {OID()}, {}}};
  std::vector<duckdb::ScalarFunction> functions;
  functions.reserve(shapes.size() * roles.size());
  for (const auto& objects : shapes) {
    for (const auto& role : roles) {
      auto arguments = role;
      arguments.insert(arguments.end(), objects.begin(), objects.end());
      arguments.emplace_back(duckdb::LogicalType::VARCHAR);
      auto& function = functions.emplace_back(std::move(arguments),
                                              duckdb::LogicalType::BOOLEAN,
                                              ExecutePrivilegeCheck);
      function.SetExtraFunctionInfo(info);
      function.SetFallible();
    }
  }
  RegisterScalar(loader, kind.name,
                 duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY,
                 InitPrivilegeCheck, functions);
}

}  // namespace

void RegisterAclFunctions(duckdb::BuiltinFunctions& loader) {
  constexpr auto kStable = duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY;
  RegisterScalar(loader, "acldefault", kStable, nullptr,
                 {duckdb::ScalarFunction{{irs::pg::CHAR(), OID()},
                                         duckdb::LogicalType::LIST(ACLITEM()),
                                         AclDefaultFunction,
                                         AclDefaultBind}});
  duckdb::TableFunction function{
    "aclexplode", {duckdb::LogicalType::LIST(ACLITEM())},
    nullptr,      AclExplodeBind,
    nullptr,      InitRows<ExplodedAcl>};
  function.in_out_function = RowsInOut<ExplodedAcl, &LoadAcls, &WriteAcls>;
  loader.AddFunction(std::move(function));

  const auto name = duckdb::LogicalType::VARCHAR;
  const auto attnum = duckdb::LogicalType::SMALLINT;
  const std::array<std::vector<duckdb::LogicalType>, 2> objects{
    {{name}, {OID()}}};
  for (const auto& kind : kObjectPrivileges) {
    RegisterPrivilegeFunctions(loader, kind, objects);
  }
  RegisterPrivilegeFunctions(
    loader, kColumnPrivilege,
    std::array<std::vector<duckdb::LogicalType>, 4>{
      {{name, name}, {name, attnum}, {OID(), name}, {OID(), attnum}}});
  RegisterPrivilegeFunctions(loader, kParameterPrivilege,
                             std::span{objects}.first(1));
  RegisterPrivilegeFunctions(loader, kLargeObjectPrivilege,
                             std::span{objects}.last(1));
  duckdb::ScalarFunction make_aclitem{
    {OID(), OID(), duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BOOLEAN},
    ACLITEM(),
    MakeAclItemFunction};
  make_aclitem.SetFallible();
  RegisterScalar(loader, "makeaclitem", kStable, nullptr, {make_aclitem});
  RegisterScalar(
    loader, "pg_get_acl", kStable, InitSession,
    {duckdb::ScalarFunction{{OID(), OID(), duckdb::LogicalType::INTEGER},
                            duckdb::LogicalType::LIST(ACLITEM()),
                            PgGetAclFunction}});
}

}  // namespace sdb::pg
