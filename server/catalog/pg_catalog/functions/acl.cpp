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

#include "server/catalog/system/acl.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_split.h>

#include <array>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/system/builtin_functions.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/comments.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/function/table_function.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/connection_context.hpp"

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

#include "server/catalog/system/generated/acl_defaults.gen.inc"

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
  const auto& view = ConnectionContext::Get(state.GetContext()).View();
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
    irs::ThrowSqlError(std::move(*error));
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
  const auto& view = ConnectionContext::Get(context).View();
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

AclMode ModeOf(std::string_view keyword, std::string_view written,
               AclMode allowed) {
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
      requested.options |= ModeOf(
        chunk.substr(0, chunk.size() - kGrantOption.size()), chunk, allowed);
    } else {
      requested.rights |= ModeOf(chunk, chunk, allowed);
    }
  }
  return requested;
}

std::string MakeAclItem(duckdb::ClientContext& context, uint64_t grantee,
                        uint64_t grantor, std::string_view privileges,
                        bool grant_option) {
  auto rights = AclMode::NoRights;
  for (const std::string_view token : absl::StrSplit(privileges, ',')) {
    const auto chunk = absl::StripAsciiWhitespace(token);
    rights |= ModeOf(chunk, chunk, catalog::kGrantable);
  }
  std::string text;
  AppendAcl(text,
            {.role = static_cast<Oid>(grantee),
             .grantor = static_cast<Oid>(grantor),
             .rights = rights,
             .options = grant_option ? rights : AclMode::NoRights},
            ConnectionContext::Get(context).View());
  return text;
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
    const bool grants = target.needs != AclMode::Own && !Any(requested.rights);
    return static_cast<bool>(Check(
      view, role, object,
      target.needs | (grants ? AclMode::GrantOption : AclMode::NoRights)));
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
                              const AttributeKey*) {
  const auto found = FindRelation(session, given);
  return found ? std::optional{OfRelation(*found)} : std::nullopt;
}

std::optional<Target> OfAnyColumn(const Session& session, const Given& given,
                                  const AttributeKey*) {
  const auto found = FindRelation(session, given);
  if (!found) {
    return std::nullopt;
  }
  auto target = OfRelation(*found);
  target.of_columns = target.object->header.kind != Kind::Sequence;
  return target;
}

std::optional<Target> OfColumn(const Session& session, const Given& given,
                               const AttributeKey* asked) {
  const auto found = FindRelation(session, given);
  if (!found) {
    return std::nullopt;
  }
  auto target = OfRelation(*found);
  if (found->server) {
    return target;
  }
  const auto& relation = found->relation;
  if (const auto column = FindAttribute(session, relation, *asked)) {
    if (*column != 0) {
      target.of_columns = true;
      target.column = *column;
    }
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
                                 const AttributeKey*) {
  const auto found = FindRelation(session, given);
  if (!found) {
    return std::nullopt;
  }
  if (!found->server && found->relation.object->header.kind != Kind::Sequence) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("\"", NameOf(found->relation), "\" is not a sequence"));
  }
  return OfRelation(*found);
}

const Object* FindObject(const Session& session, Kind kind,
                         const Given& given) {
  if (const auto* oid = std::get_if<uint64_t>(&given)) {
    return FindShown(session, *oid, kind);
  }
  const auto text = std::get<std::string_view>(given);
  const duckdb::QualifiedName name{duckdb::Identifier{text}};
  const auto set = catalog::SetOf(kind);
  const auto* found = session.lookup.Find(set, {.name = name});
  if (found && found->header.kind == kind) {
    return found->header.oid == 0 ? &session.View().Get(found->header.parent)
                                  : found;
  }
  THROW_SQL_ERROR(
    ERR_CODE(kind == Kind::Server ? ERRCODE_UNDEFINED_OBJECT
                                  : catalog::MissingCodeOf(set)),
    ERR_MSG(catalog::NounOf(kind), " \"", text, "\" does not exist"));
}

template<Kind K>
std::optional<Target> OfObject(const Session& session, const Given& given,
                               const AttributeKey*) {
  const auto* object = FindObject(session, K, given);
  if (!object) {
    return std::nullopt;
  }
  return Target{
    .object = object,
    .needs = object->header.kind == K ? AclMode::NoRights : AclMode::Usage,
  };
}

std::optional<Target> OfSchema(const Session& session, const Given& given,
                               const AttributeKey* column) {
  if (const auto* oid = std::get_if<uint64_t>(&given)) {
    return IsOtherTemporarySchema(session, *oid)
             ? std::optional{Target{}}
             : OfObject<Kind::Schema>(session, given, column);
  }
  const auto* temporary =
    FindTemporarySchema(session, std::get<std::string_view>(given));
  return temporary ? OfSchema(session, uint64_t{temporary->header.oid}, column)
                   : OfObject<Kind::Schema>(session, given, column);
}

std::optional<Target> OfLanguage(const Session& session, const Given& given,
                                 const AttributeKey*) {
  return FindObject(session, Kind::Language, given)
           ? std::optional{Target{.everyone = AclMode::Usage}}
           : std::nullopt;
}

uint64_t OidOf(const Session& session, RegKind kind, const Given& given) {
  const auto* oid = std::get_if<uint64_t>(&given);
  return oid
           ? *oid
           : *RegIn(session, kind, std::get<std::string_view>(given), nullptr);
}

std::optional<Target> OfFunction(const Session& session, const Given& given,
                                 const AttributeKey*) {
  const auto oid = OidOf(session, RegKind::Procedure, given);
  if (const auto* builtin = BuiltinFunctions::Get().Find(oid)) {
    return Target{.object = builtin->object, .everyone = AclMode::Execute};
  }
  const auto* function = FindShown(session, oid, Kind::Function);
  return function ? std::optional{Target{.object = function}} : std::nullopt;
}

std::optional<Target> OfType(const Session& session, const Given& given,
                             const AttributeKey*) {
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

std::optional<Target> OfParameter(const Session&, const Given&,
                                  const AttributeKey*) {
  return Target{};
}

std::optional<Target> OfLargeObject(const Session&, const Given&,
                                    const AttributeKey*) {
  return std::nullopt;
}

struct PrivilegeKind {
  std::string_view name;
  AclMode allowed = AclMode::NoRights;
  std::optional<Target> (*find)(const Session&, const Given&,
                                const AttributeKey*) = nullptr;
  bool superuser_first = false;
  bool of_column = false;
};

constexpr PrivilegeKind kObjectPrivileges[] = {
  {"has_table_privilege", catalog::RightsOf(Kind::Table).privileges, OfTable},
  {"has_any_column_privilege", catalog::kColumnPrivileges, OfAnyColumn},
  {"has_sequence_privilege", catalog::RightsOf(Kind::Sequence).privileges,
   OfSequence},
  {"has_schema_privilege", catalog::RightsOf(Kind::Schema).privileges, OfSchema,
   true},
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

constexpr PrivilegeKind kLargeObjectPrivilege{"has_largeobject_privilege",
                                              AclMode::Select | AclMode::Update,
                                              OfLargeObject};

#include "server/catalog/system/generated/object_classes.gen.inc"

std::optional<std::span<const Grant>> AclOf(const Session& session,
                                            const ObjectAddress& address) {
  const auto [classid, objid, objsubid] = address;
  if (classid == 0 && objid == 0) {
    return std::nullopt;
  }
  if (!absl::c_linear_search(kAclClasses, classid)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("unrecognized class ID: ", classid));
  }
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
  const auto column = FindAttribute(session, {.object = object}, objsubid);
  return column && *column != 0 ? GrantsOf(*object, *column) : std::nullopt;
}

void PgGetAclFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                      duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  auto writer =
    duckdb::FlatVector::Writer<duckdb::VectorListType<duckdb::string_t>>(
      result, args.size());
  std::string text;
  ForEachObject(args, [&](const std::optional<ObjectAddress>& object) {
    if (const auto acl = object ? AclOf(session, *object) : std::nullopt) {
      WriteAclTexts(writer, *acl, session.View(), text);
    } else {
      writer.WriteNull();
    }
  });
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

AttributeKey ColumnAt(const duckdb::UnifiedVectorFormat& argument,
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
      _kind{irs::utils::downCast<PrivilegeKindInfo>(
              expr.Function().GetExtraFunctionInfo())
              .kind} {}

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
    const auto given = arguments.role ? RoleOf(*arguments.role, role) : 0;
    const auto access =
      [&](const Object* object) -> const catalog::RoleAccess& {
      return arguments.role ? AccessOf(given, object) : _session.Role();
    };
    const auto& text = NameAt(arguments.privileges, privileges);
    if (!_kind.find) {
      return DecideRole(access(nullptr), text,
                        RoleOf(arguments.object, object));
    }
    std::optional<AttributeKey> asked;
    if (arguments.column) {
      asked = ColumnAt(*arguments.column, column);
    }
    const auto target = _kind.find(_session, GivenAt(arguments.object, object),
                                   asked ? &*asked : nullptr);
    return Decide(access(target ? target->object : nullptr), text, target);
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

  IRS_FORCE_INLINE const catalog::RoleAccess& AccessOf(uint64_t role,
                                                       const Object* object) {
    const auto place = role == catalog::kDatabaseOwner && object
                         ? _view.PlaceOf(*object)
                         : Oid{0};
    const auto database = place != 0 ? place
                                     : ConnectionContext::Get(*_session.context)
                                         .Session()
                                         .LoggedIn()
                                         .database;
    if (!_access || _access_of != role || _access_in != database) {
      _access_of = role;
      _access_in = database;
      _unknown.role = std::in_range<Oid>(role)
                        ? static_cast<Oid>(role)
                        : std::numeric_limits<Oid>::max();
      _access = _view.Role(_unknown.role, database);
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
      _last = RoleAnswer{
        .member = access.role, .role = role, .answer = HoldsRole(access, role)};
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
  Oid _access_in = 0;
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
  irs::utils::downCast<PrivilegeCheck>(
    *duckdb::ExecuteFunctionState::GetFunctionState(state))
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
  std::vector<SystemScalar> functions;
  functions.reserve(shapes.size() * roles.size());
  for (const auto& objects : shapes) {
    for (const auto& role : roles) {
      auto arguments = role;
      arguments.insert(arguments.end(), objects.begin(), objects.end());
      arguments.emplace_back(duckdb::LogicalType::VARCHAR);
      duckdb::ScalarFunction function{std::move(arguments),
                                      duckdb::LogicalType::BOOLEAN,
                                      ExecutePrivilegeCheck,
                                      nullptr,
                                      nullptr,
                                      InitPrivilegeCheck};
      function.SetExtraFunctionInfo(info);
      functions.push_back({
        .name = kind.name,
        .function = std::move(function),
        .fallible = true,
      });
    }
  }
  RegisterScalars(loader, functions);
}

}  // namespace

void RegisterAclFunctions(duckdb::BuiltinFunctions& loader) {
  const auto acl = duckdb::LogicalType::LIST(ACLITEM());
  RegisterScalars(
    loader,
    {
      {"acldefault",
       duckdb::ScalarFunction{
         {irs::pg::CHAR(), OID()}, acl, AclDefaultFunction, AclDefaultBind}},
      {.name = "makeaclitem",
       .function =
         Scalar<&MakeAclItem>({OID(), OID(), duckdb::LogicalType::VARCHAR,
                               duckdb::LogicalType::BOOLEAN},
                              ACLITEM()),
       .fallible = true},
      {.name = "pg_get_acl",
       .function = SessionScalar({OID(), OID(), duckdb::LogicalType::INTEGER},
                                 acl, PgGetAclFunction),
       .fallible = true},
    });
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
}

}  // namespace sdb::pg
