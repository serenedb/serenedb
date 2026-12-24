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

#include "catalog/lookup.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/common/string_util.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/dispatch.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/instance_directory.h"
#include "catalog/names.h"
#include "catalog/plan_uses.h"
#include "catalog/print.h"
#include "catalog/rights.h"
#include "catalog/session.h"
#include "catalog/source.h"

namespace sdb::catalog {
namespace {

constexpr std::string_view kBuiltinSchema = "pg_catalog";

struct SchemaPlace {
  const CatalogVersion* version = nullptr;
  ObjectPtr schema;
  ObjectPtr server;
  std::shared_ptr<const InstanceDirectory> directory;
  std::string_view name;
  Oid place = 0;

  bool IsRemote() const noexcept { return !version; }
};

struct Similar {
  double score = 0;
  std::vector<ObjectPtr> objects;
};

struct Reason {
  std::string detail;
  std::string hint;
};

struct MissingText {
  std::string_view noun;
  int code = ERRCODE_UNDEFINED_OBJECT;
};

constexpr MissingText TextOf(NameSet set) noexcept {
  switch (set) {
    using enum NameSet;
    case Relations:
      return {"relation", ERRCODE_UNDEFINED_TABLE};
    case Types:
      return {"type"};
    case Functions:
      return {"function", ERRCODE_UNDEFINED_FUNCTION};
    case Dictionaries:
      return {"text search dictionary"};
    case Jobs:
      return {"job"};
    case Triggers:
      return {"trigger"};
    case Constraints:
      return {"constraint"};
    case Schemas:
      return {"schema", ERRCODE_UNDEFINED_SCHEMA};
    case Subscriptions:
      return {"subscription"};
    case Places:
      return {"database", ERRCODE_UNDEFINED_DATABASE};
    case Roles:
      return {"role"};
    case Tablespaces:
      return {"tablespace"};
    case Secrets:
      return {"secret"};
    case Origins:
      return {"replication origin"};
    case Memberships:
      return {"membership"};
    case Settings:
      return {"setting"};
    case DefaultPrivileges:
      return {"default privileges"};
    case WrapperGrants:
    case Wrappers:
      return {"foreign-data wrapper"};
    case Collations:
      return {"collation"};
    case CopyFormats:
      return {"COPY format"};
    case Pragmas:
      return {"pragma"};
    case CoordinateSystems:
      return {"coordinate system"};
    case SecretTypes:
      return {"secret type"};
    case Languages:
      return {"language"};
    case AccessMethods:
      return {"access method"};
  }
}

std::string_view PlaceNoun(const Object& place) noexcept {
  return place.header.kind == Kind::Server ? "server" : "database";
}

std::string Joined(const duckdb::QualifiedName& name) {
  return absl::StrJoin(name.Parts(), ".",
                       [](std::string* out, std::string_view part) {
                         out->append(part);
                       });
}

bool HasTypes(const FunctionDefinition& function,
              const std::vector<duckdb::LogicalType>& types) {
  std::vector<Parameter> parameters;
  parameters.reserve(types.size());
  for (const auto& type : types) {
    auto& parameter = parameters.emplace_back();
    if (type.id() != duckdb::LogicalTypeId::UNKNOWN) {
      parameter.type = type;
    }
  }
  return FunctionName({}, parameters) == FunctionName({}, function.parameters);
}

bool Takes(const FunctionDefinition& function, const ArgumentNames& arguments) {
  if (arguments.types) {
    return HasTypes(function, *arguments.types);
  }
  if (arguments.count == ArgumentNames::kUnknown) {
    return true;
  }
  auto positional = arguments.count - arguments.names.size();
  size_t named = 0;
  for (const auto& parameter : function.parameters) {
    if (!parameter.IsInput()) {
      continue;
    }
    const bool by_name =
      absl::c_linear_search(arguments.names, parameter.name);
    if (positional != 0) {
      if (by_name) {
        return false;
      }
      positional = parameter.mode == Parameter::Mode::Variadic
                     ? 0
                     : positional - 1;
    } else if (by_name) {
      ++named;
    } else if (!parameter.default_value &&
               parameter.mode != Parameter::Mode::Variadic) {
      return false;
    }
  }
  return positional == 0 && named == arguments.names.size();
}

bool Takes(const duckdb::FunctionSignature& signature,
           const ArgumentNames& arguments) {
  const auto positional = signature.GetPositionalParameterCount();
  if (arguments.types) {
    const auto& types = *arguments.types;
    if (signature.IsVariadic() || positional != types.size()) {
      return false;
    }
    for (size_t i = 0; i != types.size(); ++i) {
      if (signature.GetParameter(i).GetType() != types[i]) {
        return false;
      }
    }
    return true;
  }
  if (arguments.count == ArgumentNames::kUnknown) {
    return true;
  }
  return signature.GetRequiredParameterCount() <= arguments.count &&
         (signature.GetArgs() ||
          arguments.count - arguments.names.size() <= positional) &&
         (signature.GetKwargs() ||
          absl::c_all_of(arguments.names, [&](const std::string& name) {
            return signature.GetParameterIndexByName(name).IsValid();
          }));
}

bool Takes(const Object& function, const ArgumentNames& arguments) {
  if (const auto* own = function.If<FunctionDefinition>()) {
    return Takes(*own, arguments);
  }
  return irs::Resolve<BuiltinFunctionAxis>(
    function.header.kind, [&]<typename D> {
      return absl::c_any_of(
        function.As<D>().functions.functions, [&](const auto& overload) {
          return Takes(overload->GetSignature(), arguments);
        });
    });
}

class Search final {
 public:
  Search(duckdb::ClientContext& context, const Lookup& names,
         const Asked& asked) noexcept
    : _context{context},
      _names{names},
      _view{names.View()},
      _scope{names.Scope()},
      _asked{asked},
      _name{asked.name} {}

  std::optional<Relation> FindRelation();
  ObjectPtr Find(NameSet set);
  std::vector<ObjectPtr> FindFunctions(const ArgumentNames& arguments);
  ObjectPtr FindSchema();
  ObjectPtr FindPlace();
  CreateTarget WhereToCreate(bool temporary);
  bool LeadsTo(Oid schema, NameSet set, std::string_view key);
  bool LeadsTo(const Object& place);

  [[noreturn]] void ThrowMissing(NameSet set);

 private:
  enum class Missing : uint8_t {
    Object,
    Place,
    Schema,
  };

  const RoleAccess& Lookups() const noexcept {
    return *_names.ActsAs().lookups;
  }
  const RoleAccess& Privileges() const noexcept {
    return *_names.ActsAs().privileges;
  }

  ObjectPtr Probe(const CatalogVersion& version, const NameView& name,
                  Oid* part = nullptr);
  ObjectPtr PlaceNamed(std::string_view name, bool temporary);
  std::optional<SchemaPlace> Temporary();
  std::optional<SchemaPlace> Builtin(std::string_view name, Oid place) const;
  std::optional<SchemaPlace> SchemaIn(const ObjectPtr& place,
                                      std::string_view name);
  std::optional<SchemaPlace> OfEntry(const PathEntry& entry);
  std::optional<SchemaPlace> Named(std::string_view schema);
  std::optional<SchemaPlace> Written();
  PrivilegeCheck Usable(const SchemaPlace& in) const;

  template<typename Visit>
  void ForEachSchema(NameSet set, Visit&& visit);

  std::optional<Relation> RelationIn(const SchemaPlace& in);
  ObjectPtr ObjectIn(const SchemaPlace& in, NameSet set);
  ObjectPtr RemoteAsObject(const SchemaPlace& in, NameSet set,
                           const RemotePath& path);
  ObjectPtr BuiltinObject(NameSet set) const;
  void Use(const Object& object, AclMode use) const;
  void Took(const Object& object) const;

  CreateTarget CreateIn(const SchemaPlace& in) const;
  CreateTarget CreateInTemporary() const;

  void Compare(const CatalogVersion& version, Oid scope, NameSet set,
               Similar& best) const;
  std::string Suggestions(NameSet set, bool only_same);
  Reason WhyMissing(NameSet set, std::string_view schema);
  [[noreturn]] void Throw(NameSet set, std::string_view written,
                          const Reason& reason) const;

  duckdb::ClientContext& _context;
  const Lookup& _names;
  const CatalogView& _view;
  const NameScope& _scope;
  const Asked& _asked;
  const duckdb::QualifiedName& _name;
  Missing _missing = Missing::Object;
};

void Search::Use(const Object& object, AclMode use) const {
  if (use == AclMode::NoRights) {
    return;
  }
  Check(_view, Privileges(), object, use).Require();
  if (_context.uses) {
    _context.uses->NoteRight(Privileges(), object, use);
  }
}

void Search::Took(const Object& object) const {
  if (_context.uses) {
    _context.uses->NoteObject(object);
  }
  Use(object, _asked.use);
}

ObjectPtr Search::Probe(const CatalogVersion& version, const NameView& name,
                        Oid* part) {
  auto oid = version.Find(name);
  ObjectPtr found;
  if (oid != 0) {
    found = version.Find(oid);
    if (!found) {
      found = version.Find(version.ObjectOfPart(oid));
      if (part) {
        *part = oid;
      }
    }
    if (!_names.Sees(*found)) {
      found = nullptr;
      oid = 0;
    }
  }
  if (_context.uses) {
    _context.uses->NoteName(version, name, oid);
  }
  return found;
}

ObjectPtr Search::PlaceNamed(std::string_view name, bool temporary) {
  const NameView key{0, NameSet::Places, name};
  if (temporary) {
    return Probe(_view.Session(), key);
  }
  if (!_scope.session_objects) {
    return Probe(_view.Stored(), key);
  }
  const auto* first = &_view.Session();
  const auto* second = &_view.Stored();
  if (_scope.path && !SessionObjectsFirst(*_scope.path)) {
    std::swap(first, second);
  }
  auto found = Probe(*first, key);
  return found ? found : Probe(*second, key);
}

std::optional<SchemaPlace> Search::Temporary() {
  const auto& session = _view.Session();
  const NameView key{0, NameSet::Schemas, kTemporarySchema};
  const auto oid = session.Find(key);
  if (_context.uses) {
    _context.uses->NoteName(session, key, oid);
  }
  if (oid == 0) {
    return std::nullopt;
  }
  return SchemaPlace{
    .version = &session,
    .schema = session.Find(oid),
    .name = kTemporarySchema,
  };
}

std::optional<SchemaPlace> Search::Builtin(std::string_view name,
                                           Oid place) const {
  const auto& version = Builtins::Get().Version();
  const auto oid = version.Find(NameView{0, NameSet::Schemas, name});
  if (oid == 0) {
    return std::nullopt;
  }
  return SchemaPlace{
    .version = &version,
    .schema = version.Find(oid),
    .name = name,
    .place = place,
  };
}

std::optional<SchemaPlace> Search::SchemaIn(const ObjectPtr& place,
                                            std::string_view name) {
  const auto oid = place->header.oid;
  SchemaPlace found{.name = name, .place = oid};
  if (place->header.kind == Kind::Server) {
    found.server = place;
    if (_context.uses) {
      _context.uses->NoteObject(*place);
    }
    if (SourceKindOf(*place).make) {
      return found;
    }
    found.directory =
      place->RunningAs<RunningServer>().DirectoryOf(_context, *place);
  }
  if (auto builtin = Builtin(name, oid)) {
    builtin->server = std::move(found.server);
    builtin->directory = std::move(found.directory);
    return builtin;
  }
  found.version = found.directory ? found.directory->Version().get()
                                  : &_view.VersionOf(oid);
  found.schema = Probe(*found.version, {oid, NameSet::Schemas, name});
  if (!found.schema) {
    return std::nullopt;
  }
  return found;
}

PrivilegeCheck Search::Usable(const SchemaPlace& in) const {
  const auto& object = in.server ? *in.server : *in.schema;
  if (!in.server && (in.place == 0 || IsBuiltin(object.header.oid))) {
    return {};
  }
  auto check = Check(_view, Lookups(), object, AclMode::Usage);
  if (check && _context.uses) {
    _context.uses->NoteRight(Lookups(), object, AclMode::Usage);
  }
  return check;
}

std::optional<SchemaPlace> Search::OfEntry(const PathEntry& entry) {
  std::string_view schema = entry.schema;
  if (entry.type == PathEntry::Type::User) {
    const auto& role = _view.Find(_scope.user_schema_role);
    if (!role) {
      return std::nullopt;
    }
    schema = role->header.name;
  }
  std::optional<SchemaPlace> found;
  if (!entry.place.empty()) {
    if (const auto place = PlaceNamed(entry.place, false)) {
      found = SchemaIn(place, schema);
    }
  } else if (found = Builtin(schema, _scope.place); !found) {
    if (const auto& place = _view.Find(_scope.place)) {
      found = SchemaIn(place, schema);
    }
  }
  if (!found || Usable(*found)) {
    return found;
  }
  if (_context.uses && found->schema) {
    _context.uses->NoteName(*found->version,
                            {found->place, NameSet::Schemas, schema}, 0);
  }
  return std::nullopt;
}

std::optional<SchemaPlace> Search::Named(std::string_view schema) {
  if (!_name.place.empty()) {
    const auto place = PlaceNamed(_name.place, _name.temporary);
    if (!place) {
      _missing = Missing::Place;
      return std::nullopt;
    }
    auto found = SchemaIn(place, schema);
    if (!found) {
      _missing = Missing::Schema;
    }
    return found;
  }
  if (schema.empty() || schema == kTemporarySchema) {
    return Temporary();
  }
  std::optional<SchemaPlace> found;
  if (!_name.temporary) {
    found = Builtin(schema, _scope.place);
    if (const auto& place = _view.Find(_scope.place); !found && place) {
      found = SchemaIn(place, schema);
    }
  }
  if (!found) {
    _missing = Missing::Schema;
  }
  return found;
}

std::optional<SchemaPlace> Search::Written() {
  auto found = Named(_name.schema);
  if (found) {
    Usable(*found).Require();
  }
  return found;
}

template<typename Visit>
void Search::ForEachSchema(NameSet set, Visit&& visit) {
  if (_name.IsQualified()) {
    if (const auto found = Written()) {
      visit(*found);
    }
    return;
  }
  std::span<const PathEntry> entries;
  if (_scope.path) {
    entries = _scope.path->entries;
  }
  const auto is_builtin = [](const PathEntry& entry) {
    return entry.type == PathEntry::Type::Schema && entry.place.empty() &&
           entry.schema == kBuiltinSchema;
  };
  const auto is_temporary = [](const PathEntry& entry) {
    return entry.type == PathEntry::Type::Temporary;
  };
  const auto temporary = [&] {
    if (!_scope.session_objects) {
      return false;
    }
    const auto own = Temporary();
    return own && visit(*own);
  };
  const bool temporary_last =
    set == NameSet::Functions || set == NameSet::Dictionaries;
  if (!temporary_last && !absl::c_any_of(entries, is_temporary) &&
      temporary()) {
    return;
  }
  if (!absl::c_any_of(entries, is_builtin) &&
      visit(*Builtin(kBuiltinSchema, _scope.place))) {
    return;
  }
  for (const auto& entry : entries) {
    if (is_temporary(entry)) {
      if (!temporary_last && temporary()) {
        return;
      }
    } else if (const auto found = OfEntry(entry); found && visit(*found)) {
      return;
    }
  }
  if (temporary_last) {
    temporary();
  }
}

std::optional<Relation> Search::RelationIn(const SchemaPlace& in) {
  const std::string_view name = _name.name;
  if (in.IsRemote()) {
    const bool travels = !_asked.at || SourceKindOf(*in.server).time_travel;
    auto object = DescribeRemote(_context, in.server,
                                 {std::string{in.name}, std::string{name}},
                                 travels ? _asked.at : nullptr);
    if (!object) {
      return std::nullopt;
    }
    if (!travels) {
      ThrowRemoteCannot(*in.server, "read a table as of an earlier time");
    }
    if (_asked.use != AclMode::NoRights) {
      Use(*in.server, AclMode::Usage);
    }
    return RemoteRelation{in.server, std::move(object)};
  }
  Oid part = 0;
  auto object = Probe(
    *in.version, {in.schema->header.oid, NameSet::Relations, name}, &part);
  if (!object) {
    return std::nullopt;
  }
  if (_asked.at) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("relation \"", Joined(_name), "\" does not support time travel"),
      CURSOR_POS(_asked.location.CursorPosition()));
  }
  if (in.directory && !IsBuiltin(object->header.oid)) {
    if (_asked.use != AclMode::NoRights) {
      Use(*in.server, AclMode::Usage);
    }
  } else {
    Took(*object);
  }
  if (IsBuiltin(object->header.oid)) {
    return SystemRelation{std::move(object), in.place};
  }
  return LocalRelation{
    .version = in.version,
    .object = std::move(object),
    .part = part,
    .directory = in.directory,
  };
}

ObjectPtr Search::RemoteAsObject(const SchemaPlace& in, NameSet set,
                                 const RemotePath& path) {
  const auto remote =
    DescribeRemote(_context, in.server, path, nullptr, set);
  if (!remote) {
    return nullptr;
  }
  Object object{
    .header =
      {
        .parent = in.place,
        .kind = set == NameSet::Types ? Kind::Type : Kind::Schema,
        .name = path.back(),
      },
  };
  if (set == NameSet::Types) {
    auto definition = std::make_shared<TypeDefinition>();
    definition->type = remote->columns.front().type;
    object.definition = std::move(definition);
  } else {
    object.definition = std::make_shared<SchemaDefinition>();
  }
  return std::make_shared<const Object>(std::move(object));
}

ObjectPtr Search::ObjectIn(const SchemaPlace& in, NameSet set) {
  const std::string_view name = _name.name;
  if (in.IsRemote()) {
    return set == NameSet::Types
             ? RemoteAsObject(in, set,
                              {std::string{in.name}, std::string{name}})
             : nullptr;
  }
  const auto scope = in.schema->header.oid;
  auto found = Probe(*in.version, {scope, set, name});
  if (!found && set == NameSet::Types && name.starts_with('_')) {
    found = Probe(*in.version, {scope, set, name.substr(1)});
  }
  if (found && !in.directory) {
    Took(*found);
  }
  return found;
}

ObjectPtr Search::BuiltinObject(NameSet set) const {
  if (_name.temporary || !_name.place.empty() ||
      !(_name.schema.empty() || _name.schema == kBuiltinSchema)) {
    return nullptr;
  }
  const auto& builtins = Builtins::Get();
  const auto* object = builtins.Find(set, _name.name);
  return object ? builtins.Version().Find(object->header.oid) : nullptr;
}

std::optional<Relation> Search::FindRelation() {
  std::optional<Relation> found;
  ForEachSchema(NameSet::Relations, [&](const SchemaPlace& in) {
    found = RelationIn(in);
    return static_cast<bool>(found);
  });
  return found;
}

ObjectPtr Search::Find(NameSet set) {
  ObjectPtr found;
  switch (set) {
    using enum NameSet;
    case Relations: {
      const auto relation = FindRelation();
      if (!relation) {
        return nullptr;
      }
      if (const auto* remote = std::get_if<RemoteRelation>(&*relation)) {
        ThrowRemoteCannot(*remote->server,
                          absl::StrCat("use relation \"", Joined(_name),
                                       "\" this way"));
      }
      const auto* local = std::get_if<LocalRelation>(&*relation);
      return local ? local->object : std::get<SystemRelation>(*relation).object;
    }
    case Schemas:
      return FindSchema();
    case Places:
      return FindPlace();
    case Types:
    case Dictionaries:
    case Jobs:
      ForEachSchema(set, [&](const SchemaPlace& in) {
        found = ObjectIn(in, set);
        return static_cast<bool>(found);
      });
      return found;
    case Subscriptions:
      found = Probe(_view.VersionOf(_scope.place),
                    {_scope.place, set, _name.name});
      break;
    case Secrets:
      if (_scope.session_objects || _name.temporary) {
        found = Probe(_view.Session(), {0, set, _name.name});
      }
      if (!found && !_name.temporary) {
        found = Probe(_view.Stored(), {0, set, _name.name});
      }
      break;
    case Roles:
    case Tablespaces:
    case Origins:
      found = Probe(_view.Stored(), {0, set, _name.name});
      if (!found) {
        found = BuiltinObject(set);
      }
      break;
    default:
      found = BuiltinObject(set);
  }
  if (found) {
    Took(*found);
  }
  return found;
}

std::vector<ObjectPtr> Search::FindFunctions(const ArgumentNames& arguments) {
  const std::string_view name = _name.name;
  std::vector<ObjectPtr> found;
  std::vector<ObjectPtr> others;
  ForEachSchema(NameSet::Functions, [&](const SchemaPlace& in) {
    if (in.IsRemote()) {
      return false;
    }
    const auto schema = in.schema->header.oid;
    const bool is_temporary = in.place == 0 && IsSession(schema);
    if (is_temporary && !found.empty()) {
      return false;
    }
    if (_context.uses) {
      _context.uses->NoteFunctions(*in.version, schema, name);
    }
    std::vector<ObjectPtr> here;
    in.version->ForEachFunction(schema, name, [&](const ObjectPtr& function) {
      if (_names.Sees(*function)) {
        here.push_back(function);
      }
    });
    if (absl::c_none_of(here, [&](const ObjectPtr& function) {
          return Takes(*function, arguments);
        })) {
      if (others.empty()) {
        others = std::move(here);
      }
      return false;
    }
    const bool goes_on =
      found.empty() && IsBuiltin(schema) && !Lookups().IsSystem();
    absl::c_move(here, std::back_inserter(found));
    return !goes_on;
  });
  return found.empty() ? others : found;
}

ObjectPtr Search::FindSchema() {
  auto found = Named(_name.name);
  if (!found) {
    return nullptr;
  }
  if (found->IsRemote()) {
    Use(*found->server, AclMode::Usage);
    return RemoteAsObject(*found, NameSet::Schemas,
                          {std::string{found->name}});
  }
  if (!found->directory) {
    Took(*found->schema);
  }
  return found->schema;
}

ObjectPtr Search::FindPlace() {
  auto found = PlaceNamed(_name.name, _name.temporary);
  if (found) {
    Took(*found);
  }
  return found;
}

CreateTarget Search::CreateIn(const SchemaPlace& in) const {
  if (in.IsRemote()) {
    Use(*in.server, AclMode::Usage);
    return {.server = in.server, .remote_schema = std::string{in.name}};
  }
  if (IsBuiltin(in.schema->header.oid)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("permission denied to create \"", in.name, ".",
              _name.name.GetIdentifierName(), "\""),
      ERR_DETAIL("System catalog modifications are currently disallowed."));
  }
  if (in.directory) {
    ThrowRemoteCannot(*in.server, "create objects");
  }
  Use(*in.schema, AclMode::Create);
  return {.schema = in.schema->header.oid};
}

CreateTarget Search::CreateInTemporary() const {
  const auto& login = _view.Find(_context.Session().LoggedIn().database);
  if (login && !Check(_view, Privileges(), *login, AclMode::CreateTemp)) {
    PrivilegeCheck{PrivilegeCheck::Denial::NoTemporaryObjects, login.get()}
      .Require();
  }
  return {.schema = _view.TemporarySchema(), .temporary = true};
}

CreateTarget Search::WhereToCreate(bool temporary) {
  if (_name.IsQualified()) {
    if (_name.temporary && _name.schema.empty()) {
      return CreateInTemporary();
    }
    const auto found = Named(_name.schema);
    if (!found) {
      Throw(NameSet::Schemas,
            absl::StrCat(_name.place.GetIdentifierName(),
                         _name.place.empty() ? "" : ".",
                         _name.schema.GetIdentifierName()),
            WhyMissing(NameSet::Schemas, _name.schema));
    }
    if (temporary && !IsSession(found->place)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                      ERR_MSG("cannot create temporary relation in "
                              "non-temporary schema"));
    }
    return CreateIn(*found);
  }
  if (temporary) {
    return CreateInTemporary();
  }
  if (_scope.path) {
    for (const auto& entry : _scope.path->entries) {
      if (entry.type == PathEntry::Type::Temporary) {
        return CreateInTemporary();
      }
      if (const auto found = OfEntry(entry)) {
        return CreateIn(*found);
      }
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
                  ERR_MSG("no schema has been selected to create in"));
}

bool Search::LeadsTo(Oid schema, NameSet set, std::string_view key) {
  bool leads = false;
  ForEachSchema(set, [&](const SchemaPlace& in) {
    if (in.IsRemote()) {
      return true;
    }
    const auto oid = in.schema->header.oid;
    leads = oid == schema;
    return leads || Probe(*in.version, {oid, set, key});
  });
  return leads;
}

bool Search::LeadsTo(const Object& place) {
  const auto found = PlaceNamed(place.header.name, false);
  return found && found->header.oid == place.header.oid;
}

void Search::Compare(const CatalogVersion& version, Oid scope, NameSet set,
                     Similar& best) const {
  const auto written = absl::AsciiStrToLower(_name.name.GetIdentifierName());
  double score = 0;
  ObjectPtr closest;
  version.ForEachIn(
    scope, set, [&](std::string_view name, const ObjectPtr& object) {
      const auto similarity = duckdb::StringUtil::SimilarityRating(
        absl::AsciiStrToLower(name), written);
      if (similarity > score && _names.Sees(*object)) {
        score = similarity;
        closest = object;
      }
    });
  if (!closest || score < best.score) {
    return;
  }
  if (score > best.score) {
    best = {.score = score};
  }
  best.objects.push_back(std::move(closest));
}

std::string Search::Suggestions(NameSet set, bool only_same) {
  static constexpr double kSame = 1.0;
  static constexpr double kPenaltyOffPath = 0.2;
  Similar near;
  Similar far;
  switch (set) {
    using enum NameSet;
    case Places:
      Compare(_view.Session(), 0, set, near);
      Compare(_view.Stored(), 0, set, near);
      break;
    case Schemas:
      Compare(_view.VersionOf(_scope.place), _scope.place, set, near);
      break;
    case Relations:
    case Types:
    case Functions:
    case Dictionaries:
    case Jobs: {
      irs::containers::FlatHashSet<Oid> searched;
      auto place = _scope.place;
      ForEachSchema(set, [&](const SchemaPlace& in) {
        if (in.version && !in.directory) {
          const auto schema = in.schema->header.oid;
          searched.insert(schema);
          Compare(*in.version, schema, set, near);
        }
        if (!_name.place.empty()) {
          place = in.place;
        }
        return false;
      });
      auto left =
        duckdb::Settings::Get<duckdb::CatalogErrorMaxSchemasSetting>(_context);
      const auto& version = _view.VersionOf(place);
      version.ForEachIn(
        place, Schemas, [&](std::string_view, const ObjectPtr& schema) {
          const auto oid = schema->header.oid;
          if (left != 0 && !searched.contains(oid) && _names.Sees(*schema)) {
            --left;
            Compare(version, oid, set, far);
          }
        });
      break;
    }
    default:
      return {};
  }
  auto& best = far.score == kSame || far.score - kPenaltyOffPath > near.score
                 ? far
                 : near;
  if (best.objects.empty() || (only_same && best.score != kSame)) {
    return {};
  }
  std::vector<std::string> names;
  names.reserve(best.objects.size());
  for (const auto& object : best.objects) {
    auto name = _names.NameFor(*object);
    names.push_back(name.contains('"') ? std::move(name)
                                       : absl::StrCat("\"", name, "\""));
  }
  absl::c_sort(names);
  names.erase(std::ranges::unique(names).begin(), names.end());
  auto last = std::move(names.back());
  names.pop_back();
  return absl::StrCat("Did you mean ", absl::StrJoin(names, ", "),
                      names.empty() ? "" : " or ", last, "?");
}

Reason Search::WhyMissing(NameSet set, std::string_view schema) {
  if (_missing == Missing::Place) {
    return {
      .detail = absl::StrCat("There is no database or server \"",
                             _name.place.GetIdentifierName(), "\" here."),
      .hint = std::string{kAttachmentHint},
    };
  }
  if (!_name.place.empty()) {
    const auto place = PlaceNamed(_name.place, _name.temporary);
    return {.detail = absl::StrCat("There is no schema \"", schema, "\" in ",
                                   PlaceNoun(*place), " \"",
                                   place->header.name, "\".")};
  }
  if (const auto place = PlaceNamed(schema, _name.temporary)) {
    std::string inside{kPublicSchema};
    if (place->header.kind == Kind::Server) {
      const auto namespace_path = DefaultNamespaceOf(*place);
      inside = namespace_path && !namespace_path->empty()
                 ? namespace_path->front()
                 : "schema";
    }
    return {.hint = absl::StrCat(
              "\"", schema, "\" is a ", PlaceNoun(*place),
              ". Write the schema too: ", _name.temporary ? "pg_temp." : "",
              duckdb::SQLIdentifier::ToString(schema), ".", inside,
              set == NameSet::Schemas
                ? ""
                : absl::StrCat(".", duckdb::SQLIdentifier::ToString(
                                      _name.name.GetIdentifierName())),
              ".")};
  }
  if (_scope.place == 0) {
    return {
      .detail = "This session has no current database.",
      .hint = "Create a database with CREATE DATABASE and choose it with USE.",
    };
  }
  if (set == NameSet::Schemas) {
    return {.hint = Suggestions(set, false)};
  }
  auto hint = Suggestions(set, true);
  return {
    .detail = absl::StrCat("There is no schema, server or database \"", schema,
                           "\" here."),
    .hint = hint.empty() ? std::string{kAttachmentHint} : std::move(hint),
  };
}

void Search::Throw(NameSet set, std::string_view written,
                   const Reason& reason) const {
  const auto text = TextOf(set);
  THROW_SQL_ERROR(
    ERR_CODE(text.code),
    ERR_MSG(text.noun, " \"", written, "\"",
            set == NameSet::Collations ? " for encoding \"UTF8\"" : "",
            " does not exist"),
    ERR_DETAIL(reason.detail), ERR_HINT(reason.hint),
    CURSOR_POS(_asked.location.CursorPosition()));
}

void Search::ThrowMissing(NameSet set) {
  Reason reason;
  if (_missing != Missing::Object) {
    reason = WhyMissing(set, set == NameSet::Schemas ? _name.name
                                                     : _name.schema);
  } else if (const auto& place = _view.Find(_scope.place);
             place && place->header.kind == Kind::Server &&
             !_name.IsQualified() &&
             (!_scope.path || _scope.path->entries.empty())) {
    reason.detail =
      absl::StrCat("Server \"", place->header.name,
                   "\" has no default schema, so the name needs its schema.");
  } else if (set == NameSet::Places) {
    reason.hint = Suggestions(set, true);
    if (reason.hint.empty()) {
      reason.hint = kAttachmentHint;
    }
  } else {
    reason.hint = Suggestions(set, false);
  }
  Throw(set, Joined(_name), reason);
}

}  // namespace

Lookup::Lookup(duckdb::ClientContext& context, const CatalogView& view,
               NameScope scope, Acting acting)
  : _context{context},
    _view{view},
    _scope{std::move(scope)},
    _acting{acting} {
  if (!_acting.current_user) {
    _acting.current_user = &context.Role();
  }
  if (!_acting.lookups) {
    _acting.lookups = _acting.current_user;
  }
  if (!_acting.privileges) {
    _acting.privileges = _acting.current_user;
  }
}

std::optional<Relation> Lookup::FindRelation(const Asked& asked) const {
  return Search{_context, *this, asked}.FindRelation();
}

Relation Lookup::GetRelation(const Asked& asked) const {
  Search search{_context, *this, asked};
  if (auto found = search.FindRelation()) {
    return std::move(*found);
  }
  search.ThrowMissing(NameSet::Relations);
}

ObjectPtr Lookup::Find(NameSet set, const Asked& asked) const {
  return Search{_context, *this, asked}.Find(set);
}

ObjectPtr Lookup::Get(NameSet set, const Asked& asked) const {
  Search search{_context, *this, asked};
  if (auto found = search.Find(set)) {
    return found;
  }
  search.ThrowMissing(set);
}

std::vector<ObjectPtr> Lookup::FindFunctions(
  const Asked& asked, const ArgumentNames& arguments) const {
  return Search{_context, *this, asked}.FindFunctions(arguments);
}

std::vector<ObjectPtr> Lookup::GetFunctions(
  const Asked& asked, const ArgumentNames& arguments) const {
  Search search{_context, *this, asked};
  if (auto found = search.FindFunctions(arguments); !found.empty()) {
    return found;
  }
  search.ThrowMissing(NameSet::Functions);
}

ObjectPtr Lookup::FindSchema(const Asked& asked) const {
  return Find(NameSet::Schemas, asked);
}

ObjectPtr Lookup::GetSchema(const Asked& asked) const {
  return Get(NameSet::Schemas, asked);
}

ObjectPtr Lookup::FindPlace(const Asked& asked) const {
  return Find(NameSet::Places, asked);
}

ObjectPtr Lookup::GetPlace(const Asked& asked) const {
  return Get(NameSet::Places, asked);
}

CreateTarget Lookup::WhereToCreate(const Asked& asked, bool temporary) const {
  return Search{_context, *this, asked}.WhereToCreate(temporary);
}

Oid Lookup::SchemaToCreateIn(const Asked& asked, bool temporary) const {
  const auto target = WhereToCreate(asked, temporary);
  if (target.server) {
    ThrowRemoteCannot(*target.server,
                      absl::StrCat("create \"", Joined(asked.name), "\""));
  }
  return target.schema;
}

bool Lookup::Sees(const Object& object) const {
  return (_scope.place != 0 && object.header.oid == _scope.place) ||
         catalog::Sees(_view, *_acting.lookups, object);
}

std::string Lookup::NameFor(const Object& object) const {
  const auto& header = object.header;
  const duckdb::QualifiedName name{duckdb::Identifier{header.name}};
  const Asked asked{.name = name};
  Search search{_context, *this, asked};
  const auto set = SetOf(header.kind);
  const bool leads = [&] {
    switch (set) {
      using enum NameSet;
      case Relations:
      case Types:
      case Dictionaries:
      case Jobs:
        return search.LeadsTo(_view.SchemaOf(object), set, header.name);
      case Functions:
        return search.LeadsTo(header.parent, set,
                              NamesOf(object, 0).front().key.name);
      case Places:
        return search.LeadsTo(object);
      default:
        return false;
    }
  }();
  return leads ? duckdb::SQLIdentifier::ToString(header.name)
               : Printer{_view, _scope.place}.Name(object);
}

std::string Lookup::NameFor(Oid schema, NameSet set,
                            std::string_view name) const {
  const duckdb::QualifiedName written{duckdb::Identifier{name}};
  const Asked asked{.name = written};
  auto quoted = duckdb::SQLIdentifier::ToString(name);
  return Search{_context, *this, asked}.LeadsTo(schema, set, name)
           ? quoted
           : absl::StrCat(
               Printer{_view, _scope.place}.Name(_view.Get(schema)), ".",
               quoted);
}

Lookup SessionLookup(duckdb::ClientContext& context) {
  const auto& session = context.Session();
  return {
    context,
    context.View(),
    {
      .place = session.Place(),
      .path = session.Path(),
      .user_schema_role = session.CurrentRole(),
    },
    {},
  };
}

Lookup RunLookup(duckdb::ClientContext& context, const RunScope* scope) {
  if (!scope) {
    return SessionLookup(context);
  }
  const auto& role = context.Role(scope->role);
  return {
    context,
    context.View(),
    scope->names,
    {
      .lookups = &role,
      .privileges = &role,
      .current_user = &role,
      .security_definer = scope->security_definer,
    },
  };
}

}  // namespace sdb::catalog
