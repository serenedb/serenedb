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

#include "server/catalog/lookup.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/instance_directory.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/catalog/types/oids.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::catalog {
namespace {

constexpr double kSame = 1.0;

struct Similar {
  void Add(double similarity, std::string name) {
    if (similarity > score) {
      score = similarity;
      names.clear();
    }
    names.push_back(std::move(name));
  }

  double score = 0;
  std::vector<std::string> names;
};

struct Reason {
  std::string detail;
  std::string hint;
};

std::span<const PathEntry> EntriesOf(const NameScope& scope) noexcept {
  if (!scope.path) {
    return {};
  }
  return scope.path->entries;
}

bool IsBuiltinEntry(const PathEntry& entry) noexcept {
  return entry.type == PathEntry::Type::Schema && entry.place.empty() &&
         entry.schema == irs::StaticStrings::kPgCatalogSchema;
}

bool IsTemporaryEntry(const PathEntry& entry) noexcept {
  return entry.type == PathEntry::Type::Temporary;
}

AclMode RightToEnter(const Object& place) noexcept {
  return place.header.kind == Kind::Server ? AclMode::Usage : AclMode::Connect;
}

bool IsOnlyOurs(const Object& type) noexcept {
  const auto oid = type.header.oid;
  return IsBuiltin(oid) && oid >= static_cast<Oid>(irs::pg::kMinSystem);
}

bool Takes(const duckdb::FunctionSignature& signature,
           const ArgumentNames& arguments) {
  return signature.GetRequiredParameterCount() <= arguments.count &&
         (signature.GetArgs() || arguments.count - arguments.names.size() <=
                                   signature.GetPositionalParameterCount()) &&
         (signature.GetKwargs() ||
          absl::c_all_of(arguments.names, [&](std::string_view name) {
            return signature.GetParameterIndexByName(name).IsValid();
          }));
}

bool IsSameCatalogType(const duckdb::LogicalType& a,
                       const duckdb::LogicalType& b) {
  return a == b || (a.IsComplete() && b.IsComplete() &&
                    irs::pg::CatalogTypeOid(a) == irs::pg::CatalogTypeOid(b));
}

bool HasTypes(const duckdb::FunctionSignature& signature,
              std::span<const duckdb::LogicalType> types) {
  size_t next = 0;
  for (const auto& parameter : signature.GetParameters()) {
    if (parameter.IsVariadic()) {
      continue;
    }
    if (next == types.size() ||
        !IsSameCatalogType(parameter.GetType(), types[next])) {
      return false;
    }
    ++next;
  }
  return next == types.size();
}

bool IsProcedureOf(const Object& function,
                   std::span<const duckdb::LogicalType> types) {
  if (function.header.kind != Kind::Function) {
    return false;
  }
  const auto& definition = function.As<FunctionDefinition>();
  return definition.type == FunctionDefinition::Type::Procedure &&
         absl::c_equal(
           definition.parameters, types,
           [](const Parameter& parameter, const duckdb::LogicalType& type) {
             return parameter.type && IsSameCatalogType(*parameter.type, type);
           });
}

template<typename Fits>
bool AnyOverload(const Object& builtin, Fits&& fits) {
  return irs::Resolve<BuiltinFunctionAxis>(
    builtin.header.kind, [&]<typename D> {
      return absl::c_any_of(
        builtin.As<D>().functions.functions,
        [&](const auto& overload) { return fits(overload->GetSignature()); });
    });
}

bool Takes(const Object& function, const ArgumentNames& arguments) {
  if (arguments.count == ArgumentNames::kUnknown) {
    return true;
  }
  if (const auto* own = function.If<FunctionDefinition>()) {
    return PlacesOf(*own, arguments).has_value();
  }
  return AnyOverload(function, [&](const duckdb::FunctionSignature& signature) {
    return Takes(signature, arguments);
  });
}

bool IsHidden(const Object& function, std::span<const Object* const> earlier,
              const ArgumentNames& arguments) {
  const auto* own = function.If<FunctionDefinition>();
  return own && absl::c_any_of(earlier, [&](const Object* other) {
           const auto* before = other->If<FunctionDefinition>();
           return before &&
                  FunctionName({}, before->parameters) ==
                    FunctionName({}, own->parameters) &&
                  Takes(*other, arguments);
         });
}

class Search final {
 public:
  Search(ConnectionContext& context, const Lookup& names, PathSchemas& on_path,
         const Asked& asked) noexcept
    : _context{context},
      _names{names},
      _view{names.View()},
      _scope{names.Scope()},
      _on_path{on_path},
      _asked{asked},
      _name{asked.name} {}

  std::optional<Relation> FindRelation();
  Relation GetRelation(const duckdb::Reference& reference);
  const Object* Find(NameSet set);
  NamedType FindType();
  Functions FindFunctions(const ArgumentNames& arguments);
  std::vector<const Constraint*> GetConstraints();
  std::vector<SchemaOnPath> SchemasOnPath(bool implicit);
  CreateTarget WhereToCreate(bool temporary);
  WayToSchema WayTo(Oid schema, NameSet set);
  bool LeadsTo(Oid schema, NameSet set, std::string_view key);
  bool LeadsTo(const Object& object, Oid part);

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

  bool Sees(const Object& object) const;
  template<typename Find>
  bool FindOrIgnoreCase(Find&& find);
  std::string_view OtherSpelling(const CatalogVersion& version, Oid scope,
                                 NameSet set, std::string_view written) const;
  const Object* Probe(const CatalogVersion& version, const NameView& name,
                      Oid* part = nullptr);
  const Object* PlaceNamed(std::string_view name, bool temporary);
  const Object* CurrentPlace() const;
  void Entered(const Object& place) const;
  void RequireCurrentPlace() const;
  std::optional<SchemaPlace> Temporary();
  SchemaPlace PgCatalog() const;
  std::optional<SchemaPlace> Builtin(std::string_view name, Oid place) const;
  std::optional<SchemaPlace> SchemaIn(const Object& place,
                                      std::string_view name,
                                      bool may_be_builtin = true);
  std::optional<SchemaPlace> InCurrentPlace(std::string_view name);
  std::optional<SchemaPlace> OfEntry(const PathEntry& entry);
  const std::optional<SchemaPlace>& OnPath(size_t index);
  std::optional<SchemaPlace> Named(std::string_view schema);
  std::optional<SchemaPlace> Written();
  PrivilegeCheck Usable(const SchemaPlace& in) const;

  template<typename Visit>
  void ForEachSchema(NameSet set, Visit&& visit);

  std::optional<Relation> RelationIn(const SchemaPlace& in);
  void RefuseTimeTravel() const;
  const Object* ObjectIn(const SchemaPlace& in, NameSet set);
  NamedType ProbeType(const CatalogVersion& version, Oid schema,
                      std::string_view name);
  NamedType TypeIn(const SchemaPlace& in);
  NamedType FindTypeOnce();
  const Object* FindOnce(NameSet set);
  const Object* FindRelationObject();
  const Object* FindSchema();
  const Object* FindPlace();
  Functions FindFunctionsOnce(const ArgumentNames& arguments);
  Functions FindExactly(std::span<const duckdb::LogicalType> types);
  const Object* BuiltinObject(NameSet set) const;
  void Use(const Object& object, AclMode use) const;
  void UseServer(const Object& server) const {
    if (_asked.use != AclMode::NoRights) {
      Use(server, AclMode::Usage);
    }
  }
  void Took(const Object& object) const;

  CreateTarget CreateIn(const SchemaPlace& in) const;
  CreateTarget CreateInTemporary() const;

  void Compare(const CatalogVersion& version, Oid scope, NameSet set,
               std::string_view written, Similar& best) const;
  void Compare(const SchemaPlace& in, NameSet set, std::string_view written,
               Similar& best) const;
  std::string Suggestions(NameSet set, std::string_view written,
                          bool only_same);
  Reason WhyMissing(NameSet set, std::string_view schema);
  [[noreturn]] void Throw(NameSet set, std::string_view written,
                          const Reason& reason) const;

  ConnectionContext& _context;
  const Lookup& _names;
  const CatalogView& _view;
  const NameScope& _scope;
  PathSchemas& _on_path;
  const Asked& _asked;
  const duckdb::QualifiedName& _name;
  Missing _missing = Missing::Object;
  bool _any_case = false;
};

void Search::Use(const Object& object, AclMode use) const {
  if (use == AclMode::NoRights) {
    return;
  }
  Check(_view, Privileges(), object, use).Require();
  if (auto* uses = _context.Uses()) {
    uses->NoteRight(Privileges(), object, use);
  }
}

void Search::Took(const Object& object) const {
  if (auto* uses = _context.Uses()) {
    uses->NoteObject(object);
  }
  Use(object, _asked.use);
}

bool Search::Sees(const Object& object) const {
  const bool sees = _names.Sees(object);
  if (auto* uses = !sees ? _context.Uses() : nullptr) {
    uses->NoteMissing(Lookups(), object, AclMode::See);
  }
  return sees;
}

template<typename Find>
bool Search::FindOrIgnoreCase(Find&& find) {
  if (find()) {
    return true;
  }
  if (!_asked.any_case) {
    return false;
  }
  _any_case = true;
  _missing = Missing::Object;
  return find();
}

std::string_view Search::OtherSpelling(const CatalogVersion& version, Oid scope,
                                       NameSet set,
                                       std::string_view written) const {
  std::string_view found;
  bool is_exact = false;
  bool is_ambiguous = false;
  version.ForEachNameIn(scope, set, [&](std::string_view name, Oid oid) {
    if (is_exact || name == found || !absl::EqualsIgnoreCase(name, written) ||
        !Sees(*version.Find(oid))) {
      return;
    }
    is_exact = name == written;
    is_ambiguous |= !found.empty();
    found = name;
  });
  return is_ambiguous && !is_exact ? std::string_view{} : found;
}

const Object* Search::Probe(const CatalogVersion& version, const NameView& name,
                            Oid* part) {
  auto oid = version.Find(name);
  if (oid == 0 && _any_case) {
    if (const auto other =
          OtherSpelling(version, name.scope, name.set, name.name);
        !other.empty()) {
      return Probe(version, {name.scope, name.set, other}, part);
    }
  }
  const Object* found = nullptr;
  if (oid != 0) {
    found = version.Find(oid).get();
    if (!found) {
      found = version.Find(version.ObjectOfPart(oid)).get();
      if (part) {
        *part = oid;
      }
    }
    if (!Sees(*found)) {
      found = nullptr;
    }
  }
  if (auto* uses = _context.Uses()) {
    uses->NoteName(version, name, oid);
  }
  return found;
}

const Object* Search::PlaceNamed(std::string_view name, bool temporary) {
  const NameView key{0, NameSet::Places, name};
  const auto* found = [&] {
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
    const auto* in_first = Probe(*first, key);
    return in_first ? in_first : Probe(*second, key);
  }();
  if (found) {
    Entered(*found);
  }
  return found;
}

const Object* Search::CurrentPlace() const {
  const auto& place = _view.Find(_scope.place);
  if (!place || !Sees(*place)) {
    return nullptr;
  }
  Entered(*place);
  return place.get();
}

void Search::Entered(const Object& place) const {
  if (auto* uses = _context.Uses();
      uses && place.header.oid != _context.Session().LoggedIn().database) {
    uses->NoteRight(Lookups(), place, RightToEnter(place));
  }
}

void Search::RequireCurrentPlace() const {
  if (!_name.place.empty() || _name.temporary || CurrentPlace()) {
    return;
  }
  if (const auto& place = _view.Find(_scope.place)) {
    Check(_view, Lookups(), *place, RightToEnter(*place)).Require();
  }
}

std::optional<SchemaPlace> Search::Temporary() {
  const auto& session = _view.Session();
  const NameView key{0, NameSet::Schemas, kTemporarySchema};
  const auto oid = session.Find(key);
  if (auto* uses = _context.Uses()) {
    uses->NoteName(session, key, oid);
  }
  if (oid == 0) {
    return std::nullopt;
  }
  return SchemaPlace{
    .version = &session,
    .schema = session.Find(oid).get(),
    .name = kTemporarySchema,
  };
}

SchemaPlace Search::PgCatalog() const {
  const auto& version = Builtins::Get().Version();
  return {
    .version = &version,
    .schema = version.Find(static_cast<Oid>(irs::pg::kPgCatalogSchema)).get(),
    .name = irs::StaticStrings::kPgCatalogSchema,
    .place = _scope.place,
  };
}

std::optional<SchemaPlace> Search::Builtin(std::string_view name,
                                           Oid place) const {
  const auto& builtins = Builtins::Get();
  const auto* schema = builtins.Find(NameSet::Schemas, name);
  if (!schema && _any_case) {
    schema = builtins.Find(NameSet::Schemas, absl::AsciiStrToLower(name));
  }
  if (!schema) {
    return std::nullopt;
  }
  return SchemaPlace{
    .version = &builtins.Version(),
    .schema = schema,
    .name = schema->header.name,
    .place = place,
  };
}

std::optional<SchemaPlace> Search::SchemaIn(const Object& place,
                                            std::string_view name,
                                            bool may_be_builtin) {
  const auto oid = place.header.oid;
  SchemaPlace found{.name = name, .place = oid};
  if (place.header.kind == Kind::Server) {
    found.server = &place;
    if (auto* uses = _context.Uses()) {
      uses->NoteObject(place);
    }
    if (SourceKindOf(place).make) {
      return found;
    }
    found.directory = &_context.Transaction().Directory(_context, place);
  }
  if (may_be_builtin) {
    if (auto builtin = Builtin(name, oid)) {
      builtin->server = found.server;
      builtin->directory = found.directory;
      return builtin;
    }
  }
  found.version = found.directory ? (*found.directory)->Version().get()
                                  : &_view.VersionOf(oid);
  found.schema = Probe(*found.version, {oid, NameSet::Schemas, name});
  if (!found.schema) {
    return std::nullopt;
  }
  found.name = found.schema->header.name;
  return found;
}

std::optional<SchemaPlace> Search::InCurrentPlace(std::string_view name) {
  if (auto builtin = Builtin(name, _scope.place)) {
    return builtin;
  }
  const auto* place = CurrentPlace();
  return place ? SchemaIn(*place, name, false) : std::nullopt;
}

PrivilegeCheck Search::Usable(const SchemaPlace& in) const {
  const auto& object = in.server ? *in.server : *in.schema;
  if (!in.server && (in.place == 0 || IsBuiltin(object.header.oid))) {
    return {};
  }
  auto check = Check(_view, Lookups(), object, AclMode::Usage);
  if (auto* uses = _context.Uses()) {
    if (check) {
      uses->NoteRight(Lookups(), object, AclMode::Usage);
    } else {
      uses->NoteMissing(Lookups(), object, AclMode::Usage);
    }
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
  auto found = [&] -> std::optional<SchemaPlace> {
    if (entry.place.empty()) {
      return InCurrentPlace(schema);
    }
    const auto* place = PlaceNamed(entry.place, false);
    return place ? SchemaIn(*place, schema) : std::nullopt;
  }();
  return !found || Usable(*found) ? found : std::nullopt;
}

const std::optional<SchemaPlace>& Search::OnPath(size_t index) {
  const auto entries = EntriesOf(_scope);
  _on_path.reserve(entries.size());
  while (_on_path.size() <= index) {
    const auto& entry = entries[_on_path.size()];
    _on_path.push_back(IsTemporaryEntry(entry) ? std::nullopt : OfEntry(entry));
  }
  return _on_path[index];
}

std::optional<SchemaPlace> Search::Named(std::string_view schema) {
  const Object* place = nullptr;
  if (!_name.place.empty()) {
    place = PlaceNamed(_name.place, _name.temporary);
    if (!place) {
      _missing = Missing::Place;
      return std::nullopt;
    }
  } else if (schema.empty() || schema == kTemporarySchema) {
    return Temporary();
  }
  auto found = place             ? SchemaIn(*place, schema)
               : _name.temporary ? std::nullopt
                                 : InCurrentPlace(schema);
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
  const auto entries = EntriesOf(_scope);
  const auto temporary = [&] {
    if (!_scope.session_objects) {
      return false;
    }
    const auto own = Temporary();
    return own && visit(*own);
  };
  const bool temporary_last =
    set == NameSet::Functions || set == NameSet::Dictionaries;
  if (!temporary_last && absl::c_none_of(entries, IsTemporaryEntry) &&
      temporary()) {
    return;
  }
  if (absl::c_none_of(entries, IsBuiltinEntry) && visit(PgCatalog())) {
    return;
  }
  for (size_t i = 0; i != entries.size(); ++i) {
    if (IsTemporaryEntry(entries[i])) {
      if (!temporary_last && temporary()) {
        return;
      }
    } else if (const auto& found = OnPath(i); found && visit(*found)) {
      return;
    }
  }
  if (temporary_last) {
    temporary();
  }
}

void Search::RefuseTimeTravel() const {
  if (_asked.at) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("relation \"", absl::StrJoin(_name.Parts(), "."),
                            "\" does not support time travel"),
                    CURSOR_POS(_asked.location));
  }
}

std::optional<Relation> Search::RelationIn(const SchemaPlace& in) {
  const std::string_view name = _name.name;
  if (in.IsRemote()) {
    RemotePath path{std::string{in.name}, std::string{name}};
    if (_any_case &&
        !SpellRemote(_context, *in.server, NameSet::Relations, path)) {
      return std::nullopt;
    }
    const bool travels = !_asked.at || SourceKindOf(*in.server).time_travel;
    const auto& object =
      DescribeRemote(_context, *in.server, path, travels ? _asked.at : nullptr);
    if (!object) {
      return std::nullopt;
    }
    if (!travels) {
      ThrowRemoteCannot(*in.server, "read a table as of an earlier time");
    }
    UseServer(*in.server);
    return RemoteRelation{in.server, object};
  }
  Oid part = 0;
  const auto* object = Probe(
    *in.version, {in.schema->header.oid, NameSet::Relations, name}, &part);
  if (!object) {
    return std::nullopt;
  }
  RefuseTimeTravel();
  if (IsBuiltin(object->header.oid)) {
    Took(*object);
    return SystemRelation{object, in.place};
  }
  if (in.directory) {
    UseServer(*in.server);
  } else {
    Took(*object);
  }
  return LocalRelation{
    .version = in.version,
    .object = object,
    .part = part,
    .directory = in.directory ? *in.directory : nullptr,
  };
}

const Object* Search::ObjectIn(const SchemaPlace& in, NameSet set) {
  if (in.IsRemote()) {
    return nullptr;
  }
  const auto* found =
    Probe(*in.version, {in.schema->header.oid, set, _name.name});
  if (found && !in.directory) {
    Took(*found);
  }
  return found;
}

NamedType Search::ProbeType(const CatalogVersion& version, Oid schema,
                            std::string_view name) {
  if (const auto* found = Probe(version, {schema, NameSet::Types, name})) {
    return {.object = found};
  }
  ArrayNames known;
  for (const auto other : ElementNamesOf(name)) {
    const auto* element = Probe(version, {schema, NameSet::Types, other});
    if (!element) {
      continue;
    }
    const auto array = ArrayTypeName(version, *element, known);
    if (_any_case ? absl::EqualsIgnoreCase(array, name) : array == name) {
      return {.object = element, .array = true};
    }
  }
  return {};
}

NamedType Search::TypeIn(const SchemaPlace& in) {
  const std::string_view name = _name.name;
  if (in.IsRemote()) {
    RemotePath path{std::string{in.name}, std::string{name}};
    const bool spelled =
      !_any_case || SpellRemote(_context, *in.server, NameSet::Types, path);
    return {
      .object = spelled
                  ? FindRemoteObject(_context, *in.server, path, NameSet::Types)
                  : nullptr,
    };
  }
  const auto found = ProbeType(*in.version, in.schema->header.oid, name);
  if (found && !in.directory) {
    Took(*found.object);
  }
  return found;
}

NamedType Search::FindTypeOnce() {
  NamedType found;
  NamedType ours;
  ForEachSchema(NameSet::Types, [&](const SchemaPlace& in) {
    found = TypeIn(in);
    if (found && IsOnlyOurs(*found.object)) {
      ours = std::exchange(found, {});
    }
    return static_cast<bool>(found);
  });
  return found ? found : ours;
}

NamedType Search::FindType() {
  NamedType found;
  FindOrIgnoreCase([&] {
    found = FindTypeOnce();
    return static_cast<bool>(found);
  });
  return found;
}

const Object* Search::BuiltinObject(NameSet set) const {
  if (_name.temporary || !_name.place.empty() ||
      !(_name.schema.empty() ||
        _name.schema == irs::StaticStrings::kPgCatalogSchema)) {
    return nullptr;
  }
  return Builtins::Get().Find(set, _name.name);
}

std::optional<Relation> Search::FindRelation() {
  std::optional<Relation> found;
  FindOrIgnoreCase([&] {
    ForEachSchema(NameSet::Relations, [&](const SchemaPlace& in) {
      found = RelationIn(in);
      return static_cast<bool>(found);
    });
    return static_cast<bool>(found);
  });
  if (found && std::holds_alternative<SystemRelation>(*found)) {
    RequireCurrentPlace();
  }
  return found;
}

Relation Search::GetRelation(const duckdb::Reference& reference) {
  const auto found = [&] -> std::optional<Relation> {
    if (reference.builtin != Kind::None) {
      const auto in = Builtin(_name.schema, reference.oid);
      return in ? RelationIn(*in) : std::nullopt;
    }
    const auto* object = _view.Holding(reference.oid).get();
    if (!object) {
      return std::nullopt;
    }
    if (!reference.remote.empty()) {
      Use(*object, AclMode::Usage);
      const auto in = SchemaIn(*object, _name.schema);
      return in ? RelationIn(*in) : std::nullopt;
    }
    RefuseTimeTravel();
    Took(*object);
    const auto oid = object->header.oid;
    return LocalRelation{
      .version = &_view.VersionOf(oid),
      .object = object,
      .part = oid == reference.oid ? 0 : reference.oid,
    };
  }();
  if (!found) {
    Throw(NameSet::Relations, absl::StrJoin(_name.Parts(), "."), {});
  }
  return *found;
}

const Object* Search::FindRelationObject() {
  const Object* found = nullptr;
  ForEachSchema(NameSet::Relations, [&](const SchemaPlace& in) {
    const auto relation = RelationIn(in);
    if (!relation) {
      return false;
    }
    const auto* system = std::get_if<SystemRelation>(&*relation);
    if (in.server && !system) {
      ThrowRemoteCannot(
        *in.server,
        absl::StrCat("use relation \"", absl::StrJoin(_name.Parts(), "."),
                     "\" this way"));
    }
    found = system ? system->object : std::get<LocalRelation>(*relation).object;
    return true;
  });
  return found;
}

const Object* Search::Find(NameSet set) {
  const Object* found = nullptr;
  FindOrIgnoreCase([&] {
    found = FindOnce(set);
    return found;
  });
  return found;
}

const Object* Search::FindOnce(NameSet set) {
  const Object* found = nullptr;
  switch (set) {
    using enum NameSet;
    case Relations:
      return FindRelationObject();
    case Schemas:
      return FindSchema();
    case Places:
      return FindPlace();
    case Types: {
      const auto type = FindTypeOnce();
      return type.array ? nullptr : type.object;
    }
    case Dictionaries:
    case Jobs:
      ForEachSchema(set, [&](const SchemaPlace& in) {
        found = ObjectIn(in, set);
        return static_cast<bool>(found);
      });
      return found;
    case Subscriptions:
      found =
        Probe(_view.VersionOf(_scope.place), {_scope.place, set, _name.name});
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

Functions Search::FindFunctions(const ArgumentNames& arguments) {
  Functions found;
  FindOrIgnoreCase([&] {
    found = FindFunctionsOnce(arguments);
    return !found.empty();
  });
  return found;
}

Functions Search::FindFunctionsOnce(const ArgumentNames& arguments) {
  if (arguments.types) {
    return FindExactly(*arguments.types);
  }
  Functions found;
  Functions others;
  ForEachSchema(NameSet::Functions, [&](const SchemaPlace& in) {
    if (in.IsRemote()) {
      return false;
    }
    const auto schema = in.schema->header.oid;
    const auto before = found.size();
    const bool is_temporary = in.place == 0 && IsSession(schema);
    if (is_temporary && before != 0) {
      return false;
    }
    std::string_view name = _name.name;
    if (_any_case) {
      name = OtherSpelling(*in.version, schema, NameSet::Functions, name);
      if (name.empty()) {
        return false;
      }
    }
    if (auto* uses = _context.Uses()) {
      uses->NoteFunctions(*in.version, schema, name);
    }
    bool sees = false;
    bool takes = false;
    in.version->ForEachFunction(schema, name, [&](const ObjectPtr& function) {
      sees = sees || Sees(*function);
      takes = takes || Takes(*function, arguments);
      if (!IsHidden(*function, std::span{found}.first(before), arguments)) {
        found.push_back(function.get());
      }
    });
    if (!sees) {
      found.resize(before);
      return false;
    }
    if (!takes) {
      if (others.empty()) {
        others.assign(found.begin() + static_cast<ptrdiff_t>(before),
                      found.end());
      }
      found.resize(before);
      return false;
    }
    return Lookups().IsSystem();
  });
  return found.empty() ? std::move(others) : std::move(found);
}

Functions Search::FindExactly(std::span<const duckdb::LogicalType> types) {
  const auto key = FunctionName(_name.name.GetIdentifierName(), types);
  Functions found;
  ForEachSchema(NameSet::Functions, [&](const SchemaPlace& in) {
    if (in.IsRemote()) {
      return false;
    }
    const auto schema = in.schema->header.oid;
    if (const auto* own =
          Probe(*in.version, {schema, NameSet::Functions, key})) {
      found.push_back(own);
    } else if (IsBuiltin(schema)) {
      in.version->ForEachFunction(
        schema, _name.name, [&](const ObjectPtr& function) {
          if (function->header.kind != Kind::Function &&
              AnyOverload(*function,
                          [&](const duckdb::FunctionSignature& signature) {
                            return HasTypes(signature, types);
                          })) {
            found.push_back(function.get());
          }
        });
    } else {
      if (auto* uses = _context.Uses()) {
        uses->NoteFunctions(*in.version, schema, _name.name);
      }
      in.version->ForEachFunction(
        schema, _name.name, [&](const ObjectPtr& function) {
          if (IsProcedureOf(*function, types) && Sees(*function)) {
            found.push_back(function.get());
          }
        });
    }
    return !found.empty();
  });
  return found;
}

const Object* Search::FindSchema() {
  const auto found = Named(_name.name);
  if (!found) {
    return nullptr;
  }
  if (found->IsRemote()) {
    Use(*found->server, AclMode::Usage);
    RemotePath path{std::string{found->name}};
    return !_any_case ||
               SpellRemote(_context, *found->server, NameSet::Schemas, path)
             ? FindRemoteObject(_context, *found->server, path,
                                NameSet::Schemas)
             : nullptr;
  }
  if (!found->directory) {
    Took(*found->schema);
  }
  return found->schema;
}

const Object* Search::FindPlace() {
  const auto* found = PlaceNamed(_name.name, _name.temporary);
  if (found) {
    Took(*found);
  }
  return found;
}

std::vector<SchemaOnPath> Search::SchemasOnPath(bool implicit) {
  const auto entries = EntriesOf(_scope);
  const bool has_temporary = _scope.session_objects && Temporary();
  std::vector<SchemaOnPath> schemas;
  const auto list = [&](Oid place, std::string_view name) {
    if (absl::c_none_of(schemas, [&](const SchemaOnPath& listed) {
          return listed.place == place && listed.name == name;
        })) {
      schemas.emplace_back(place, std::string{name});
    }
  };
  if (implicit && has_temporary && absl::c_none_of(entries, IsTemporaryEntry)) {
    list(0, kTemporarySchema);
  }
  if (implicit && absl::c_none_of(entries, IsBuiltinEntry)) {
    list(_scope.place, irs::StaticStrings::kPgCatalogSchema);
  }
  bool is_target = _scope.session_objects;
  for (size_t i = 0; i != entries.size(); ++i) {
    if (IsTemporaryEntry(entries[i])) {
      if (has_temporary || is_target) {
        list(0, kTemporarySchema);
      }
      is_target = false;
    } else if (const auto found = OnPath(i)) {
      list(found->place, found->name);
      is_target = false;
    }
  }
  return schemas;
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
  const auto schema = in.schema->header.oid;
  return {.schema = schema, .temporary = IsSession(schema)};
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
      RequireCurrentPlace();
      auto reason = WhyMissing(NameSet::Schemas, _name.schema);
      if (reason.hint.empty() && _name.place.empty()) {
        reason.hint = kAttachmentHint;
      }
      Throw(NameSet::Schemas,
            absl::StrCat(_name.place.GetIdentifierName(),
                         _name.place.empty() ? "" : ".",
                         _name.schema.GetIdentifierName()),
            reason);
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
  const auto entries = EntriesOf(_scope);
  for (size_t i = 0; i != entries.size(); ++i) {
    if (IsTemporaryEntry(entries[i])) {
      return CreateInTemporary();
    }
    if (const auto found = OnPath(i)) {
      return CreateIn(*found);
    }
  }
  RequireCurrentPlace();
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
                  ERR_MSG("no schema has been selected to create in"));
}

WayToSchema Search::WayTo(Oid schema, NameSet set) {
  WayToSchema way{.schema = schema, .set = set};
  ForEachSchema(set, [&](const SchemaPlace& in) {
    if (in.IsRemote()) {
      return true;
    }
    const auto oid = in.schema->header.oid;
    way.leads = oid == schema;
    if (!way.leads) {
      way.before.push_back({.version = in.version, .schema = oid});
    }
    return way.leads;
  });
  return way;
}

bool Search::LeadsTo(Oid schema, NameSet set, std::string_view key) {
  const bool is_type = set == NameSet::Types;
  bool leads = false;
  ForEachSchema(set, [&](const SchemaPlace& in) {
    if (in.IsRemote()) {
      // the server may know the name, unless it can't have such objects
      leads = false;
      return set == NameSet::Relations ||
             (is_type && SourceKindOf(*in.server).dialect);
    }
    const auto oid = in.schema->header.oid;
    if (oid == schema && !is_type) {
      leads = true;
      return true;
    }
    const auto* found = is_type ? ProbeType(*in.version, oid, key).object
                                : Probe(*in.version, {oid, set, key});
    if (!found && oid != schema) {
      return false;
    }
    leads = oid == schema;
    return !(is_type && found && IsOnlyOurs(*found));
  });
  return leads;
}

bool Search::LeadsTo(const Object& object, Oid part) {
  const auto& header = object.header;
  if (IsPlace(header.kind)) {
    const auto* found = PlaceNamed(header.name, false);
    return found && found->header.oid == header.oid;
  }
  const auto schema = _view.SchemaOf(object);
  if (schema == 0) {
    return false;
  }
  if (IsBuiltin(header.oid) && SetOf(header.kind) == NameSet::Functions) {
    bool on_path = false;
    bool hidden = false;
    ForEachSchema(NameSet::Functions, [&](const SchemaPlace& in) {
      if (in.IsRemote()) {
        return false;
      }
      const auto oid = in.schema->header.oid;
      if (oid == schema) {
        on_path = true;
        return true;
      }
      in.version->ForEachFunction(oid, header.name,
                                  [&](const ObjectPtr&) { hidden = true; });
      return hidden;
    });
    return on_path && !hidden;
  }
  if (const auto* function = object.If<FunctionDefinition>()) {
    std::vector<duckdb::LogicalType> types;
    types.reserve(function->parameters.size());
    for (const auto& parameter : function->parameters) {
      if (parameter.IsInput()) {
        types.push_back(parameter.type.value_or(duckdb::LogicalType::UNKNOWN));
      }
    }
    const auto found = FindExactly(types);
    return !found.empty() && found.front()->header.oid == header.oid;
  }
  const auto names = NamesOf(object, schema);
  const auto oid = part == 0 ? header.oid : part;
  const auto it = absl::c_find_if(
    names, [&](const ObjectName& name) { return name.oid == oid; });
  return it != names.end() && LeadsTo(schema, it->key.set, it->key.name);
}

void Search::Compare(const CatalogVersion& version, Oid scope, NameSet set,
                     std::string_view written, Similar& best) const {
  double score = 0;
  const Object* closest = nullptr;
  version.ForEachIn(
    scope, set, [&](std::string_view name, const ObjectPtr& object) {
      const auto similarity = irs::JaroSimilarity(
        irs::JaroMetric::JaroWinkler, irs::TextUnit::Character,
        absl::AsciiStrToLower(name), written, std::max(score, best.score));
      if (similarity < score || similarity == 0 || !_names.Sees(*object)) {
        return;
      }
      if (similarity == kSame) {
        best.Add(similarity, _names.NameFor(*object));
        closest = nullptr;
      } else if (similarity > score) {
        closest = object.get();
      }
      score = similarity;
    });
  if (closest && score >= best.score) {
    best.Add(score, _names.NameFor(*closest));
  }
}

void Search::Compare(const SchemaPlace& in, NameSet set,
                     std::string_view written, Similar& best) const {
  double score = 0;
  std::string closest;
  const auto& state =
    _context.Transaction().Remote(_context, *in.server).State();
  ForEachKnownRemote(state, set, in.name, [&](std::string_view name) {
    const auto similarity = irs::JaroSimilarity(
      irs::JaroMetric::JaroWinkler, irs::TextUnit::Character,
      absl::AsciiStrToLower(name), written, std::max(score, best.score));
    if (similarity > score || (similarity == score && name < closest)) {
      score = similarity;
      closest = name;
    }
  });
  if (score == 0 || score < best.score) {
    return;
  }
  auto parts = _name.Parts();
  parts.back() = duckdb::Identifier{closest};
  best.Add(score, absl::StrJoin(parts, ".",
                                [](std::string* out, std::string_view part) {
                                  *out += duckdb::SQLIdentifier::ToString(part);
                                }));
}

std::string Search::Suggestions(NameSet set, std::string_view written,
                                bool only_same) {
  static constexpr double kPenaltyOffPath = 0.2;
  const auto lowered = absl::AsciiStrToLower(written);
  const auto* current = CurrentPlace();
  auto place = current ? current->header.oid : 0;
  Similar near;
  Similar far;
  switch (set) {
    using enum NameSet;
    case Places:
      Compare(_view.Session(), 0, set, lowered, near);
      Compare(_view.Stored(), 0, set, lowered, near);
      break;
    case Schemas:
      Compare(_view.VersionOf(place), place, set, lowered, near);
      break;
    case Relations:
    case Types:
    case Functions:
    case Dictionaries:
    case Jobs:
    case Collations: {
      irs::containers::FlatHashSet<Oid> searched;
      ForEachSchema(set, [&](const SchemaPlace& in) {
        if (in.IsRemote()) {
          Compare(in, set, lowered, near);
        } else if (!in.directory) {
          const auto schema = in.schema->header.oid;
          searched.insert(schema);
          Compare(*in.version, schema, set, lowered, near);
        }
        if (!_name.place.empty()) {
          place = in.place;
        }
        return false;
      });
      if (place == 0) {
        break;
      }
      auto left =
        duckdb::Settings::Get<duckdb::CatalogErrorMaxSchemasSetting>(_context);
      const auto& version = _view.VersionOf(place);
      version.ForEachIn(
        place, Schemas, [&](std::string_view, const ObjectPtr& schema) {
          const auto oid = schema->header.oid;
          if (left != 0 && !searched.contains(oid) && _names.Sees(*schema)) {
            --left;
            Compare(version, oid, set, lowered, far);
          }
        });
      break;
    }
    default:
      return {};
  }
  auto& best =
    far.score == kSame || far.score - kPenaltyOffPath > near.score ? far : near;
  auto& names = best.names;
  if (names.empty() || (only_same && best.score != kSame)) {
    return {};
  }
  for (auto& name : names) {
    if (!name.contains('"')) {
      name = absl::StrCat("\"", name, "\"");
    }
  }
  irs::containers::SortUnique(names);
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
    const auto* place = PlaceNamed(_name.place, _name.temporary);
    return {.detail =
              absl::StrCat("There is no schema \"", schema, "\" in ",
                           NounOf(*place), " \"", place->header.name, "\".")};
  }
  if (const auto* place = PlaceNamed(schema, _name.temporary)) {
    std::string inside{kPublicSchema};
    if (place->header.kind == Kind::Server) {
      const auto namespace_path = DefaultNamespaceOf(_context, *place);
      inside = namespace_path && !namespace_path->empty()
                 ? namespace_path->front()
                 : "schema";
    }
    return {.hint = absl::StrCat(
              "\"", schema, "\" is a ", NounOf(*place),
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
    return {.hint = Suggestions(set, schema, true)};
  }
  auto hint = Suggestions(set, _name.name.GetIdentifierName(), true);
  return {
    .detail = absl::StrCat("There is no schema, server or database \"", schema,
                           "\" here."),
    .hint = hint.empty() ? std::string{kAttachmentHint} : std::move(hint),
  };
}

void Search::Throw(NameSet set, std::string_view written,
                   const Reason& reason) const {
  THROW_SQL_ERROR(
    ERR_CODE(MissingCodeOf(set)),
    ERR_MSG(NounOf(set), " \"", written, "\"",
            set == NameSet::Collations ? " for encoding \"UTF8\"" : "",
            " does not exist"),
    ERR_DETAIL(reason.detail), ERR_HINT(reason.hint),
    CURSOR_POS(_asked.location));
}

void Search::ThrowMissing(NameSet set) {
  if (set <= NameSet::Subscriptions) {
    RequireCurrentPlace();
  }
  Reason reason;
  if (_missing != Missing::Object) {
    reason =
      WhyMissing(set, set == NameSet::Schemas ? _name.name : _name.schema);
  } else if (const auto& place = _view.Find(_scope.place);
             place && place->header.kind == Kind::Server &&
             !_name.IsQualified() && EntriesOf(_scope).empty()) {
    reason.detail =
      absl::StrCat("Server \"", place->header.name,
                   "\" has no default schema, so the name needs its schema.");
  } else if (set == NameSet::Places) {
    reason.hint = Suggestions(set, _name.name.GetIdentifierName(), true);
    if (reason.hint.empty()) {
      reason.hint = kAttachmentHint;
    }
  } else {
    reason.hint = Suggestions(set, _name.name.GetIdentifierName(), false);
  }
  Throw(set, absl::StrJoin(_name.Parts(), "."), reason);
}

std::vector<const Constraint*> Search::GetConstraints() {
  const std::string_view wanted = _name.name;
  std::vector<const Constraint*> found;
  ForEachSchema(NameSet::Relations, [&](const SchemaPlace& in) {
    if (in.IsRemote() || in.directory) {
      return false;
    }
    in.version->ForEachIn(
      in.schema->header.oid, NameSet::Relations,
      [&](std::string_view name, const ObjectPtr& object) {
        const auto* table = object->If<TableDefinition>();
        if (!table || name != object->header.name || !Sees(*object)) {
          return;
        }
        for (const auto& constraint : table->constraints) {
          if (constraint.name == wanted) {
            found.push_back(&constraint);
          }
        }
      });
    return !found.empty();
  });
  if (!found.empty()) {
    return found;
  }
  if (_missing != Missing::Object) {
    Throw(NameSet::Schemas, _name.schema,
          WhyMissing(NameSet::Schemas, _name.schema));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                  ERR_MSG("constraint \"", wanted, "\" does not exist"));
}

Acting Complete(Acting acting, const duckdb::ClientContext& context) {
  if (!acting.current_user) {
    acting.current_user = &ConnectionContext::Get(context).Role();
  }
  if (!acting.lookups) {
    acting.lookups = acting.current_user;
  }
  if (!acting.privileges) {
    acting.privileges = acting.current_user;
  }
  return acting;
}

template<typename Takes>
std::optional<ArgumentPlaces> PlacesOf(const FunctionDefinition& function,
                                       const ArgumentNames& arguments,
                                       const Takes& takes) {
  const auto& parameters = function.parameters;
  const auto positional = arguments.count - arguments.names.size();
  ArgumentPlaces places(parameters.size(), kOmittedArgument);
  uint32_t argument = 0;
  for (size_t i = 0; i < places.size() && argument < positional; ++i) {
    if (takes(parameters[i])) {
      places[i] = argument++;
    }
  }
  if (argument < positional) {
    return {};
  }
  for (const auto name : arguments.names) {
    const auto match = duckdb::FindName(
      parameters, name, [&](const Parameter& parameter) -> std::string_view {
        return takes(parameter) ? std::string_view{parameter.name}
                                : std::string_view{};
      });
    if (!match || places[match.position] != kOmittedArgument) {
      return {};
    }
    places[match.position] = argument++;
  }
  for (size_t i = 0; i < places.size(); ++i) {
    if (places[i] == kOmittedArgument && takes(parameters[i]) &&
        !parameters[i].default_value) {
      return {};
    }
  }
  return places;
}

}  // namespace

std::optional<ArgumentPlaces> PlacesOf(const FunctionDefinition& function,
                                       const ArgumentNames& arguments) {
  if (function.type == FunctionDefinition::Type::Procedure) {
    auto places = PlacesOf(function, arguments, [](const Parameter& parameter) {
      return parameter.mode != Parameter::Mode::Table;
    });
    if (places) {
      return places;
    }
  }
  return PlacesOf(function, arguments, [](const Parameter& parameter) {
    return parameter.IsInput();
  });
}

Lookup::Lookup(duckdb::ClientContext& context, const CatalogView& view,
               NameScope scope, Acting acting)
  : _context{ConnectionContext::Get(context)},
    _view{view},
    _scope{std::move(scope)},
    _acting{Complete(acting, context)},
    _observer{view, *_acting.lookups} {}

std::optional<Relation> Lookup::FindRelation(const Asked& asked) const {
  return Search{_context, *this, _on_path, asked}.FindRelation();
}

Relation Lookup::GetRelation(const Asked& asked) const {
  Search search{_context, *this, _on_path, asked};
  if (auto found = search.FindRelation()) {
    return std::move(*found);
  }
  search.ThrowMissing(NameSet::Relations);
}

Relation Lookup::GetRelation(const duckdb::Reference& reference,
                             const duckdb::SeenRelation& seen,
                             duckdb::QueryLocation location,
                             const duckdb::BoundAtClause* at) const {
  const duckdb::QualifiedName name{seen.place, seen.schema, seen.name};
  const Asked asked{.name = name, .location = location, .at = at};
  return Search{_context, *this, _on_path, asked}.GetRelation(reference);
}

const Object* Lookup::Find(NameSet set, const Asked& asked) const {
  return Search{_context, *this, _on_path, asked}.Find(set);
}

const Object& Lookup::Get(NameSet set, const Asked& asked) const {
  Search search{_context, *this, _on_path, asked};
  if (const auto* found = search.Find(set)) {
    return *found;
  }
  search.ThrowMissing(set);
}

NamedType Lookup::FindType(const Asked& asked) const {
  return Search{_context, *this, _on_path, asked}.FindType();
}

NamedType Lookup::GetType(const Asked& asked) const {
  Search search{_context, *this, _on_path, asked};
  if (const auto found = search.FindType()) {
    return found;
  }
  search.ThrowMissing(NameSet::Types);
}

Functions Lookup::FindFunctions(const Asked& asked,
                                const ArgumentNames& arguments) const {
  return Search{_context, *this, _on_path, asked}.FindFunctions(arguments);
}

Functions Lookup::GetFunctions(const Asked& asked,
                               const ArgumentNames& arguments) const {
  Search search{_context, *this, _on_path, asked};
  if (auto found = search.FindFunctions(arguments); !found.empty()) {
    return found;
  }
  search.ThrowMissing(NameSet::Functions);
}

std::vector<const Constraint*> Lookup::GetConstraints(
  const Asked& asked) const {
  return Search{_context, *this, _on_path, asked}.GetConstraints();
}

std::vector<SchemaOnPath> Lookup::SchemasOnPath(bool implicit) const {
  const duckdb::QualifiedName name;
  return Search{_context, *this, _on_path, {.name = name}}.SchemasOnPath(
    implicit);
}

CreateTarget Lookup::WhereToCreate(const Asked& asked, bool temporary) const {
  return Search{_context, *this, _on_path, asked}.WhereToCreate(temporary);
}

bool Lookup::Sees(const Object& object) const {
  return object.header.oid == _context.Session().LoggedIn().database ||
         _observer.Sees(object);
}

bool Lookup::SeesPlaceOf(const Object& object) const {
  if (_acting.lookups->superuser) {
    return true;
  }
  const auto place = _view.PlaceOf(object);
  return place == 0 || Sees(_view.Get(place));
}

bool Lookup::LeadsTo(Oid schema, NameSet set, std::string_view key) const {
  const bool only_names = set != NameSet::Types && !_context.Uses();
  if (only_names && _way.schema == schema && _way.set == set &&
      (!_way.leads ||
       absl::c_none_of(_way.before, [&](const WayToSchema::Before& before) {
         return before.version->Find(NameView{before.schema, set, key}) != 0;
       }))) {
    return _way.leads;
  }
  const duckdb::QualifiedName name;
  Search search{_context, *this, _on_path, {.name = name}};
  if (only_names) {
    _way = search.WayTo(schema, set);
  }
  return search.LeadsTo(schema, set, key);
}

bool Lookup::LeadsTo(const Object& object, Oid part) const {
  const duckdb::QualifiedName name{duckdb::Identifier{object.header.name}};
  return Search{_context, *this, _on_path, {.name = name}}.LeadsTo(object,
                                                                   part);
}

std::string Lookup::NameFor(const Object& object) const {
  return Printer{*this}.Name(object);
}

std::string Lookup::NameFor(Oid schema, NameSet set,
                            std::string_view name) const {
  auto quoted = duckdb::SQLIdentifier::ToString(name);
  return LeadsTo(schema, set, name)
           ? quoted
           : absl::StrCat(Printer{_view, _scope.place}.Name(_view.Get(schema)),
                          ".", quoted);
}

Lookup SessionLookup(duckdb::ClientContext& context) {
  const auto& session = ConnectionContext::Get(context).Session();
  return {
    context,
    ConnectionContext::Get(context).View(),
    {
      .place = session.Place(),
      .path = session.Path(),
      .user_schema_role = session.CurrentRole(),
      .integer_division =
        duckdb::Settings::Get<duckdb::IntegerDivisionSetting>(context),
    },
    {},
  };
}

const RoleAccess& RunRole(const duckdb::ClientContext& context,
                          const RunScope* scope) {
  return scope ? ConnectionContext::Get(context).Role(scope->role,
                                                      scope->role_database)
               : ConnectionContext::Get(context).Role();
}

Lookup RunLookup(duckdb::ClientContext& context, const RunScope* scope) {
  if (!scope) {
    return SessionLookup(context);
  }
  const auto& role = RunRole(context, scope);
  return {
    context,
    ConnectionContext::Get(context).View(),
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
