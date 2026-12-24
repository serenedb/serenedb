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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <iresearch/common/vector/vector_iterator.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <optional>
#include <string>
#include <string_view>

#include "catalog/builtin.h"
#include "catalog/privileges.h"
#include "pg/catalog/builtin/builtin.h"
#include "pg/catalog/engine/builtin_functions.h"
#include "pg/catalog/functions/functions.h"
#include "pg/catalog/functions/pg_catalog/regproc.h"
#include "pg/catalog/oids.h"
#include "pg/catalog/utils/columns.h"
#include "pg/catalog/utils/lookup.h"
#include "pg/sql_utils.h"

using irs::pg::RegKind;
using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

struct ObjectIdentity {
  std::string type;
  std::optional<std::string> description;
  std::optional<std::string> schema;
  std::optional<std::string> name;
  std::optional<std::string> identity;
};

struct ObjectAddress {
  uint64_t classid;
  uint64_t objid;
  int32_t objsubid;
};

#include "pg/catalog/generated/object_classes.gen.inc"

ObjectIdentity Missing(std::string_view type) {
  return {.type = std::string{type}};
}

std::string_view NounOf(const Relation& relation) {
  if (relation.key) {
    return "index";
  }
  const auto& object = *relation.object;
  switch (object.header.kind) {
    case Kind::SystemTable:
      return SystemTableOf(object)->Sql().relkind == 'v' ? "view" : "table";
    case Kind::Type:
      return "composite type";
    default:
      return catalog::RightsOf(object.header.kind).noun;
  }
}

std::string SchemaNameOf(const Session& session, const Object& object) {
  const auto& view = session.View();
  return view.Get(view.SchemaOf(object)).header.name;
}

std::string QualifiedNameOf(const Session& session, const Object& object) {
  return QualifiedOutName(session, session.View().SchemaOf(object),
                          object.header.name);
}

std::string RelationText(const Session& session, const Relation& relation) {
  const auto oid =
    relation.key ? relation.key->index : relation.object->header.oid;
  return absl::StrCat(NounOf(relation), " ",
                      RegOut(session, RegKind::Class, oid));
}

std::optional<std::string> AttributeName(const Session& session,
                                         const Relation& relation,
                                         int32_t attnum) {
  if (attnum < 1) {
    return std::nullopt;
  }
  const auto at = [&](const auto& columns) {
    const auto index = static_cast<size_t>(attnum - 1);
    return index < columns.size()
             ? std::optional<std::string>{columns[index].name}
             : std::nullopt;
  };
  const auto& object = *relation.object;
  if (!relation.key) {
    if (const auto* table = object.If<catalog::TableDefinition>()) {
      return at(table->columns);
    }
    if (const auto* system = object.If<catalog::SystemTableDefinition>()) {
      return at(system->columns);
    }
    if (object.header.kind == Kind::View) {
      return at(ViewColumns(*session.context, object));
    }
  }
  return at(AttributesOf(*session.context, session.View(), relation));
}

ObjectIdentity IdentifyRelation(const Session& session, uint64_t oid,
                                int32_t attnum) {
  const auto relation = FindRelation(session, oid);
  if (!relation) {
    return Missing("relation");
  }
  const auto& object = *relation.object;
  const auto& name = relation.key ? relation.key->name : object.header.name;
  ObjectIdentity identity{
    .type = std::string{NounOf(relation)},
    .description = RelationText(session, relation),
    .schema = SchemaNameOf(session, object),
    .name = name,
    .identity =
      QualifiedOutName(session, session.View().SchemaOf(object), name),
  };
  if (attnum == 0) {
    return identity;
  }
  absl::StrAppend(&identity.type, " column");
  const auto column = AttributeName(session, relation, attnum);
  if (!column) {
    return Missing(identity.type);
  }
  identity.description =
    absl::StrCat("column ", *column, " of ", *identity.description);
  absl::StrAppend(&*identity.identity, ".", QuoteIdentifier(*column));
  return identity;
}

ObjectIdentity IdentifyFunction(const Session& session, uint64_t oid) {
  using Type = catalog::FunctionDefinition::Type;
  ObjectIdentity identity;
  if (const auto* builtin = BuiltinFunctions::Get().Find(oid)) {
    identity.type = builtin->kind == 'a' ? "aggregate" : "function";
    identity.schema = std::string{
      FindSystemObject(irs::pg::kSystemNamespaces, builtin->nsp)->name};
  } else if (const auto* function = FindShown(session, oid, Kind::Function)) {
    const auto type = function->As<catalog::FunctionDefinition>().type;
    identity.type = type == Type::Procedure ? "procedure" : "function";
    identity.schema = SchemaNameOf(session, *function);
  } else {
    return Missing("routine");
  }
  identity.description =
    absl::StrCat("function ", RegOut(session, RegKind::Procedure, oid));
  identity.identity = ProcIdentity(session, oid);
  return identity;
}

ObjectIdentity IdentifyType(const Session& session, uint64_t oid) {
  if (!TypeExists(session, oid)) {
    return Missing("type");
  }
  ObjectIdentity identity{
    .type = "type",
    .description = absl::StrCat("type ", RegOut(session, RegKind::Type, oid)),
    .identity = TypeIdentity(session, oid),
  };
  if (const auto* builtin = FindBuiltinType(static_cast<int64_t>(oid))) {
    identity.schema = std::string{
      FindSystemObject(irs::pg::kSystemNamespaces, builtin->nsp)->name};
    identity.name = std::string{builtin->name};
    return identity;
  }
  const auto& object = *FindShownOwner(session, oid);
  identity.schema = SchemaNameOf(session, object);
  identity.name =
    ArrayTypeOf(object) == oid
      ? ArrayTypeName(session.View().VersionOf(object.header.oid), object)
      : object.header.name;
  return identity;
}

ObjectIdentity IdentifyConstraint(const Session& session, uint64_t oid) {
  const auto* owner = FindShownOwner(session, oid);
  if (!owner) {
    return Missing("constraint");
  }
  const auto name = [&] -> std::optional<std::string_view> {
    if (const auto* table = owner->If<catalog::TableDefinition>()) {
      const auto* constraint = FindConstraint(*table, static_cast<Oid>(oid));
      return constraint ? std::optional<std::string_view>{constraint->name}
                        : std::nullopt;
    }
    const auto* type = owner->If<catalog::TypeDefinition>();
    return type ? DomainConstraintName(*type, static_cast<Oid>(oid))
                : std::nullopt;
  }();
  if (!name) {
    return Missing("constraint");
  }
  const bool domain = owner->header.kind == Kind::Type;
  return {
    .type = domain ? "domain constraint" : "table constraint",
    .description =
      domain ? absl::StrCat("constraint ", *name)
             : absl::StrCat("constraint ", *name, " on ",
                            RelationText(session, {.object = owner})),
    .schema = SchemaNameOf(session, *owner),
    .identity = absl::StrCat(QuoteIdentifier(*name), " on ",
                             QualifiedNameOf(session, *owner)),
  };
}

ObjectIdentity IdentifyDefault(const Session& session, uint64_t oid) {
  const auto* table = FindTableOfColumn(session, oid);
  if (!table) {
    return Missing("default value");
  }
  const auto& column = *absl::c_find_if(
    table->As<catalog::TableDefinition>().columns,
    [&](const catalog::Column& each) { return each.oid == oid; });
  return {
    .type = "default value",
    .description =
      absl::StrCat("default value for column ", column.name, " of ",
                   RelationText(session, {.object = table})),
    .identity = absl::StrCat("for ", QualifiedNameOf(session, *table), ".",
                             QuoteIdentifier(column.name)),
  };
}

ObjectIdentity IdentifyRule(const Session& session, uint64_t oid) {
  const auto* view = FindViewOfRule(session, oid);
  if (!view) {
    return Missing("rule");
  }
  return {
    .type = "rule",
    .description = absl::StrCat("rule _RETURN on ",
                                RelationText(session, {.object = view})),
    .identity = absl::StrCat(QuoteIdentifier("_RETURN"), " on ",
                             QualifiedNameOf(session, *view)),
  };
}

ObjectIdentity IdentifyTrigger(const Session& session, uint64_t oid) {
  const auto* trigger = FindShown(session, oid, Kind::Trigger);
  if (!trigger) {
    return Missing("trigger");
  }
  const auto& header = trigger->header;
  const auto& table = session.View().Get(header.parent);
  return {
    .type = "trigger",
    .description = absl::StrCat("trigger ", header.name, " on ",
                                RelationText(session, {.object = &table})),
    .identity = absl::StrCat(QuoteIdentifier(header.name), " on ",
                             QualifiedNameOf(session, table)),
  };
}

ObjectIdentity IdentifyCollation(uint64_t oid) {
  const auto* collation = FindBuiltinCollation(static_cast<int64_t>(oid));
  if (!collation) {
    return Missing("collation");
  }
  const auto quoted = QuoteIdentifier(collation->name);
  return {
    .type = "collation",
    .description = absl::StrCat("collation ", quoted),
    .schema = std::string{irs::StaticStrings::kPgCatalogSchema},
    .name = std::string{collation->name},
    .identity =
      absl::StrCat(irs::StaticStrings::kPgCatalogSchema, ".", quoted),
  };
}

ObjectIdentity IdentifyDictionary(const Session& session, uint64_t oid) {
  constexpr std::string_view kNoun = "text search dictionary";
  const auto* dictionary = FindShown(session, oid, Kind::Dictionary);
  if (!dictionary) {
    return Missing(kNoun);
  }
  return {
    .type = std::string{kNoun},
    .description = absl::StrCat(kNoun, " ",
                                RegOut(session, RegKind::Dictionary, oid)),
    .schema = SchemaNameOf(session, *dictionary),
    .name = dictionary->header.name,
    .identity = QualifiedNameOf(session, *dictionary),
  };
}

std::string_view RoleNameOf(const Session& session, Oid role) {
  return session.View().Get(role).header.name;
}

ObjectIdentity IdentifyMembership(const Session& session, uint64_t oid) {
  const auto* object = FindShown(session, oid, Kind::Membership);
  if (!object) {
    return Missing("role membership");
  }
  const auto& membership = object->As<catalog::MembershipDefinition>();
  auto text =
    absl::StrCat("membership of role ", RoleNameOf(session, membership.member),
                 " in role ", RoleNameOf(session, membership.role));
  return {
    .type = "role membership", .description = text, .identity = std::move(text)};
}

struct DefaultPrivilegesNoun {
  std::string_view described;
  std::string_view identified;
};

constexpr DefaultPrivilegesNoun NounOf(Kind objects) {
  switch (objects) {
    case Kind::Sequence:
      return {"sequences", "sequences"};
    case Kind::Function:
      return {"functions", "functions"};
    case Kind::Type:
      return {"types", "types"};
    case Kind::Schema:
      return {"schemas", "schemas"};
    default:
      return {"relations", "tables"};
  }
}

ObjectIdentity IdentifyDefaultAcl(const Session& session, uint64_t oid) {
  auto identity = Missing("default acl");
  const auto* object = FindShown(session, oid, Kind::DefaultPrivileges);
  if (!object) {
    return identity;
  }
  const auto& privileges = object->As<catalog::DefaultPrivilegesDefinition>();
  const auto* schema = FindShown(session, privileges.schema);
  if (privileges.schema != 0 && !schema) {
    return identity;
  }
  const auto role = RoleNameOf(session, privileges.role);
  const auto noun = NounOf(privileges.objects);
  auto described = absl::StrCat("default privileges on new ", noun.described,
                                " belonging to role ", role);
  auto identified = absl::StrCat("for role ", QuoteIdentifier(role));
  if (schema) {
    const std::string_view name = schema->header.name;
    absl::StrAppend(&described, " in schema ", name);
    absl::StrAppend(&identified, " in schema ", QuoteIdentifier(name));
  }
  absl::StrAppend(&identified, " on ", noun.identified);
  identity.description = std::move(described);
  identity.identity = std::move(identified);
  return identity;
}

struct NamedClass {
  uint64_t classid;
  Kind kind;
  std::string_view noun;
};

constexpr NamedClass kNamedClasses[] = {
  {kPgAmTable, Kind::AccessMethod, "access method"},
  {kPgAuthidTable, Kind::Role, "role"},
  {kPgDatabaseTable, Kind::Database, "database"},
  {kPgForeignDataWrapperTable, Kind::Wrapper, "foreign-data wrapper"},
  {kPgForeignServerTable, Kind::Server, "server"},
  {kPgLanguageTable, Kind::Language, "language"},
  {kPgNamespaceTable, Kind::Schema, "schema"},
  {kPgSubscriptionTable, Kind::Subscription, "subscription"},
  {kPgTablespaceTable, Kind::Tablespace, "tablespace"},
};

ObjectIdentity IdentifyNamed(const Session& session, const NamedClass& named,
                             uint64_t oid) {
  const auto* object = FindShown(session, oid, named.kind);
  if (!object) {
    return Missing(named.noun);
  }
  const std::string_view name = object->header.name;
  return {
    .type = std::string{named.noun},
    .description = absl::StrCat(named.noun, " ", name),
    .name = std::string{name},
    .identity = QuoteIdentifier(name),
  };
}

std::optional<ObjectIdentity> IdentifyObject(const Session& session,
                                             const ObjectAddress& address) {
  const auto [classid, objid, objsubid] = address;
  if (!absl::c_linear_search(kObjectClasses, classid)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("unsupported object class: ", classid));
  }
  switch (classid) {
    case kPgClassTable:
      return IdentifyRelation(session, objid, objsubid);
    case kPgProcTable:
      return IdentifyFunction(session, objid);
    case kPgTypeTable:
      return IdentifyType(session, objid);
    case kPgConstraintTable:
      return IdentifyConstraint(session, objid);
    case kPgAttrdefTable:
      return IdentifyDefault(session, objid);
    case kPgRewriteTable:
      return IdentifyRule(session, objid);
    case kPgTriggerTable:
      return IdentifyTrigger(session, objid);
    case kPgCollationTable:
      return IdentifyCollation(objid);
    case kPgTsDictTable:
      return IdentifyDictionary(session, objid);
    case kPgAuthMembersTable:
      return IdentifyMembership(session, objid);
    case kPgDefaultAclTable:
      return IdentifyDefaultAcl(session, objid);
  }
  const auto named = absl::c_find_if(
    kNamedClasses,
    [&](const NamedClass& each) { return each.classid == classid; });
  return named == std::end(kNamedClasses)
           ? std::nullopt
           : std::optional{IdentifyNamed(session, *named, objid)};
}

template<typename Write>
void ForEachObject(duckdb::DataChunk& args, Write&& write) {
  const auto classids = args.data[0].Values<int64_t>();
  const auto objids = args.data[1].Values<int64_t>();
  const auto objsubids = args.data[2].Values<int32_t>();
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto classid = classids[row];
    const auto objid = objids[row];
    const auto objsubid = objsubids[row];
    if (!classid.IsValid() || !objid.IsValid() || !objsubid.IsValid()) {
      write(std::optional<ObjectAddress>{});
      continue;
    }
    write(std::optional{
      ObjectAddress{.classid = static_cast<uint64_t>(classid.GetValue()),
                    .objid = static_cast<uint64_t>(objid.GetValue()),
                    .objsubid = objsubid.GetValue()}});
  }
}

void PgDescribeObjectFunction(duckdb::DataChunk& args,
                              duckdb::ExpressionState& state,
                              duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  auto writer =
    duckdb::FlatVector::Writer<duckdb::string_t>(result, args.size());
  ForEachObject(args, [&](const std::optional<ObjectAddress>& object) {
    const auto identity =
      object ? IdentifyObject(session, *object) : std::nullopt;
    if (!identity || !identity->description) {
      writer.WriteNull();
      return;
    }
    writer.WriteValue(duckdb::string_t{*identity->description});
  });
}

void PgIdentifyObjectFunction(duckdb::DataChunk& args,
                              duckdb::ExpressionState& state,
                              duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  auto writer = duckdb::FlatVector::Writer<duckdb::VectorStructType<
    duckdb::string_t, duckdb::string_t, duckdb::string_t, duckdb::string_t>>(
    result, args.size());
  ForEachObject(args, [&](const std::optional<ObjectAddress>& object) {
    const auto identity =
      object ? IdentifyObject(session, *object) : std::nullopt;
    if (!identity) {
      writer.WriteNull();
      return;
    }
    const auto put = [&](auto& field, const std::optional<std::string>& text) {
      if (text) {
        field.WriteValue(duckdb::string_t{*text});
      } else {
        field.WriteNull();
      }
    };
    const auto quoted = [](const std::optional<std::string>& name) {
      return name ? std::optional{QuoteIdentifier(*name)} : std::nullopt;
    };
    writer.WriteValue([&](auto& type, auto& schema, auto& name, auto& id) {
      put(type, identity->type);
      put(schema, quoted(identity->schema));
      put(name, quoted(identity->name));
      put(id, identity->identity);
    });
  });
}

}  // namespace

void RegisterObjectAddressFunctions(duckdb::BuiltinFunctions& loader) {
  constexpr auto kStable = duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY;
  const auto oid = irs::pg::OID();
  const auto int4 = duckdb::LogicalType::INTEGER;
  const auto text = duckdb::LogicalType::VARCHAR;
  RegisterScalar(
    loader, "pg_describe_object", kStable, InitSession,
    {duckdb::ScalarFunction{{oid, oid, int4}, text, PgDescribeObjectFunction}});
  duckdb::ScalarFunction identify_object{
    {oid, oid, int4},
    duckdb::LogicalType::STRUCT(
      {{"type", text}, {"schema", text}, {"name", text}, {"identity", text}}),
    PgIdentifyObjectFunction};
  identify_object.GetSignature().SetRecordResult();
  RegisterScalar(loader, "pg_identify_object", kStable, InitSession,
                 {identify_object});
}

}  // namespace sdb::pg
