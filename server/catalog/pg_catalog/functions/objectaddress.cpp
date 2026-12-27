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
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/system/builtin.hpp"
#include "server/catalog/system/builtin_functions.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/parser/sql_utils.hpp"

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

#include "server/catalog/system/generated/object_classes.gen.inc"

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
      return catalog::NounOf(object.header.kind);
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
                      AsView(RegOut(session, RegKind::Class, oid)));
}

ObjectIdentity IdentifyRelation(const Session& session, uint64_t oid,
                                int32_t attnum) {
  const auto relation = FindRelation(session, oid);
  if (!relation) {
    return Missing("relation");
  }
  const auto& object = *relation.object;
  const auto name = NameOf(relation);
  ObjectIdentity identity{
    .type = std::string{NounOf(relation)},
    .description = RelationText(session, relation),
    .schema = SchemaNameOf(session, object),
    .name = std::string{name},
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
    identity.schema =
      session.View().Get(static_cast<Oid>(builtin->nsp)).header.name;
  } else if (const auto* function = FindShown(session, oid, Kind::Function)) {
    const auto type = function->As<catalog::FunctionDefinition>().type;
    identity.type = type == Type::Procedure ? "procedure" : "function";
    identity.schema = SchemaNameOf(session, *function);
  } else {
    return Missing("routine");
  }
  identity.description =
    absl::StrCat("function ", AsView(RegOut(session, RegKind::Procedure, oid)));
  identity.identity = ProcIdentity(session, oid);
  return identity;
}

ObjectIdentity IdentifyType(const Session& session, uint64_t oid) {
  if (!TypeExists(session, oid)) {
    return Missing("type");
  }
  ObjectIdentity identity{
    .type = "type",
    .description =
      absl::StrCat("type ", AsView(RegOut(session, RegKind::Type, oid))),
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
  catalog::ArrayNames known;
  identity.name =
    ArrayTypeOf(object) == oid
      ? catalog::ArrayTypeName(session.View().VersionOf(object.header.oid),
                               object, known)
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
      const auto* constraint =
        catalog::PartWith(table->constraints, static_cast<Oid>(oid));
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
  return {
    .type = owner->header.kind == Kind::Type ? "domain constraint"
                                             : "table constraint",
    .description =
      catalog::Describe(session.lookup, *owner, static_cast<Oid>(oid)),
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
  const auto& column = *catalog::ColumnOf(table->As<catalog::TableDefinition>(),
                                          static_cast<Oid>(oid));
  return {
    .type = "default value",
    .description =
      absl::StrCat("default value for ",
                   catalog::Describe(session.lookup, *table, column.oid)),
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
    .description =
      absl::StrCat("rule _RETURN on ", RelationText(session, {.object = view})),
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
    .description = catalog::Describe(session.lookup, *trigger),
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
    .identity = absl::StrCat(irs::StaticStrings::kPgCatalogSchema, ".", quoted),
  };
}

ObjectIdentity IdentifyDictionary(const Session& session, uint64_t oid) {
  auto identity = Missing(catalog::NounOf(Kind::Dictionary));
  const auto* dictionary = FindShown(session, oid, Kind::Dictionary);
  if (!dictionary) {
    return identity;
  }
  identity.description = catalog::Describe(session.lookup, *dictionary);
  identity.schema = SchemaNameOf(session, *dictionary);
  identity.name = dictionary->header.name;
  identity.identity = QualifiedNameOf(session, *dictionary);
  return identity;
}

ObjectIdentity IdentifyMembership(const Session& session, uint64_t oid) {
  const auto* membership = FindShown(session, oid, Kind::Membership);
  if (!membership) {
    return Missing("role membership");
  }
  auto text = catalog::Describe(session.lookup, *membership);
  return {.type = "role membership",
          .description = text,
          .identity = std::move(text)};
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
  auto& text = identity.identity.emplace(absl::StrCat(
    "for role ",
    QuoteIdentifier(session.View().Get(privileges.role).header.name)));
  if (schema) {
    absl::StrAppend(&text, " in schema ", QuoteIdentifier(schema->header.name));
  }
  absl::StrAppend(&text, " on ", catalog::NounOf(privileges.objects), "s");
  identity.description = catalog::Describe(session.lookup, *object);
  return identity;
}

std::string_view GraphPartType(uint64_t classid) noexcept {
  switch (classid) {
    case kPgPropgraphElementTable:
      return "property graph element";
    case kPgPropgraphElementLabelTable:
      return "property graph element label";
    case kPgPropgraphLabelTable:
      return "property graph label";
    case kPgPropgraphLabelPropertyTable:
      return "property graph label property";
    default:
      return "property graph property";
  }
}

std::optional<std::string> GraphPartIdentity(
  const catalog::PropertyGraphDefinition& graph, uint64_t classid, Oid oid,
  std::string_view of_graph) {
  const auto name_of = [&](const auto& parts, Oid part) {
    return QuoteIdentifier(PartWith(parts, part)->name);
  };
  const auto of_graph_named = [&](const auto* part) {
    return part ? std::optional{absl::StrCat(QuoteIdentifier(part->name),
                                             of_graph)}
                : std::nullopt;
  };
  if (classid == kPgPropgraphLabelTable) {
    return of_graph_named(PartWith(graph.labels, oid));
  }
  if (classid == kPgPropgraphPropertyTable) {
    return of_graph_named(PartWith(graph.properties, oid));
  }
  for (const auto& element : graph.elements) {
    const auto element_identity = [&] {
      return absl::StrCat(QuoteIdentifier(element.alias), of_graph);
    };
    if (classid == kPgPropgraphElementTable) {
      if (element.oid == oid) {
        return element_identity();
      }
      continue;
    }
    for (const auto& label : element.labels) {
      const auto label_identity = [&] {
        return absl::StrCat(name_of(graph.labels, label.label), " of element ",
                            element_identity());
      };
      if (classid == kPgPropgraphElementLabelTable) {
        if (label.oid == oid) {
          return label_identity();
        }
        continue;
      }
      if (const auto* property = PartWith(label.properties, oid)) {
        return absl::StrCat(name_of(graph.properties, property->property),
                            " of label ", label_identity());
      }
    }
  }
  return std::nullopt;
}

ObjectIdentity IdentifyGraphPart(const Session& session, uint64_t classid,
                                 uint64_t oid) {
  auto identity = Missing(GraphPartType(classid));
  const auto* owner = FindShownOwner(session, oid);
  const auto* graph =
    owner ? owner->If<catalog::PropertyGraphDefinition>() : nullptr;
  if (!graph) {
    return identity;
  }
  const auto part = static_cast<Oid>(oid);
  identity.identity = GraphPartIdentity(
    *graph, classid, part,
    absl::StrCat(" of property graph ", QualifiedNameOf(session, *owner)));
  if (identity.identity) {
    identity.description = catalog::Describe(session.lookup, *owner, part);
  }
  return identity;
}

struct NamedClass {
  uint64_t classid;
  Kind kind;
};

constexpr NamedClass kNamedClasses[] = {
  {kPgAmTable, Kind::AccessMethod},
  {kPgAuthidTable, Kind::Role},
  {kPgDatabaseTable, Kind::Database},
  {kPgForeignDataWrapperTable, Kind::Wrapper},
  {kPgForeignServerTable, Kind::Server},
  {kPgLanguageTable, Kind::Language},
  {kPgNamespaceTable, Kind::Schema},
  {kPgSubscriptionTable, Kind::Subscription},
  {kPgTablespaceTable, Kind::Tablespace},
};

ObjectIdentity IdentifyNamed(const Session& session, Kind kind, uint64_t oid) {
  auto identity = Missing(catalog::NounOf(kind));
  if (const auto* object = FindShown(session, oid, kind)) {
    identity.description = catalog::Describe(session.lookup, *object);
    identity.name = object->header.name;
    identity.identity = QuoteIdentifier(object->header.name);
  }
  return identity;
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
    case kPgPropgraphElementTable:
    case kPgPropgraphElementLabelTable:
    case kPgPropgraphLabelTable:
    case kPgPropgraphLabelPropertyTable:
    case kPgPropgraphPropertyTable:
      return IdentifyGraphPart(session, classid, objid);
  }
  const auto named = absl::c_find_if(
    kNamedClasses,
    [&](const NamedClass& each) { return each.classid == classid; });
  return named == std::end(kNamedClasses)
           ? std::nullopt
           : std::optional{IdentifyNamed(session, named->kind, objid)};
}

std::optional<std::string> DescribeObject(const Session& session,
                                          uint64_t classid, uint64_t objid,
                                          int32_t objsubid) {
  auto identity = IdentifyObject(session, {classid, objid, objsubid});
  return identity ? std::move(identity->description) : std::nullopt;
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
  const auto oid = irs::pg::OID();
  const auto int4 = duckdb::LogicalType::INTEGER;
  const auto text = duckdb::LogicalType::VARCHAR;
  auto identify_object = SessionScalar(
    {oid, oid, int4},
    duckdb::LogicalType::STRUCT(
      {{"type", text}, {"schema", text}, {"name", text}, {"identity", text}}),
    PgIdentifyObjectFunction);
  identify_object.GetSignature().SetRecordResult();
  RegisterScalars(
    loader, {
              {.name = "pg_describe_object",
               .function = Scalar<&DescribeObject>({oid, oid, int4}, text),
               .fallible = true},
              {.name = "pg_identify_object",
               .function = std::move(identify_object),
               .fallible = true},
            });
}

}  // namespace sdb::pg
