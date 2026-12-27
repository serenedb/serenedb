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
#include <absl/strings/str_split.h>

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "server/catalog/names.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/views.hpp"
#include "server/storage/store.hpp"

using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr Kind kIndexed[] = {Kind::Table, Kind::Index};
constexpr Kind kWithRules[] = {Kind::View, Kind::SystemTable};
constexpr Kind kWithRows[] = {Kind::Table, Kind::SystemTable};

constexpr SystemKinds kRelkinds[] = {
  {'r', kWithRows},  {'v', kWithRules}, {'i', kIndexed},
  {'S', kSequences}, {'c', kTypes},     {'g', kPropertyGraphs},
};

constexpr SystemIndex kIndexes[] = {
  {kPgClassSql["oid"], SystemLookup::Object},
  {kPgClassSql["relname"], SystemLookup::Object},
  {kPgClassSql["relnamespace"], SystemLookup::Namespace},
  {kPgClassSql["relkind"], SystemLookup::Kind, kRelkinds},
};

using Texts = std::vector<std::string>;

std::optional<Texts> Reloptions(const catalog::Options& options) {
  Texts texts;
  texts.reserve(options.size());
  for (const auto& [name, value] : options) {
    texts.emplace_back(absl::StrCat(name, "=", value.ToString()));
  }
  return NonEmpty(std::move(texts));
}

std::optional<Texts> ViewOptions(const Object& object) {
  const auto oid = object.header.oid;
  if (catalog::IsBuiltin(oid)) {
    const auto it =
      absl::c_find_if(kExternalViews, [&](const SystemView& view) {
        return view.oid == oid && !view.options.empty();
      });
    return it == std::end(kExternalViews)
             ? std::nullopt
             : std::optional<Texts>{absl::StrSplit(it->options, ',')};
  }
  const auto& view = object.As<catalog::ViewDefinition>();
  Texts texts;
  if (view.security_invoker) {
    texts.emplace_back("security_invoker=true");
  }
  if (view.secure) {
    texts.emplace_back("security_barrier=true");
  }
  return NonEmpty(std::move(texts));
}

bool HasIndex(const catalog::CatalogVersion& version, Oid relation) {
  bool found = false;
  version.ForEachIndex(relation, [&](const Object&) { found = true; });
  return found;
}

bool HasTrigger(const catalog::CatalogVersion& version, const Object& object) {
  using catalog::Constraint;
  const auto oid = object.header.oid;
  const auto refers = [&](const catalog::TableDefinition& table) {
    return absl::c_any_of(table.constraints, [&](const Constraint& constraint) {
      return constraint.type == Constraint::Type::Foreign &&
             (&table == object.definition.get() ||
              constraint.referenced_table == oid);
    });
  };
  bool found = refers(object.As<catalog::TableDefinition>());
  version.ForEachIn(
    oid, NameSet::Triggers,
    [&](std::string_view, const catalog::ObjectPtr&) { found = true; });
  version.ForEachReference(
    oid, Kind::Table, [&](const catalog::ReferenceKey& reference) {
      found =
        found ||
        refers(version.Find(reference.object)->As<catalog::TableDefinition>());
    });
  return found;
}

constexpr auto kPersistence = [](const Object& object, SystemScan& scan) {
  return scan.IsTemporary(object) ? 't' : 'p';
};

constexpr std::tuple kRelationBase{
  Col<"oid">(kOid),
  Col<"relname">(kName),
  Col<"relnamespace">(kSchema),
  Col<"relowner">(kOwner),
  Col<"relpersistence">(kPersistence),
  Col<"relispopulated">(kAlways<true>),
};

template<char Kind>
constexpr auto kRelation =
  std::tuple_cat(kRelationBase, std::tuple{Col<"relkind">(kAlways<Kind>),
                                           Col<"relreplident">(kAlways<'n'>)});

struct KeyIndex {
  const Object& table;
  const catalog::Constraint& key;
};

class PgClass final : public SystemTableScan<kPgClassSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10000;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kRelations,
    .indexes = kIndexes,
    .builtin = true,
    .of_all_sessions = true,
  }};

  static constexpr SystemVisibility kVisibility{kSql["oid"],
                                                "pg_table_is_visible"};

  auto Shown(const Object& object, std::string_view name) const {
    return [this, &object, name](const Session& session) {
      return session.lookup.LeadsTo(SchemaOf(object), NameSet::Relations, name);
    };
  }

  auto Shown(const Object& object) const {
    return Shown(object, object.header.name);
  }

  static constexpr auto kSystem = [] {
    constexpr auto sql = [](const Object& object) -> const SystemSql& {
      return SystemTableOf(object)->Sql();
    };
    return Shape<kSql, const Object>(
      kRelationBase,
      Col<"relkind">([=](const auto& object) { return sql(object).relkind; }),
      Col<"relreplident">(
        [=](const auto& object) { return sql(object).replident; }),
      Col<"reltuples">(kAlways<-1.0F>), Col<"relam">([=](const auto& object) {
        return sql(object).relkind == 'v' ? duckdb::idx_t{0} : kPgAmHeap;
      }),
      Col<"relhasrules">(
        [=](const auto& object) { return sql(object).relkind == 'v'; }),
      Col<"relnatts">(
        [=](const auto& object) { return sql(object).columns.size(); }),
      Col<"relisshared">(
        [=](const auto& object) { return sql(object).shared; }),
      Col<"reltablespace">([=](const auto& object) {
        return sql(object).shared ? kPgGlobalTablespace : duckdb::idx_t{0};
      }),
      Col<"reltype">(&TypeOidOf), Col<"relacl">(kAcl));
  }();

  static constexpr auto kOrdinary = [] {
    constexpr auto table =
      [](const Object& object) -> const catalog::TableDefinition& {
      return object.As<catalog::TableDefinition>();
    };
    return Shape<kSql, const Object>(
      kRelationBase, Col<"relkind">(kAlways<'r'>),
      Col<"relam">(kAlways<kPgAmIResearch>),
      Col<"relnatts">(
        [=](const auto& object) { return table(object).columns.size(); }),
      Col<"relreplident">(kAlways<'d'>), Col<"reltype">(&TypeOidOf),
      Col<"reloptions">(
        [=](const auto& object) { return Reloptions(table(object).options); }),
      Col<"reltablespace">(
        [=](const auto& object) { return table(object).tablespace; }),
      Col<"relchecks">([=](const auto& object) {
        return absl::c_count_if(
          table(object).constraints, [](const catalog::Constraint& constraint) {
            return constraint.type == catalog::Constraint::Type::Check;
          });
      }),
      Col<"relhasindex">([=](const auto& object, SystemScan& scan) {
        return absl::c_any_of(table(object).constraints,
                              [](const catalog::Constraint& constraint) {
                                return constraint.index != 0;
                              }) ||
               HasIndex(scan.Version(), object.header.oid);
      }),
      Col<"relhastriggers">([](const auto& object, SystemScan& scan) {
        return HasTrigger(scan.Version(), object);
      }),
      Col<"reltuples">([](const auto& object) {
        return object.running
                 ? static_cast<float>(
                     static_cast<const search::Store&>(*object.running)
                       .LiveDocs())
                 : -1.0F;
      }),
      Col<"relacl">(kAcl));
  }();

  static constexpr auto kKeyIndex = Shape<kSql, const KeyIndex>(
    Col<"oid">([](const auto& row) { return row.key.index; }),
    Col<"relname">(
      [](const auto& row) { return SystemStableText{row.key.name}; }),
    Col<"relnamespace">([](const auto& row, SystemScan& scan) {
      return scan.SchemaOf(row.table);
    }),
    Col<"relowner">([](const auto& row, SystemScan& scan) {
      return scan.OwnerOf(row.table);
    }),
    Col<"relpersistence">([](const auto& row, SystemScan& scan) {
      return kPersistence(row.table, scan);
    }),
    Col<"relispopulated">(kAlways<true>), Col<"relkind">(kAlways<'i'>),
    Col<"relreplident">(kAlways<'n'>), Col<"relam">(kAlways<kPgAmInverted>),
    Col<"relnatts">([](const auto& row) { return row.key.columns.size(); }),
    Col<"reltablespace">([](const auto& row) {
      return row.table.template As<catalog::TableDefinition>().tablespace;
    }));

  static constexpr auto kIndex = [] {
    constexpr auto index =
      [](const Object& object) -> const catalog::IndexDefinition& {
      return object.As<catalog::IndexDefinition>();
    };
    return Shape<kSql, const Object>(
      kRelation<'i'>, Col<"relam">(kAlways<kPgAmInverted>),
      Col<"relnatts">([=](const auto& object) {
        return index(object).keys.size() + index(object).included.size();
      }),
      Col<"reloptions">(
        [=](const auto& object) { return Reloptions(index(object).options); }),
      Col<"reltablespace">([=](const auto& object, SystemScan& scan) {
        const auto& relation = *scan.Version().Find(object.header.parent);
        const auto* table = relation.template If<catalog::TableDefinition>();
        return table ? table->tablespace : index(object).tablespace;
      }));
  }();

  static constexpr auto kView = Shape<kSql, const Object>(
    kRelation<'v'>, Col<"relhasrules">(kAlways<true>),
    Col<"reltuples">(kAlways<-1.0F>), Col<"reltype">(&TypeOidOf),
    Col<"relnatts">([](const auto& view, SystemScan& scan) {
      return duckdb::Binder::ColumnsOfView(scan.Context(), view).size();
    }),
    Col<"relhasindex">([](const auto& view, SystemScan& scan) {
      return HasIndex(scan.Version(), view.header.oid);
    }),
    Col<"reloptions">(&ViewOptions), Col<"relacl">(kAcl));

  static constexpr auto kSequence = Shape<kSql, const Object>(
    kRelation<'S'>, Col<"relnatts">(kAlways<3>),
    Col<"reltuples">(kAlways<1.0F>), Col<"relacl">(kAcl));

  static constexpr auto kComposite = Shape<kSql, const Object>(
    kRelation<'c'>, Col<"reltype">(kOid), Col<"reltuples">(kAlways<-1.0F>),
    Col<"relnatts">([](const auto& type) {
      return duckdb::StructType::GetChildCount(
        type.template As<catalog::TypeDefinition>().type);
    }));

  static constexpr auto kGraph = Shape<kSql, const Object>(
    kRelation<'g'>, Col<"reltuples">(kAlways<-1.0F>), Col<"relacl">(kAcl));

  static constexpr SystemKindShape kShapes[] = {
    {Kind::SystemTable, SystemShapeOf<kSystem>::kProvided},
    {Kind::Table, SystemShapeOf<kOrdinary>::kProvided},
    {Kind::Table, SystemShapeOf<kKeyIndex>::kProvided},
    {Kind::View, SystemShapeOf<kView>::kProvided},
    {Kind::Index, SystemShapeOf<kIndex>::kProvided},
    {Kind::Sequence, SystemShapeOf<kSequence>::kProvided},
    {Kind::Type, SystemShapeOf<kComposite>::kProvided},
    {Kind::PropertyGraph, SystemShapeOf<kGraph>::kProvided},
  };

  void Row(const Object& object, const catalog::SystemTableDefinition&) {
    Emit<kSystem>(object, Shown(object));
  }

  void Row(const Object& object, const catalog::TableDefinition& table) {
    Emit<kOrdinary>(object, Shown(object));
    if (!Allows<"relkind">('i')) {
      return;
    }
    for (const auto& constraint : table.constraints) {
      if (constraint.index != 0) {
        Emit<kKeyIndex>({object, constraint}, Shown(object, constraint.name));
      }
    }
  }

  void Row(const Object& object, const catalog::ViewDefinition&) {
    Emit<kView>(object, Shown(object));
  }

  void Row(const Object& object, const catalog::IndexDefinition&) {
    Emit<kIndex>(object, Shown(object));
  }

  void Row(const Object& object, const catalog::SequenceDefinition&) {
    Emit<kSequence>(object, Shown(object));
  }

  void Row(const Object& object, const catalog::TypeDefinition&) {
    if (IsComposite(object)) {
      Emit<kComposite>(object, Shown(object));
    }
  }

  void Row(const Object& object, const catalog::PropertyGraphDefinition&) {
    Emit<kGraph>(object, Shown(object));
  }
};

}  // namespace

constinit const SystemTable gPgClass = SystemTableOf<PgClass>();

}  // namespace sdb::pg
