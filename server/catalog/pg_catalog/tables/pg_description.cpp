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

#include <string_view>

#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/comments.hpp"

using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr Kind kCommented[] = {
  Kind::Schema,   Kind::Table,         Kind::View,     Kind::Index,
  Kind::Sequence, Kind::Type,          Kind::Function, Kind::Dictionary,
  Kind::Trigger,  Kind::PropertyGraph,
};
constexpr Kind kInPgClass[] = {Kind::Table, Kind::View, Kind::Index,
                               Kind::Sequence, Kind::PropertyGraph};
constexpr Kind kConstrained[] = {Kind::Table, Kind::Type};
constexpr Kind kTriggers[] = {Kind::Trigger};
constexpr Kind kServers[] = {Kind::Server};

constexpr SystemKinds kClasses[] = {
  {kPgNamespaceTable, kSchemas},
  {kPgClassTable, kInPgClass},
  {kPgTypeTable, kTypes},
  {kPgProcTable, kFunctions},
  {kPgTsDictTable, kDictionaries},
  {kPgTriggerTable, kTriggers},
  {kPgConstraintTable, kConstrained},
  {kPgForeignServerTable, kServers},
  {kPgSubscriptionTable, kSubscriptions},
};

constexpr SystemIndex kIndexes[] = {
  {kPgDescriptionSql["objoid"], SystemLookup::Object},
  {kPgDescriptionSql["classoid"], SystemLookup::Kind, kClasses},
};

SystemRows<BuiltinDescription> LoadBuiltinDescriptions(duckdb::ClientContext&) {
  return BuiltinDescriptions();
}

constexpr ArrayKey<BuiltinDescription> kBuiltinKeys[] = {
  {kPgDescriptionSql["classoid"],
   SortedBy<BuiltinDescription, &BuiltinDescription::classid>},
};

constexpr SystemFact kBuiltinFacts[] = {
  {kPgDescriptionSql["objoid"], 0, irs::pg::kMinSystem - 1},
};

struct Description {
  Oid objoid = 0;
  duckdb::idx_t classoid = 0;
  int32_t objsubid = 0;
  std::string_view text;
};

class PgDescription final : public SystemTableScan<kPgDescriptionSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    ArraySource<BuiltinDescription>{&LoadBuiltinDescriptions, kBuiltinKeys,
                                    kBuiltinFacts},
    CatalogSource{
      .scope = SystemScope::Schemas,
      .kinds = kCommented,
      .indexes = kIndexes,
    },
    CatalogSource{
      .scope = SystemScope::Place,
      .kinds = kSubscriptions,
      .indexes = kIndexes,
    },
    CatalogSource{
      .scope = SystemScope::Instance,
      .kinds = kServers,
      .indexes = kIndexes,
    }};

  static constexpr auto kDescription =
    Shape<kSql, const Description>(Col<"objoid">(&Description::objoid),
                                   Col<"classoid">(&Description::classoid),
                                   Col<"objsubid">(&Description::objsubid),
                                   Col<"description">([](const auto& row) {
                                     return SystemStableText{row.text};
                                   }));

  void Row(const BuiltinDescription& row) {
    if (IsListed(row)) {
      Emit<kDescription>({static_cast<Oid>(row.objid),
                          static_cast<duckdb::idx_t>(row.classid), 0,
                          row.text});
    }
  }

  template<typename D>
  void Row(const Object& object, const D& definition) {
    const auto& header = object.header;
    if (const auto comment = CommentOf(object); !comment.empty()) {
      Emit<kDescription>({header.oid, ClassOf(header.kind), 0, comment});
    }
    if (header.parts.empty()) {
      return;
    }
    if constexpr (std::is_same_v<D, catalog::TableDefinition>) {
      Columns(object, definition.columns);
      for (const auto& constraint : definition.constraints) {
        OfPart(object, constraint.oid, kPgConstraintTable);
        if (constraint.index != 0) {
          OfPart(object, constraint.index, kPgClassTable);
        }
      }
    } else if constexpr (std::is_same_v<D, catalog::ViewDefinition>) {
      Columns(object, definition.columns);
    } else if constexpr (std::is_same_v<D, catalog::TypeDefinition>) {
      if (definition.domain) {
        OfPart(object, definition.domain->not_null_oid, kPgConstraintTable);
        for (const auto& check : definition.domain->checks) {
          OfPart(object, check.oid, kPgConstraintTable);
        }
      }
    }
  }

 private:
  template<typename C>
  void Columns(const Object& relation, const C& columns) {
    int32_t attnum = 0;
    for (const auto& column : columns) {
      ++attnum;
      if (const auto comment = CommentOf(relation, column.oid);
          !comment.empty()) {
        Emit<kDescription>(
          {relation.header.oid, kPgClassTable, attnum, comment});
      }
    }
  }

  void OfPart(const Object& owner, Oid oid, duckdb::idx_t classoid) {
    if (const auto comment = CommentOf(owner, oid); !comment.empty()) {
      Emit<kDescription>({oid, classoid, 0, comment});
    }
  }
};

}  // namespace

constinit const SystemTable gPgDescription = SystemTableOf<PgDescription>();

}  // namespace sdb::pg
