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
#include <absl/container/inlined_vector.h>
#include <absl/strings/str_cat.h>

#include <duckdb/catalog/catalog_entry/duck_schema_entry.hpp>
#include <duckdb/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <duckdb/catalog/catalog_set.hpp>
#include <duckdb/catalog/duck_catalog.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/query_memory.hpp>
#include <iresearch/utils/tracked.hpp>
#include <limits>
#include <memory>
#include <span>

#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/dependency.h"
#include "pg/catalog/engine/registry.h"
#include "pg/catalog/engine/system_table.h"
#include "pg/catalog/oids.h"
#include "pg/catalog/utils/lookup.h"

namespace sdb::pg {
namespace {

std::string_view ScanPrefix(const SystemCondition<std::string>& condition) {
  if (!condition.lower || !condition.upper) {
    return {};
  }
  const std::string_view lower = condition.lower->value;
  const std::string_view upper = condition.upper->value;
  const auto common =
    static_cast<size_t>(absl::c_mismatch(lower, upper).first - lower.begin());
  if (!condition.upper->inclusive && common + 1 == lower.size() &&
      upper.size() == lower.size() &&
      static_cast<unsigned char>(upper[common]) ==
        static_cast<unsigned char>(lower[common]) + 1) {
    return lower;
  }
  return lower.substr(0, common);
}

catalog::BaseCatalog& CatalogOf(duckdb::ClientContext& context,
                                catalog::BaseCatalog& database,
                                SystemCatalog catalog) {
  if (catalog == SystemCatalog::Cluster) {
    return catalog::ClusterOf(context);
  }
  return database;
}

catalog::CatalogSnapshots& SnapshotsOf(duckdb::ClientContext& context,
                                       catalog::BaseCatalog& database,
                                       SystemCatalog catalog) {
  if (catalog == SystemCatalog::Cluster) {
    return catalog::ClusterOf(context).Snapshots();
  }
  return database.Cast<catalog::SereneDBCatalog>().Snapshots();
}

bool OwnerKeyed(const SystemCondition<int64_t>& numbers) {
  return numbers.keys && !absl::c_binary_search(*numbers.keys, int64_t{0});
}

}  // namespace

const SystemIndex* SystemScan::Choose(std::span<const SystemIndex> indexes,
                                      size_t name_probes) const {
  const SystemIndex* chosen = nullptr;
  auto fewest = std::numeric_limits<size_t>::max();
  for (const auto& index : indexes) {
    const auto* filter = FilterOf(index.column);
    if (!filter || (index.lookup != SystemLookup::Object &&
                    index.lookup != SystemLookup::Dependents)) {
      continue;
    }
    const auto probes =
      OwnerKeyed(filter->numbers) ? filter->numbers.keys->size()
      : filter->texts.keys        ? filter->texts.keys->size() * name_probes
                                  : fewest;
    if (probes < fewest) {
      chosen = &index;
      fewest = probes;
    }
  }
  return chosen;
}

std::string_view SystemScan::NamePrefix(
  std::span<const SystemIndex> indexes) const {
  for (const auto& index : indexes) {
    if (index.lookup != SystemLookup::Object ||
        _table.Sql().columns[index.column].physical !=
          duckdb::PhysicalType::VARCHAR) {
      continue;
    }
    if (const auto* filter = FilterOf(index.column)) {
      return ScanPrefix(filter->texts);
    }
  }
  return {};
}

SystemEntries SystemScan::Resolve(const CatalogSource& source) const {
  using enum duckdb::CatalogType;
  SystemEntries result;
  auto& wanted = result.wanted;
  for (const auto type : source.types) {
    wanted.set(std::to_underlying(type));
  }
  std::optional<uint32_t> nsp_column;
  bool numbers = false;
  bool names = false;
  for (const auto& index : source.indexes) {
    if (index.lookup == SystemLookup::Namespace) {
      nsp_column = index.column;
    }
    const auto* filter = FilterOf(index.column);
    if (!filter) {
      continue;
    }
    switch (index.lookup) {
      case SystemLookup::Kind: {
        const bool chars = _table.Sql().columns[index.column].type == kChar;
        for (const auto type : source.types) {
          if (absl::c_none_of(index.kinds, [&](const SystemKindTypes& kind) {
                return absl::c_linear_search(kind.types, type) &&
                       (chars
                          ? Passes(index.column, static_cast<char>(kind.kind))
                          : Passes(index.column, kind.kind));
              })) {
            wanted.reset(std::to_underlying(type));
          }
        }
        break;
      }
      case SystemLookup::Namespace:
        break;
      case SystemLookup::Object:
      case SystemLookup::Dependents:
        numbers = numbers || OwnerKeyed(filter->numbers);
        names = names || filter->texts.keys;
        break;
    }
  }
  if (_rejecting != 0) {
    for (const auto type : source.types) {
      bool declared = false;
      bool possible = false;
      for (const auto& shape : _table.TypeShapes()) {
        if (shape.type == type) {
          declared = true;
          possible = possible || (_rejecting & ~shape.provided) == 0;
        }
      }
      if (declared && !possible) {
        wanted.reset(std::to_underlying(type));
      }
    }
  }
  if (wanted.none()) {
    return result;
  }
  auto& schemas = result.schemas;
  if (names || !numbers) {
    schemas = Schemas(source.schemas);
    if (nsp_column) {
      const bool by_name = _table.Sql().columns[*nsp_column].physical ==
                           duckdb::PhysicalType::VARCHAR;
      std::erase_if(schemas, [&](const duckdb::SchemaCatalogEntry* schema) {
        return by_name
                 ? !Allows(*nsp_column,
                           std::string_view{schema->name.GetIdentifierName()})
                 : !Allows(*nsp_column, static_cast<int64_t>(schema->oid));
      });
    }
  }
  const auto wanted_member = [&](duckdb::CatalogType type) {
    return type != SCHEMA_ENTRY && wanted.test(std::to_underlying(type));
  };
  const auto* index =
    Choose(source.indexes,
           std::max<size_t>(
             names ? schemas.size() * static_cast<size_t>(absl::c_count_if(
                                        source.types, wanted_member))
                   : 0,
             1));
  if (!index) {
    auto& sets = result.sets;
    if (wanted.test(std::to_underlying(SCHEMA_ENTRY))) {
      sets.emplace_back(SCHEMA_ENTRY);
    }
    if (!schemas.empty()) {
      auto& first = schemas.front()->Cast<catalog::Schema>();
      absl::InlinedVector<const catalog::EntrySet*, 8> walked;
      for (const auto type : source.types) {
        if (!wanted_member(type)) {
          continue;
        }
        if (const auto* set = &first.Set(type);
            !absl::c_linear_search(walked, set)) {
          walked.emplace_back(set);
          sets.emplace_back(type);
        }
      }
    }
    if (const auto text = NamePrefix(source.indexes);
        !text.empty() && !(text.starts_with('_') &&
                           wanted.test(std::to_underlying(TYPE_ENTRY)))) {
      result.prefix.emplace(SystemPrefix{
        .lower = duckdb::Identifier{text},
        .upper =
          duckdb::Identifier{absl::StrCat(text, std::string_view{"\xff", 1})}});
    }
    return result;
  }
  const auto& filter = *FilterOf(index->column);
  result.keys = {.names = filter.texts.Keys(),
                 .oids = filter.numbers.Keys(),
                 .source = &source,
                 .dependents = index->lookup == SystemLookup::Dependents};
  return result;
}

SystemSet SystemScan::SetOf(catalog::CatalogSnapshots& snapshots,
                            catalog::EntrySet& set) const {
  auto snapshot = snapshots.Get(_context, set);
  std::span<duckdb::CatalogEntry* const> entries{snapshot->entries};
  return {.snapshot = std::move(snapshot), .entries = entries};
}

SystemSet SystemScan::MemberSet(duckdb::SchemaCatalogEntry& schema,
                                duckdb::CatalogType type,
                                const SystemPrefix* prefix) const {
  auto result = SetOf(_database.Cast<catalog::SereneDBCatalog>().Snapshots(),
                      schema.Cast<catalog::Schema>().Set(type));
  if (prefix) {
    const duckdb::IdentifierCompare compare{
      schema.ParentCatalog().IsCaseSensitive()};
    const auto first = absl::c_lower_bound(
      result.entries, prefix->lower,
      [&](const duckdb::CatalogEntry* entry, const auto& name) {
        return compare(entry->name, name);
      });
    const auto last = absl::c_upper_bound(
      result.entries, prefix->upper,
      [&](const auto& name, const duckdb::CatalogEntry* entry) {
        return compare(name, entry->name);
      });
    result.entries = {first, last};
  }
  return result;
}

std::span<const catalog::CatalogEdge> SystemScan::WalkedSubjects(
  duckdb::CatalogEntry& entry) const {
  const auto collect = [&](duckdb::CatalogEntry& member,
                           irs::TrackedVector<catalog::CatalogEdge>& edges) {
    catalog::ScanSubjects(Transaction(), member,
                          [&](duckdb::CatalogEntry& subject,
                              const duckdb::DependencyDependentFlags& flags) {
                            edges.emplace_back(&subject, flags);
                          });
  };
  const auto& subjects =
    _walked->subjects.Get([&](auto& subjects, irs::MemoryArena& arena) {
      irs::TrackedVector<catalog::CatalogEdge> edges{subjects.get_allocator()};
      for (auto* member : _walked->entries) {
        edges.clear();
        collect(*member, edges);
        if (edges.empty()) {
          continue;
        }
        const std::span stored{
          arena.Allocate<catalog::CatalogEdge>(edges.size()), edges.size()};
        std::ranges::uninitialized_copy(edges, stored);
        subjects.emplace(member, stored);
      }
    });
  std::span<const catalog::CatalogEdge> edges;
  if (const auto it = subjects.find(&entry); it != subjects.end()) {
    edges = it->second;
  }
  SDB_ASSERT([&] {
    irs::LocalBudget check;
    irs::TrackedVector<catalog::CatalogEdge> expected{
      irs::TrackedAllocator<>{check}};
    collect(entry, expected);
    return absl::c_equal(edges, expected);
  }());
  return edges;
}

bool SystemScan::Indexed(duckdb::CatalogEntry& relation) const {
  if (!_walked) {
    const auto indexes = MemberSet(relation.ParentSchema(Transaction()),
                                   duckdb::CatalogType::INDEX_ENTRY, nullptr);
    return absl::c_any_of(indexes.entries, [&](duckdb::CatalogEntry* entry) {
      return entry->Cast<duckdb::IndexCatalogEntry>().table_oid == relation.oid;
    });
  }
  const auto& indexed = _walked->indexed.Get([&](auto& indexed, auto&) {
    const auto indexes = MemberSet(relation.ParentSchema(Transaction()),
                                   duckdb::CatalogType::INDEX_ENTRY, nullptr);
    for (auto* entry : indexes.entries) {
      indexed.insert(entry->Cast<duckdb::IndexCatalogEntry>().table_oid);
    }
  });
  return indexed.contains(relation.oid);
}

bool SystemScan::Triggered(const duckdb::TableCatalogEntry& table) const {
  const auto any = [&](const duckdb::TableCatalogEntry& member) {
    bool triggered = false;
    member.ScanTriggers(Transaction(),
                        [&](duckdb::CatalogEntry&) { triggered = true; });
    return triggered ||
           (catalog::IsSereneDB(member.catalog) &&
            catalog::ReferencedByForeignKey(Transaction(), member));
  };
  if (!_walked) {
    return any(table);
  }
  const auto& triggered = _walked->triggered.Get([&](auto& triggered, auto&) {
    for (auto* entry : _walked->entries) {
      if (entry->type == duckdb::CatalogType::TABLE_ENTRY &&
          any(entry->Cast<duckdb::TableCatalogEntry>())) {
        triggered.insert(entry->oid);
      }
    }
  });
  return triggered.contains(table.oid);
}

SystemListed SystemScan::Resolve(const CatalogSetSource& source) const {
  SystemListed result;
  if (const auto* index = Choose(source.indexes, 1)) {
    const auto& filter = *FilterOf(index->column);
    result.keys = {.names = filter.texts.Keys(),
                   .oids = filter.numbers.Keys(),
                   .set = &source};
    return result;
  }
  auto& catalog = CatalogOf(_context, _database, source.catalog);
  result.set = SetOf(SnapshotsOf(_context, _database, source.catalog),
                     catalog.Set(source.type));
  return result;
}

void SystemScan::VisitKey(
  const SystemListed& listed, size_t key,
  absl::FunctionRef<void(duckdb::CatalogEntry&)> visit) const {
  const auto& keys = listed.keys;
  const auto& source = *keys.set;
  auto& catalog = CatalogOf(_context, _database, source.catalog);
  const auto transaction = catalog.GetCatalogTransaction(_context);
  auto entry =
    key < keys.names.size()
      ? catalog.Set(source.type)
          .Get(transaction, duckdb::Identifier{keys.names[key]})
      : catalog.LookupOid(transaction, static_cast<duckdb::idx_t>(
                                         keys.oids[key - keys.names.size()]));
  if (entry && entry->type == source.type) {
    visit(*entry);
  }
}

void SystemScan::VisitKey(
  const SystemEntries& entries, size_t key,
  absl::FunctionRef<void(duckdb::CatalogEntry&)> visit) const {
  const auto& keys = entries.keys;
  const bool dependents = key >= keys.Count();
  if (dependents) {
    key -= keys.Count();
  }
  const auto owner = [&](duckdb::CatalogEntry& entry) {
    if (!dependents) {
      visit(entry);
      return;
    }
    catalog::ScanDependents(
      Transaction(), entry,
      [&](duckdb::CatalogEntry& dependent,
          const duckdb::DependencyDependentFlags&) {
        if (!dependent.internal &&
            entries.wanted.test(std::to_underlying(dependent.type))) {
          visit(dependent);
        }
      });
  };
  if (key < keys.names.size()) {
    VisitNamed(keys.names[key], entries, owner);
  } else if (auto entry = FindOwned(
               static_cast<duckdb::idx_t>(keys.oids[key - keys.names.size()]),
               keys.source->schemas)) {
    owner(*entry);
  }
}

duckdb::optional_ptr<duckdb::SchemaCatalogEntry> SystemScan::FindSchema(
  std::string_view name, SystemSchemas system) const {
  auto schema = _database.GetSchema(Transaction(), duckdb::Identifier{name},
                                    duckdb::OnEntryNotFound::RETURN_NULL);
  if (!schema ||
      (schema->internal && (system == SystemSchemas::Skip ||
                            !FindSystemObject(kSystemNamespaces, name)))) {
    return nullptr;
  }
  return schema;
}

std::vector<duckdb::SchemaCatalogEntry*> SystemScan::Schemas(
  SystemSchemas system) const {
  std::vector<duckdb::SchemaCatalogEntry*> schemas;
  if (system == SystemSchemas::Visit) {
    for (const auto& schema : kSystemNamespaces) {
      if (auto entry = FindSchema(schema.name, system)) {
        schemas.emplace_back(entry.get());
      }
    }
  }
  for (auto& schema : _database.GetSchemas(_context)) {
    if (!schema.get().internal) {
      schemas.emplace_back(&schema.get());
    }
  }
  return schemas;
}

duckdb::optional_ptr<duckdb::CatalogEntry> SystemScan::FindOwned(
  duckdb::idx_t oid, SystemSchemas system) const {
  if (system == SystemSchemas::Visit) {
    if (const auto relation = SystemRuleRelation(oid)) {
      oid = relation;
    }
    if (const auto* schema = FindSystemObject(kSystemNamespaces, oid)) {
      return FindSchema(schema->name, system).get();
    }
    const auto member = [&](std::string_view schema_name,
                            std::string_view name) {
      auto schema = FindSchema(schema_name, system);
      return schema ? FindMember(Transaction(), *schema,
                                 duckdb::CatalogType::TABLE_ENTRY,
                                 duckdb::Identifier{name})
                    : nullptr;
    };
    if (const auto* table = FindSystemTable(oid)) {
      return member(table->Sql().schema, table->Sql().name);
    }
    if (const auto* view = FindSystemView(oid)) {
      return member(view->schema, view->name);
    }
  }
  auto owner = FindOwner(oid);
  if (!owner) {
    const auto element = TypeElementOid(oid);
    owner = FindOwner(element);
    if (owner && owner->type != duckdb::CatalogType::TYPE_ENTRY &&
        RowTypeOid(*owner) != element) {
      return nullptr;
    }
  }
  return owner && !owner->internal ? owner : nullptr;
}

void SystemScan::VisitNamed(
  std::string_view name, const SystemEntries& entries,
  absl::FunctionRef<void(duckdb::CatalogEntry&)> visit) const {
  using enum duckdb::CatalogType;
  const auto& wanted = entries.wanted;
  const duckdb::Identifier identifier{name};
  for (auto* schema : entries.schemas) {
    const duckdb::CatalogEntry* table = nullptr;
    for (const auto type : entries.keys.source->types) {
      if (type == SCHEMA_ENTRY || !wanted.test(std::to_underlying(type))) {
        continue;
      }
      if (auto entry = FindMember(Transaction(), *schema, type, identifier);
          entry && entry->type == type &&
          (!entry->internal || schema->internal)) {
        if (type == TABLE_ENTRY) {
          table = entry.get();
        }
        visit(*entry);
      }
    }
    if (wanted.test(std::to_underlying(INDEX_ENTRY))) {
      if (const auto key = FindKeyIndex(_context, *schema, name);
          key.constraint && key.table != table) {
        visit(*key.table);
      }
    }
  }
  if (wanted.test(std::to_underlying(SCHEMA_ENTRY))) {
    if (auto schema = FindSchema(name, entries.keys.source->schemas)) {
      visit(*schema);
    }
  }
  if (wanted.test(std::to_underlying(TYPE_ENTRY)) && name.starts_with('_')) {
    VisitNamed(name.substr(1), entries, visit);
  }
}

}  // namespace sdb::pg
