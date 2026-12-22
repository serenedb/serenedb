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

#include "pg/catalog/builtin/builtin.h"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/collate_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <vector>

#include "pg/catalog/tables/tables.h"
#include "pg/catalog/views/system_views.h"

using irs::pg::BuiltinType;
using irs::pg::FindByOid;
using irs::pg::kByOid;

namespace sdb::pg {
namespace {

constexpr BuiltinProc kProcs[] = {
#include "pg/catalog/generated/builtin_procs.gen.inc"
};

constexpr BuiltinCollation kCollations[] = {
#include "pg/catalog/generated/builtin_collations.gen.inc"
};

static_assert(absl::c_is_sorted(kProcs, kByOid) &&
              absl::c_is_sorted(kCollations, kByOid));

consteval void VisitRowTypes(auto&& visit) {
  for (const auto* sql : kGeneratedTables) {
    if (sql->row_type != 0) {
      visit(sql->oid, sql->schema, sql->name, sql->row_type,
            sql->row_array_type);
    }
  }
  for (const auto& view : kExternalViews) {
    if (view.row_type != 0) {
      visit(view.oid, view.schema, view.name, view.row_type,
            view.row_array_type);
    }
  }
}

struct RowTypeNames {
  size_t count;
  size_t chars;
};

constexpr auto kRowTypeNames = [] {
  RowTypeNames names{0, 0};
  VisitRowTypes([&](duckdb::idx_t, std::string_view, std::string_view name,
                    int32_t, int32_t) {
    ++names.count;
    names.chars += name.size() + 1;
  });
  return names;
}();

constexpr auto kArrayNames = [] {
  std::array<char, kRowTypeNames.chars> names{};
  size_t at = 0;
  VisitRowTypes([&](duckdb::idx_t, std::string_view, std::string_view name,
                    int32_t, int32_t) {
    names[at++] = '_';
    for (const char c : name) {
      names[at++] = c;
    }
  });
  return names;
}();

constexpr auto kAllTypes = [] {
  std::array<BuiltinType,
             std::size(irs::pg::kBuiltinTypes) + 2 * kRowTypeNames.count>
    types{};
  auto out = absl::c_copy(irs::pg::kBuiltinTypes, types.begin());
  const auto* array_name = kArrayNames.data();
  VisitRowTypes([&](duckdb::idx_t relid, std::string_view schema,
                    std::string_view name, int32_t oid, int32_t array) {
    const auto nsp = FindSystemObject(irs::pg::kSystemNamespaces, schema)->oid;
    auto row = *FindByOid(irs::pg::kPgTypes, irs::pg::kRecord);
    row.oid = oid;
    row.name = name;
    row.nsp = nsp;
    row.type = 'c';
    row.category = 'C';
    row.array = array;
    row.relid = static_cast<int32_t>(relid);
    *out++ = row;
    auto element = irs::pg::SdbArray(
      array, std::string_view{array_name, name.size() + 1}, oid);
    array_name += name.size() + 1;
    element.nsp = nsp;
    element.align = 'd';
    *out++ = element;
  });
  absl::c_sort(types, kByOid);
  return types;
}();

static_assert([] {
  for (size_t i = 0; i < kAllTypes.size(); ++i) {
    const auto& type = kAllTypes[i];
    if ((type.nsp != irs::pg::kPgCatalogSchema &&
         type.nsp != irs::pg::kPgInformationSchema) ||
        type.oid <= 0 || type.oid >= irs::pg::kBuiltinTypeOidLimit ||
        (i != 0 && kAllTypes[i - 1].oid == type.oid)) {
      return false;
    }
  }
  return true;
}());

constexpr auto kTypeIndex = OidIndex<uint16_t>(kAllTypes);

static_assert(absl::c_all_of(kAllTypes, [](const BuiltinType& type) {
  return !type.IsArray() || FindByOid(kAllTypes, kTypeIndex, type.elem);
}));

const std::vector<BuiltinCollation>& Collations() {
  static const auto kAll = [] {
    auto& db = irs::Runtime::Get().Db();
    std::vector<const duckdb::CollateCatalogEntry*> entries;
    auto& system = duckdb::Catalog::GetSystemCatalog(db);
    system
      .GetSchema(duckdb::CatalogTransaction::GetSystemTransaction(db),
                 *system.GetDefaultSchema())
      .Scan(duckdb::CatalogType::COLLATION_ENTRY,
            [&](duckdb::CatalogEntry& entry) {
              entries.emplace_back(&entry.Cast<duckdb::CollateCatalogEntry>());
            });
    absl::c_sort(entries, [](const auto* lhs, const auto* rhs) {
      return lhs->name.GetIdentifierName() < rhs->name.GetIdentifierName();
    });
    std::vector<BuiltinCollation> collations{std::begin(kCollations),
                                             std::end(kCollations)};
    auto next = static_cast<int32_t>(kFirstCollation);
    irs::containers::ReserveMore(collations, entries.size());
    for (const auto* entry : entries) {
      const std::string_view name = entry->name.GetIdentifierName();
      const bool icu =
        absl::StartsWith(entry->function.name.GetIdentifierName(), "collate_");
      collations.emplace_back(next++, name, icu ? 'i' : 'b',
                              icu ? name : std::string_view{},
                              entry->not_required_for_equality);
    }
    SDB_ASSERT(static_cast<duckdb::idx_t>(next) <= kFirstBuiltinFunction);
    absl::c_sort(collations, kByOid);
    return collations;
  }();
  return kAll;
}

template<typename Map>
auto Find(const Map& index, const typename Map::key_type& key) {
  const auto it = index.find(key);
  return it == index.end() ? nullptr : it->second;
}

struct TypeIndex {
  irs::containers::FlatHashMap<std::pair<duckdb::idx_t, std::string_view>,
                               const BuiltinType*>
    by_name;
  irs::containers::FlatHashMap<duckdb::idx_t, const BuiltinType*> by_relid;
};

const TypeIndex& Types() {
  static const TypeIndex kIndex = [] {
    TypeIndex index;
    for (const auto& type : kAllTypes) {
      if (irs::pg::FindBaseType(type.oid)) {
        continue;
      }
      index.by_name.emplace(std::pair{type.nsp, type.name}, &type);
      if (type.relid != 0) {
        index.by_relid.emplace(type.relid, &type);
      }
    }
    return index;
  }();
  return kIndex;
}

}  // namespace

std::span<const BuiltinType> BuiltinTypes() { return kAllTypes; }

const BuiltinType* FindBuiltinType(int64_t oid) {
  return FindByOid(kAllTypes, kTypeIndex, oid);
}

const BuiltinType* FindBuiltinType(duckdb::idx_t nsp, std::string_view name) {
  if (const auto* base = irs::pg::FindBaseType(nsp, name)) {
    return base;
  }
  return Find(Types().by_name, std::pair{nsp, name});
}

const BuiltinType* FindBuiltinRowType(duckdb::idx_t relid) {
  return Find(Types().by_relid, relid);
}

std::span<const BuiltinProc> BuiltinProcs() { return kProcs; }

std::span<const BuiltinCollation> BuiltinCollations() { return Collations(); }

const BuiltinCollation* FindBuiltinCollation(int64_t oid) {
  return FindByOid(Collations(), oid);
}

int32_t CollationOid(std::string_view collation) {
  if (collation == "default") {
    return static_cast<int32_t>(kDefaultCollation);
  }
  if (absl::EqualsIgnoreCase(collation, "c") ||
      absl::EqualsIgnoreCase(collation, "binary")) {
    return static_cast<int32_t>(kCCollation);
  }
  if (absl::EqualsIgnoreCase(collation, "posix")) {
    return static_cast<int32_t>(kPosixCollation);
  }
  const auto& collations = Collations();
  const auto it = absl::c_find_if(collations, [&](const BuiltinCollation& row) {
    return row.provider != 'd' && absl::EqualsIgnoreCase(row.name, collation);
  });
  return it == collations.end() ? static_cast<int32_t>(irs::pg::kInvalidOid)
                                : it->oid;
}

}  // namespace sdb::pg
