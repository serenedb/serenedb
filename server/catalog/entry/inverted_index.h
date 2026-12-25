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

#pragma once

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/common/identifier.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <iresearch/search/scorers/scorer_options.hpp>
#include <iresearch/types.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/base_catalog.h"
#include "catalog/entry/tokenizer.h"
#include "catalog/persistence/inverted_index.h"
#include "query/config_variable_names.h"
#include "search/search_analyzer_impl.h"

namespace duckdb {

class ClientContext;
class Expression;
struct CreateIndexInfo;

}  // namespace duckdb
namespace sdb::search {

class Store;

}  // namespace sdb::search
namespace sdb::catalog {

using ScorerOptions = irs::ScorerOptions;

using persistence::InvertedIndexSettings;
using persistence::PkColumnKind;

struct ColumnTokenizer {
  Tokenizer::TokenizerWrapper analyzer;
  irs::IndexFeatures features = irs::IndexFeatures::None;
  irs::field_id tokenizer_column = irs::field_limits::invalid();
};

struct InvertedIndexField : persistence::FieldRecord {
  bool HasTextDictionary() const noexcept { return text_dictionary != 0; }
  // For a JSON value: whether its leaves are indexed one by one.
  bool HasJsonLeafFields() const noexcept {
    return HasTextDictionary() && !whole_value;
  }
  bool IsTermDict() const noexcept {
    return !column_options.ann_info && indexed_term_dict;
  }
  bool IsStored() const noexcept { return store_values; }
  bool IsTokenized() const noexcept {
    return !whole_value && (!IsStored() || IsTermDict());
  }
};

struct InvertedIndexFieldLookup {
  irs::field_id entry_field_id = irs::field_limits::invalid();
  const InvertedIndexField* entry = nullptr;
};

// The index type name duckdb stores in IndexCatalogEntry::index_type.
inline constexpr const char* kInvertedIndexTypeName = "inverted";

inline bool IsInvertedIndex(const duckdb::IndexCatalogEntry& entry) {
  return entry.index_type == kInvertedIndexTypeName;
}

// The two built-in opclasses. An opclass written bare resolves against the
// schema's text search dictionaries first, so a dictionary of either name
// shadows the built-in; the parenthesised form always selects the built-in.
inline constexpr std::string_view kIncludedKind = "included";
inline constexpr std::string_view kPlainKind = "plain";
inline constexpr std::string_view kIVFKind = "ivf";
inline constexpr std::string_view kHNSWKind = "hnsw";

bool IsIncluded(const duckdb::IndexCatalogEntry& index, size_t i);

struct InvertedIndexKey : persistence::KeyRecord {
  std::string expression_text;
};

// The expression of a key, kept from its first use on if nothing in it belongs
// to the session that read it.
struct BoundKey {
  absl::Mutex mutex;
  std::shared_ptr<const duckdb::Expression> expression ABSL_GUARDED_BY(mutex);
  // The same over the rows of the last write: over their columns `resolved_for`
  // instead of the ones of the table.
  std::shared_ptr<const duckdb::Expression> resolved ABSL_GUARDED_BY(mutex);
  std::vector<irs::field_id> resolved_for ABSL_GUARDED_BY(mutex);
};

struct ConstraintKey {
  irs::field_id field = irs::field_limits::invalid();
  std::vector<irs::field_id> columns;
  std::vector<duckdb::LogicalType> types;
  std::vector<std::string> expressions;
};

inline bool IsSingleColumnKey(const ConstraintKey& key) noexcept {
  return key.columns.size() == 1 &&
         (key.expressions.empty() || key.expressions.front().empty());
}

struct ExpressionKeys {
  const InvertedIndexKey* term = nullptr;
  const InvertedIndexKey* stored = nullptr;
};

using InvertedIndexFields =
  irs::containers::NodeHashMap<irs::field_id, InvertedIndexField>;

inline constexpr std::string_view kKeyColumnsOption = "key_columns";
inline constexpr std::string_view kStorePkOption = "store_pk";

inline constexpr auto kInvertedIndexSettings = std::to_array({
  kRowGroupSizeSetting,
  kReindexIntervalSetting,
  kCompactionIntervalSetting,
  kSegmentMemoryMaxSetting,
  kSegmentDocsMaxSetting,
  kCompactionMaxSegmentsSetting,
  kCompactionMaxSegmentsBytesSetting,
  kCompactionFloorSegmentBytesSetting,
});

std::vector<std::string> ParseKeyColumns(
  const duckdb::case_insensitive_map_t<duckdb::Value>& options);

bool IsKnownInvertedIndexOption(std::string_view name);

void BindInvertedIndexOptions(
  duckdb::ClientContext& context,
  duckdb::case_insensitive_map_t<duckdb::Value>& options, bool view_backed,
  bool search_table);

InvertedIndexSettings ResolveSettings(
  const duckdb::case_insensitive_map_t<duckdb::Value>& options);

persistence::InvertedIndexData UnpackInvertedIndex(std::string_view index,
                                                   std::string_view bytes);

struct DeclaredCodec {
  duckdb::CompressionType type = duckdb::CompressionType::COMPRESSION_AUTO;
  uint8_t compression_level = 0;
};

using CompressionByColumn =
  irs::containers::FlatHashMap<irs::field_id, DeclaredCodec>;

class InvertedIndexConfig final : public irs::IndexFieldOptions {
 public:
  InvertedIndexConfig(std::vector<InvertedIndexKey> index_keys,
                      InvertedIndexFields index_fields);

  irs::ColumnOptions GetColumnOptions(irs::field_id id) const final;
  irs::field_id GetNormColumnId(irs::field_id id) const final;
  irs::FieldKind GetFieldKind(irs::field_id id) const final;
  const irs::AnnInfo* FindAnn(irs::field_id column,
                              irs::VectorMetric metric) const noexcept;

  const InvertedIndexField* FindEntry(irs::field_id field_id) const noexcept;
  irs::field_id TermField(irs::field_id column_id) const noexcept;
  irs::field_id ColumnOf(irs::field_id field_id) const noexcept;
  const InvertedIndexField* FindColumnInfo(
    irs::field_id column_id) const noexcept {
    return LookupField(TermField(column_id)).entry;
  }
  InvertedIndexFieldLookup LookupField(irs::field_id field_id) const noexcept;
  bool IsKeywordField(irs::field_id field_id) const noexcept;

  duckdb::LogicalType ExpressionType(irs::field_id field_id) const noexcept;
  std::string ExpressionText(irs::field_id field_id) const;

  irs::field_id FindFieldIdByExpression(
    std::string_view normalized) const noexcept;
  ExpressionKeys FindExpressionKeys(std::string_view normalized) const noexcept;
  const InvertedIndexKey* FindKey(irs::field_id field_id) const noexcept;
  bool WritesField(const InvertedIndexKey& key) const noexcept {
    return FindKey(key.field_id) == &key;
  }
  std::string_view StoredExpression(irs::field_id field_id) const noexcept;
  bool StoresExpressions() const noexcept { return _stores_expressions; }
  BoundKey& BoundKeyOf(size_t key) const noexcept { return _bound_keys[key]; }
  bool HasExpressionKeys() const noexcept { return !_expressions.empty(); }
  bool ReadsColumn(irs::field_id column_id) const noexcept {
    return HasExpressionKeys() || FindColumnInfo(column_id);
  }

  struct FieldTokenizer {
    std::shared_ptr<irs::analysis::TokenizerPool> tokenizer;
    irs::IndexFeatures features = irs::IndexFeatures::None;
    irs::field_id tokenizer_column = irs::field_limits::invalid();
  };
  const FieldTokenizer& TokenizerOf(irs::field_id field_id) const;
  duckdb::LogicalTypeId ResolveTermType(irs::field_id field_id,
                                        duckdb::LogicalTypeId values) const;

  const std::vector<InvertedIndexKey> keys;
  const InvertedIndexFields fields;
  PkColumnKind pk = PkColumnKind::Has;
  std::optional<ScorerOptions> top_k_scorer;
  CompressionByColumn declared_compression;
  irs::containers::FlatHashSet<irs::field_id> table_columns;
  std::vector<ConstraintKey> constraint_keys;

 private:
  static constexpr uint32_t kNoKey = std::numeric_limits<uint32_t>::max();

  struct ExpressionSlots {
    uint32_t first = kNoKey;
    uint32_t term = kNoKey;
    uint32_t stored = kNoKey;
  };

  const InvertedIndexKey* KeyAt(uint32_t key) const noexcept {
    return key == kNoKey ? nullptr : &keys[key];
  }
  ExpressionSlots SlotsOf(std::string_view normalized) const noexcept;

  std::shared_ptr<BoundKey[]> _bound_keys;
  irs::containers::FlatHashMap<irs::field_id, uint32_t> _field_keys;
  irs::containers::FlatHashMap<irs::field_id, irs::field_id> _column_fields;
  irs::containers::FlatHashMap<std::string, ExpressionSlots> _expressions;
  irs::containers::FlatHashMap<irs::field_id, irs::field_id> _owners;
  bool _stores_expressions = false;
  irs::containers::FlatHashMap<irs::field_id, FieldTokenizer> _tokenizers;
};

inline const duckdb::Value* FindOption(
  const duckdb::case_insensitive_map_t<duckdb::Value>& with,
  std::string_view name) {
  const auto it = with.find(name);
  return it != with.end() ? &it->second : nullptr;
}

std::optional<ScorerOptions> TopKScorer(
  duckdb::ClientContext& context,
  const duckdb::case_insensitive_map_t<duckdb::Value>& options);

duckdb::optional_ptr<duckdb::Catalog> DictionaryCatalog(
  duckdb::ClientContext& context, duckdb::Catalog& catalog);

class IndexTokenizers {
 public:
  IndexTokenizers() = default;
  IndexTokenizers(duckdb::ClientContext& context, duckdb::Catalog& catalog,
                  std::shared_ptr<const InvertedIndexConfig> config);

  ColumnTokenizer Acquire(irs::field_id field_id) const;

 private:
  std::shared_ptr<const InvertedIndexConfig> _config;
  duckdb::ClientContext* _context = nullptr;
};

class InvertedIndexEntry final : public duckdb::IndexCatalogEntry {
 public:
  InvertedIndexEntry(duckdb::Catalog& catalog,
                     duckdb::SchemaCatalogEntry& schema,
                     duckdb::CreateIndexInfo& info,
                     duckdb::optional_ptr<duckdb::TableCatalogEntry> table);
  ~InvertedIndexEntry() final;

  void SetConfig(std::shared_ptr<const InvertedIndexConfig> config) {
    _config = std::move(config);
  }

  std::unique_ptr<duckdb::CreateInfo> GetInfo() const final;
  std::unique_ptr<duckdb::CreateInfo> GetInfo(
    duckdb::CatalogTransaction transaction) const final;
  std::unique_ptr<duckdb::CreateInfo> InfoWithKeysOf(
    const InvertedIndexEntry& added) const;
  std::string ToSQL() const final {
    auto info = duckdb::IndexCatalogEntry::GetInfo();
    info->StripCatalogQualification();
    return info->ToString();
  }

  std::unique_ptr<duckdb::CatalogEntry> Copy(
    duckdb::ClientContext& context) const final;

  using duckdb::IndexCatalogEntry::AlterEntry;
  std::unique_ptr<duckdb::CatalogEntry> AlterEntry(
    duckdb::CatalogTransaction transaction, duckdb::AlterInfo& info) final;

  duckdb::Identifier GetTableName() const final;

  duckdb::optional_ptr<duckdb::CatalogEntry> GetRelation(
    duckdb::CatalogTransaction transaction) const final;

  duckdb::Identifier GetSchemaName() const final { return ParentSchemaName(); }

  void Rollback(duckdb::CatalogEntry& prev_entry) final;

  void BeforeDrop(duckdb::CatalogTransaction transaction) final;
  void OnDrop() final;
  duckdb::optional_idx GetDataVersion(
    duckdb::ClientContext& context) const final;
  duckdb::optional_idx GetLayoutVersion(
    duckdb::ClientContext& context) const final;

  void CreateReindexJob(duckdb::CatalogTransaction transaction,
                        uint32_t interval_ms);
  void RetargetReindexJob(duckdb::CatalogTransaction transaction,
                          const duckdb::Identifier& index);

  bool ScanColumnSegmentInfo(
    const duckdb::QueryContext& context,
    duckdb::ColumnSegmentInfoScanState& state,
    std::vector<duckdb::ColumnSegmentInfo>& result) const final;

  // Handed over once the storage is opened, which happens after the entry is
  // created. Every later version of the entry inherits it through Copy.
  void AdoptStorage(std::shared_ptr<search::Store> storage) {
    _storage = std::move(storage);
  }

  const auto& Storage() const noexcept { return _storage; }
  const auto& SearchStore() const noexcept { return _search_table; }
  const auto& Config() const noexcept { return _config; }
  duckdb::idx_t Tablespace() const noexcept { return _tablespace; }
  IndexTokenizers ResolveTokenizers(duckdb::ClientContext& context) const {
    return {context, catalog, _config};
  }
  std::string ExpressionText(irs::field_id field_id) const {
    return _config->ExpressionText(field_id);
  }

 private:
  persistence::InvertedIndexData ToPersisted() const;

  bool ViewBacked() const noexcept { return !_search_table; }
  const search::Store* VersionedStore() const noexcept {
    return _search_table ? _search_table.get() : _storage.get();
  }

  duckdb::optional_ptr<duckdb::CatalogEntry> ReindexJob(
    duckdb::CatalogTransaction transaction) const;

  void AlterReindexJob(duckdb::CatalogTransaction transaction,
                       uint32_t interval_ms);

  std::shared_ptr<search::Store> _storage;
  std::shared_ptr<search::Store> _search_table;
  std::shared_ptr<const InvertedIndexConfig> _config;
  duckdb::Identifier _relation_name;
  duckdb::idx_t _tablespace;
  bool _retired = false;
};

std::vector<std::reference_wrapper<InvertedIndexEntry>> InvertedIndexEntries(
  BaseCatalog& catalog);

}  // namespace sdb::catalog
