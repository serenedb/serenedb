////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <absl/functional/any_invocable.h>

#include <array>
#include <cstdint>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/analysis/token_batch.hpp>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/enums/compression_type.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/formats/column/column_writer.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/index/json_paths.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/storage/arena_allocator.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/default_init_allocator.hpp>
#include <iresearch/utils/json_leaf.hpp>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "catalog/entry/inverted_index.h"
#include "connector/constraint_keys.h"
#include "connector/duckdb_sink_writer_base.h"
#include "connector/index_expression.hpp"
#include "connector/inet_terms.h"
#include "connector/primary_key.h"
#include "search/search_analyzer_impl.h"
#include "search/store.h"

namespace duckdb {

class DataChunk;

}  // namespace duckdb
namespace sdb::connector {

using TokenizerProvider =
  absl::AnyInvocable<catalog::ColumnTokenizer(irs::field_id)>;

using EntryInfoProvider =
  absl::AnyInvocable<const catalog::InvertedIndexField*(irs::field_id)>;

inline EntryInfoProvider MakeEntryInfoProvider(
  const catalog::InvertedIndexConfig& config) {
  return
    [&config](irs::field_id field_id) { return config.FindEntry(field_id); };
}

inline std::vector<ColumnId> IndexedColumnIds(
  const catalog::InvertedIndexConfig& config) {
  std::vector<ColumnId> ids;
  for (const auto& [field_id, field] : config.fields) {
    if (field_id < kFirstSyntheticColumnId) {
      ids.emplace_back(field_id);
    }
  }
  return ids;
}

inline EntryInfoProvider NoEntryInfoProvider() {
  return
    [](irs::field_id) -> const catalog::InvertedIndexField* { return nullptr; };
}

inline const catalog::InvertedIndexField* AllStoredEntry() {
  static const catalog::InvertedIndexField kStored = [] {
    catalog::InvertedIndexField e;
    e.store_values = true;
    return e;
  }();
  return &kStored;
}

class SearchSinkInsertBaseImpl {
 public:
  SearchSinkInsertBaseImpl(
    irs::SegmentSession& trx, TokenizerProvider&& tokenizer_provider,
    EntryInfoProvider&& entry_info_provider,
    catalog::PkColumnKind pk = catalog::PkColumnKind::Has,
    std::vector<IndexedExpression>&& indexed_exprs = {},
    const catalog::InvertedIndexConfig* config = nullptr,
    std::vector<ConstraintKeyEncoder>&& constraint_keys = {});

  void InitImpl(size_t batch_size, const duckdb::Vector* pk = nullptr);

  void SwitchFieldImpl(irs::field_id field_id, const duckdb::LogicalType& type,
                       const duckdb::Vector& vec, duckdb::idx_t count,
                       bool paths);

  void SwitchExpressionImpl(irs::field_id field_id,
                            const duckdb::LogicalType& type,
                            const duckdb::Vector& vec, duckdb::idx_t count);

  void AppendToColumn(irs::field_id field_id, const duckdb::LogicalType& type,
                      const duckdb::Vector& vec, duckdb::idx_t count);

  std::span<const irs::field_id> TermFieldsForColumn(
    ColumnId column) const noexcept {
    const auto it = _terms_by_column.find(column);
    if (it == _terms_by_column.end()) {
      return {};
    }
    return it->second;
  }

  std::span<const IndexedExpression> IndexedExpressions() const noexcept {
    return _indexed_expressions;
  }

  auto ConstraintKeys(this auto& self) noexcept {
    return std::span{self._constraint_keys};
  }

  void FinishImpl();

  void AbortImpl() {
    _column_writers.clear();
    _pk_column_writer = nullptr;
    _document.reset();
  }

 protected:
  struct Field {
    irs::IndexFeatures GetIndexFeatures() const noexcept {
      return index_features;
    }

    irs::analysis::Tokenizer& GetTokens() const noexcept {
      SDB_ASSERT(string_analyzer);
      return *string_analyzer;
    }

    void PrepareForKeywordStringValue();
    // Binds (does not consume) the analyzer: the sink's tokenizer cache owns
    // the pool lease for its own lifetime.
    void PrepareForStringValue(catalog::ColumnTokenizer& column_analyzer,
                               irs::DictRef dict);

    void PrepareForBlockValue(irs::DictRef dict);
    void PrepareForNumericValue(irs::DictRef dict);
    void PrepareForJsonValue(catalog::ColumnTokenizer& column_analyzer,
                             irs::DictLayout layout);

    irs::analysis::Tokenizer* string_analyzer = nullptr;
    // Blob column receiving per-value stored bytes; invalid when the field
    // stores nothing.
    irs::field_id store_column{irs::field_limits::invalid()};
    irs::IndexFeatures index_features;
    irs::DictRef dict;
    bool keyword = false;
  };

  [[noreturn]] void FieldFailed(irs::field_id id) const;

  template<typename Func>
  void InvertField(const Field& field, Func&& func);

  template<typename Func>
  void InvertDocs(Func&& func);

  template<typename Func>
  void InvertTokens(const Field& field, irs::StoreSink* store, Func&& func);

  struct DictionaryValues {
    const duckdb::Vector* values;
    std::string_view id;
    uint32_t size;
  };

  static std::optional<DictionaryValues> DictionaryOf(
    const duckdb::Vector& vec);

  template<typename Func>
  void InvertEntryTokens(const Field& field, Func&& func);

  bool InvertDictionary(const Field& field, const DictionaryValues& dict,
                        const duckdb::UnifiedVectorFormat& fmt, uint32_t count,
                        irs::doc_id_t first_doc);

  void WriteKeywordColumn(const Field& field, const duckdb::Vector& vec,
                          duckdb::idx_t count);

  void WriteAnalyzedColumn(const Field& field, const duckdb::Vector& vec,
                           duckdb::idx_t count);

  template<duckdb::LogicalTypeId Kind>
  void WriteNumericColumn(const Field& field, duckdb::idx_t count);

  void WriteBoolColumn(duckdb::idx_t count);

  void WriteInetColumn(const Field& field, const duckdb::Vector& vec,
                       duckdb::idx_t count);

  void WriteNullColumn(duckdb::idx_t count);

  template<duckdb::LogicalTypeId ChildKind>
  void WriteListBatch(const Field& field, duckdb::idx_t count,
                      duckdb::idx_t array_size);

  bool DispatchListBatch(duckdb::LogicalTypeId child_kind, const Field& field,
                         duckdb::idx_t count, duckdb::idx_t array_size);

  struct JsonNumber {
    double value;
    irs::doc_id_t doc;
  };

  bool InvertJsonLeaf(irs::MemberDocs& members, irs::TokenSink& sink,
                      irs::TokenLayout layout, irs::doc_id_t doc,
                      std::string_view json, irs::ColumnWriter* store_writer);
  void AddTextScalar(irs::MemberDocs& members, irs::doc_id_t doc,
                     std::string_view text);
  template<typename ForEach>
  void InvertNumbers(irs::DictMember member, ForEach&& for_each);
  void InvertJsonNumbers(irs::DictMember member,
                         std::span<const JsonNumber> numbers);
  template<bool Paths>
  void WriteJsonBatch(const duckdb::Vector& vec, duckdb::idx_t count);

  struct PathDocument {
    irs::doc_id_t doc;
    std::string_view json;
  };

  struct PathGroup {
    uint32_t node;
    uint32_t end = 0;
    uint16_t kinds = 0;
  };

  struct PathBatch {
    irs::JsonPaths walker;
    std::vector<PathDocument> documents;
    std::vector<irs::JsonPathLeaf> leaves;
    std::vector<uint32_t> group_of_node;
    std::vector<PathGroup> groups;
    irs::ScratchVector<uint32_t> order;
    irs::ScratchVector<duckdb::string_t> values;
    irs::ScratchVector<duckdb::validity_t> valid;
  };

  void WritePaths(duckdb::idx_t count);
  void GroupPathLeaves(const irs::PathTree& tree);
  void WritePathField(const PathGroup& group, bool elements,
                      std::span<const uint32_t> order);
  template<typename ForEach>
  void InvertPathElements(const Field& field, ForEach&& for_each);
  template<typename ForEach>
  void InvertPathStrings(const Field& field, ForEach&& for_each);
  void WriteJsonListBatch(duckdb::idx_t count, duckdb::idx_t array_size);
  void RejectJsonComposites(const duckdb::Vector& vec, duckdb::idx_t count);

  irs::ColumnWriter* EnsureColumnWriter(irs::field_id field_id,
                                        const duckdb::LogicalType& type);
  irs::ColumnWriter* EnsureBlobColumnWriter(irs::field_id field_id) {
    return EnsureColumnWriter(field_id, duckdb::LogicalType::BLOB);
  }
  void AppendPkColumn(const duckdb::Vector& pk, duckdb::idx_t count);
  void AppendBlobAt(irs::ColumnWriter& writer, irs::doc_id_t doc,
                    duckdb::string_t bytes);

  template<typename Insert>
  void WriteColumnBlock(duckdb::idx_t count, Insert&& insert);

  // Per-field tokenizer leases resolved once per sink: SwitchFieldImpl runs
  // per column per chunk, and re-resolving costs a catalog lookup plus an
  // analyzer pool round-trip each time.
  catalog::ColumnTokenizer& ResolveTokenizer(irs::field_id field_id);

  TokenizerProvider _tokenizer_provider;
  EntryInfoProvider _entry_info_provider;
  irs::containers::FlatHashMap<irs::field_id, catalog::ColumnTokenizer>
    _tokenizer_cache;
  Field _field;
  irs::field_id _id = irs::field_limits::invalid();
  irs::DictLayout _layout = irs::DictLayout::String;
  irs::SegmentSession* _trx;
  std::optional<irs::SegmentWriter::Batch> _document;

  irs::containers::FlatHashMap<irs::field_id, irs::ColumnWriter*>
    _column_writers;
  irs::ColumnWriter* _pk_column_writer = nullptr;
  catalog::PkColumnKind _pk;

  duckdb::ArenaAllocator _json_strings{duckdb::Allocator::DefaultAllocator()};
  irs::JsonLeafReader _json_reader{_json_strings};

  class StoreAppender final : public irs::StoreSink {
   public:
    void Bind(SearchSinkInsertBaseImpl& impl,
              irs::ColumnWriter& writer) noexcept {
      _impl = &impl;
      _writer = &writer;
    }

    void OnStore(irs::doc_id_t doc, irs::bytes_view store) final {
      _impl->AppendBlobAt(
        *_writer, doc,
        duckdb::string_t{reinterpret_cast<const char*>(store.data()),
                         static_cast<uint32_t>(store.size())});
    }

   private:
    SearchSinkInsertBaseImpl* _impl = nullptr;
    irs::ColumnWriter* _writer = nullptr;
  };

  struct InetBatch {
    std::array<duckdb::UnifiedVectorFormat, irs::pg::kInetChildCount> fields;
    irs::TokenBatch tokens;
    std::array<irs::DocRun,
               irs::TokenBatch::kCapacity / inet_terms::kV4MinTerms>
      runs;
    std::array<uint8_t, irs::TokenBatch::kCapacity / inet_terms::kV6MinTerms *
                          inet_terms::kV6LongTermBytes>
      bytes;
  };

  duckdb::RecursiveUnifiedVectorFormat _vec_fmt;
  std::unique_ptr<InetBatch> _inet_batch;
  StoreAppender _store_appender;
  std::vector<IndexedExpression> _indexed_expressions;
  std::vector<ConstraintKeyEncoder> _constraint_keys;
  irs::containers::FlatHashMap<ColumnId, std::vector<irs::field_id>>
    _terms_by_column;

  std::vector<JsonNumber> _json_numbers;
  std::vector<JsonNumber> _json_text_numbers;

  std::unique_ptr<PathBatch> _paths;
};

class DuckDBSearchSinkInsertWriter final : public DuckDBSinkIndexWriter,
                                           public SearchSinkInsertBaseImpl {
 public:
  DuckDBSearchSinkInsertWriter(
    irs::SegmentSession& trx, TokenizerProvider&& tokenizer_provider,
    std::span<const ColumnId> indexed_columns,
    EntryInfoProvider&& entry_info_provider = NoEntryInfoProvider(),
    catalog::PkColumnKind pk = catalog::PkColumnKind::Has)
    : SearchSinkInsertBaseImpl{trx, std::move(tokenizer_provider),
                               std::move(entry_info_provider), pk},
      _indexed{indexed_columns.begin(), indexed_columns.end()} {}

  void Init(duckdb::idx_t batch_size, const duckdb::Vector* pk) final {
    InitImpl(batch_size, pk);
  }

  bool SwitchColumn(const ColumnDescriptor& col, const duckdb::Vector& vec,
                    duckdb::idx_t count) final {
    if (_indexed.contains(col.id)) {
      SwitchFieldImpl(col.id, col.type, vec, count, true);
    }
    return false;
  }

  bool SwitchExpression(const ExpressionDescriptor& expr_desc,
                        const duckdb::Vector& vec, duckdb::idx_t count) final {
    SwitchExpressionImpl(expr_desc.field_id, expr_desc.type, vec, count);
    return false;
  }

  void Finish() final { FinishImpl(); }
  void Abort() final { AbortImpl(); }

 private:
  irs::containers::FlatHashSet<ColumnId> _indexed;
};

struct SearchTableInsertSink {
  std::unique_ptr<SearchSinkInsertBaseImpl> sink;
  uint64_t version = 0;
};

SearchTableInsertSink MakeSearchTableInsertSink(irs::SegmentSession& trx,
                                                const search::Store& shard,
                                                duckdb::Catalog& catalog,
                                                duckdb::ClientContext& context);

void WriteChunkToSearchSink(SearchSinkInsertBaseImpl& sink,
                            duckdb::DataChunk& chunk,
                            std::span<const ColumnId> column_ids,
                            duckdb::idx_t table_id,
                            duckdb::ClientContext& context,
                            std::span<const ColumnId> copied = {},
                            bool index = true);

}  // namespace sdb::connector
