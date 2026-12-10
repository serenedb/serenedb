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

#include <cstdint>
#include <deque>
#include <iresearch/common/file_system.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/formats/index/index_meta.hpp"
#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/formats/index/term_dict_reader.hpp"
#include "iresearch/formats/index/term_dict_single.hpp"
#include "iresearch/formats/index/term_dict_store.hpp"
#include "iresearch/formats/piece_fields.hpp"
#include "iresearch/formats/posting/reader.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment_meta.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs {

inline constexpr std::string_view kFormatExt = "col";

class CentroidsTree;
class HnswIndex;

struct ColumnBytes {
  field_id id = field_limits::invalid();
  uint64_t bytes = 0;
};

uint64_t NullRowBytes(const duckdb::LogicalType& type);

class SegmentReader final {
 public:
  SegmentReader(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                std::string_view root, const SegmentFiles& files,
                SegmentMeta&& meta, HnswBases& hnsw);
  SegmentReader(duckdb::DatabaseInstance& db,
                duckdb::shared_ptr<duckdb::InputFile>&& file,
                SegmentMeta&& meta);
  SegmentReader(duckdb::DatabaseInstance& db,
                std::vector<std::unique_ptr<ColumnReader>> columns);
  SegmentReader(const SegmentReader&) = delete;
  SegmentReader& operator=(const SegmentReader&) = delete;
  ~SegmentReader();

  void OpenIndex(IndexInputs inputs, HnswBases& hnsw) {
    Adopt(std::move(inputs), hnsw, {});
  }

  bool HasColumn(field_id id) const noexcept { return _by_id.contains(id); }
  const ColumnReader* Column(field_id id) const noexcept;
  std::span<const ColumnReader* const> Columns() const noexcept {
    return _columns;
  }
  ReadContext& Ctx() noexcept { return _ctx; }
  const duckdb::InputFile* File() const noexcept { return _file.get(); }
  duckdb::DatabaseInstance& Database() const noexcept { return *_db; }
  std::span<const uint64_t> RowGroupStarts() const noexcept {
    return _row_group_starts;
  }
  std::span<const ColumnMeta> ColumnMetas() const noexcept {
    return _column_metas;
  }

  void SetDecodedBytes(std::span<const ColumnBytes> columns);
  std::vector<ColumnBytes> RecordedDecodedBytes() const;
  uint64_t DecodedBytes(field_id id) const noexcept;

  std::span<const field_id> FieldIds() const noexcept { return _ids; }
  std::span<const TermReader* const> Fields(field_id field) const;
  const HnswIndex* Hnsw(field_id field) const noexcept;
  const CentroidsTree* Centroids(field_id field) const noexcept;
  const PostingsReader& Postings() const noexcept { return _postings; }
  const SegmentNorms& Norms() const noexcept { return _norms; }
  template<typename Self>
  auto&& Store(this Self&& self) noexcept {
    return std::forward<Self>(self)._store;
  }

  PieceTermReader& AddPiece(FieldMeta meta, uint32_t width);
  void SealPiece(PieceTermReader& reader, uint64_t docs, uint64_t total_freq);
  size_t PieceBytes() const noexcept;
  void OpenPostings(PostingsInputs postings) {
    _postings.Open(std::move(postings));
  }
  void OpenNorms(SegmentNorms norms) noexcept { _norms = std::move(norms); }

 private:
  struct FieldDicts {
    uint32_t first = 0;
    uint32_t count = 0;
  };

  void AddColumn(std::unique_ptr<const ColumnReader> column);
  void MakeReaders();
  void Adopt(IndexInputs inputs, HnswBases& hnsw, std::string_view name);
  void AddDict(field_id field, const TermReader& dict);

  duckdb::DatabaseInstance* _db;
  duckdb::shared_ptr<duckdb::InputFile> _file;
  ReadContext _ctx;
  std::vector<uint64_t> _row_group_starts;
  std::vector<ColumnMeta> _column_metas;
  std::vector<const ColumnReader*> _columns;
  containers::FlatHashMap<field_id, std::unique_ptr<const ColumnReader>> _by_id;
  containers::FlatHashMap<field_id, uint64_t> _decoded;
  duckdb::shared_ptr<duckdb::InputFile> _index_file;
  term_dict::BlockStore _store;
  PostingsReader _postings;
  SegmentNorms _norms;
  std::vector<term_dict::TermReaderImpl> _keyed;
  std::deque<term_dict::SingleTermReader> _singles;
  std::deque<PieceTermReader> _pieces;
  std::vector<const TermReader*> _dicts;
  containers::FlatHashMap<field_id, FieldDicts> _by_field;
  std::vector<field_id> _ids;
#ifndef IRESEARCH_NO_VECTOR
  containers::FlatHashMap<field_id, std::unique_ptr<HnswIndex>> _hnsw;
  containers::FlatHashMap<field_id, std::unique_ptr<CentroidsTree>> _centroids;
#endif
};

void WriteSegmentColumns(duckdb::BinarySerializer& out,
                         const SegmentReader& columns);

namespace term_dict {

inline TermPostings::ptr TermReaderImpl::PostingsOf(
  IndexFeatures features, const PostingMeta& meta,
  TermPostings::ptr reuse) const {
  return _owner->Postings().Postings(_meta.index_features, features, meta,
                                     _has_score_bounds, std::move(reuse));
}

inline const BlockStore& TermReaderImpl::Store() const noexcept {
  return _owner->Store();
}

inline uint64_t TermReaderImpl::BlockOffset(size_t block) const noexcept {
  return Store().BlockOffset(_first_block + block);
}

inline bytes_view TermReaderImpl::Block(size_t block,
                                        PinnedRange& pinned) const {
  const uint64_t offset = BlockOffset(block);
  const uint64_t size = BlockOffset(block + 1) - offset;
  if (const auto* base = Store().Base()) {
    return {base + offset, size};
  }
  return {PinBlock(block, pinned), size};
}

}  // namespace term_dict
}  // namespace irs
