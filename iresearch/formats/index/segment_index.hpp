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

#include <deque>
#include <duckdb/common/file_system.hpp>
#include <duckdb/main/database.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/formats/index/idx_footer.hpp"
#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/formats/index/term_dict_reader.hpp"
#include "iresearch/formats/index/term_dict_single.hpp"
#include "iresearch/formats/index/term_dict_store.hpp"
#include "iresearch/formats/piece_fields.hpp"
#include "iresearch/formats/posting/reader.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs {

class CentroidsTree;
class HnswIndex;

void RebaseIndex(IdxFooter& footer, const SegmentStreams& streams);

IndexInputs OpenIndexPart(duckdb::shared_ptr<duckdb::InputFile> file,
                          std::string_view blob, const SegmentStreams& streams,
                          std::string_view filename);

class SegmentIndex final {
 public:
  SegmentIndex();
  SegmentIndex(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
               std::string_view root, std::string_view segment,
               const SegmentFileSizes& sizes, HnswBases& hnsw);
  SegmentIndex(duckdb::DatabaseInstance& db, IndexInputs inputs,
               HnswBases& hnsw);
  explicit SegmentIndex(std::vector<std::shared_ptr<const SegmentIndex>> parts);
  SegmentIndex(const SegmentIndex&) = delete;
  SegmentIndex& operator=(const SegmentIndex&) = delete;
  ~SegmentIndex();

  std::span<const field_id> FieldIds() const noexcept { return _ids; }
  std::span<const TermReader* const> Fields(field_id field) const;
  bool Has(field_id field) const noexcept {
    return _by_id.contains(field) || Hnsw(field);
  }
  const HnswIndex* Hnsw(field_id field) const noexcept;
  const CentroidsTree* Centroids(field_id field) const noexcept;
  const SegmentIndex& PartOf(field_id field) const noexcept;
  const SegmentNorms& NormsOf(field_id norm) const noexcept;
  const duckdb::InputFile& File() const noexcept { return *_file; }
  const PostingsReader& Postings() const noexcept { return _postings; }
  const PostingBases& Bases() const noexcept { return _bases; }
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

  void Adopt(duckdb::DatabaseInstance& db, IndexInputs inputs, HnswBases& hnsw);
  void AddDict(field_id field, const TermReader& dict);

  duckdb::shared_ptr<duckdb::InputFile> _file;
  term_dict::BlockStore _store;
  term_dict::Separators _separators;
  PostingsReader _postings;
  PostingBases _bases;
  SegmentNorms _norms;
  std::vector<term_dict::TermReaderImpl> _keyed;
  std::deque<term_dict::SingleTermReader> _singles;
  std::deque<PieceTermReader> _pieces;
  std::vector<const TermReader*> _dicts;
  containers::FlatHashMap<field_id, FieldDicts> _by_id;
  std::vector<field_id> _ids;
  std::vector<std::shared_ptr<const SegmentIndex>> _parts;
  containers::FlatHashMap<field_id, const SegmentIndex*> _owners;
#ifndef IRESEARCH_NO_VECTOR
  containers::FlatHashMap<field_id, std::unique_ptr<HnswIndex>> _hnsw;
  containers::FlatHashMap<field_id, std::unique_ptr<CentroidsTree>> _centroids;
#endif
};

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
  if (_small) {
    return {_small, size};
  }
  if (const auto* base = Store().Base()) {
    return {base + offset, size};
  }
  return {PinBlock(block, pinned), size};
}

}  // namespace term_dict
}  // namespace irs
