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

#include <absl/hash/hash.h>

#include <duckdb/common/file_system.hpp>
#include <duckdb/main/database.hpp>
#include <functional>
#include <memory>
#include <span>
#include <string_view>
#include <utility>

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
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/tracked.hpp"

#ifndef IRESEARCH_NO_VECTOR
#include "iresearch/formats/ivf/centroids.hpp"
#endif

namespace irs {

class CentroidsTree;
class HnswIndex;

class SegmentIndex final {
 public:
  explicit SegmentIndex(TrackedAllocator<> alloc);
  SegmentIndex(TrackedAllocator<> alloc, duckdb::DatabaseInstance& db,
               duckdb::FileSystem& fs, std::string_view root,
               std::string_view segment, const SegmentFileSizes& sizes,
               HnswBases& hnsw);
  SegmentIndex(TrackedAllocator<> alloc, duckdb::DatabaseInstance& db,
               IndexInputs inputs, HnswBases& hnsw);
  SegmentIndex(const SegmentIndex&) = delete;
  SegmentIndex& operator=(const SegmentIndex&) = delete;
  ~SegmentIndex();

  std::span<const field_id> FieldIds() const noexcept { return _ids; }
  std::span<const TermReader* const> Fields(field_id field) const;
  const HnswIndex* Hnsw(field_id field) const noexcept;
  const CentroidsTree* Centroids(field_id field) const noexcept;
  const duckdb::InputFile& File() const noexcept { return *_file; }
  const PostingsReader& Postings() const noexcept { return _postings; }
  const SegmentNorms& Norms() const noexcept { return _norms; }
  TrackedAllocator<> Allocator() noexcept {
    return TrackedAllocator<>{_budget};
  }
  TrackedAllocator<> Account() const noexcept {
    return TrackedAllocator<>{_budget.Parent()};
  }
  ArenaAllocator& Arena() noexcept { return _arena; }
  template<typename Self>
  auto&& Store(this Self&& self) noexcept {
    return std::forward<Self>(self)._store;
  }

  void AddPiece(FieldMeta meta, uint32_t width,
                TrackedScratchVector<byte_type>&& terms,
                TrackedVector<PieceTermReader::Entry>&& entries, uint64_t docs,
                uint64_t total_freq);
  size_t ReaderBytes() const noexcept;
  void OpenPostings(PostingsInputs postings) {
    _postings.Open(std::move(postings));
  }
  void OpenNorms(WrittenNorms&& norms) {
    if (norms.readable) {
      _norms = std::move(*norms.readable);
    } else {
      _norms = SegmentNorms{Allocator(), norms.file, norms.specs};
    }
  }

 private:
  struct FieldDicts {
    uint32_t first = 0;
    uint32_t count = 0;
  };

  void Adopt(IndexInputs inputs, HnswBases& hnsw);
  void AddDict(field_id field, ArenaUniquePtr<const TermReader> dict);

  LocalBudget _budget;
  ArenaAllocator _arena{_budget};
  duckdb::shared_ptr<duckdb::InputFile> _file;
  term_dict::BlockStore _store{Allocator()};
  TrackedVector<ArenaUniquePtr<const TermReader>> _readers{Allocator()};
  PostingsReader _postings;
  SegmentNorms _norms;
  TrackedVector<const TermReader*> _dicts{Allocator()};
  containers::TrackedFlatHashMap<field_id, FieldDicts> _by_id{Allocator()};
  TrackedVector<field_id> _ids{Allocator()};
  size_t _piece_bytes = 0;
#ifndef IRESEARCH_NO_VECTOR
  ArenaAllocator _frame_sizes{Account(), compression::kSizeChunks};
  containers::Fixed<HnswIndex> _hnsw;
  containers::TrackedFlatHashMap<field_id, const HnswIndex*> _hnsw_by_field{
    Allocator()};
  containers::NodeHashMap<
    field_id, CentroidsTree, absl::Hash<field_id>, std::equal_to<field_id>,
    TrackedAllocator<std::pair<const field_id, CentroidsTree>>>
    _centroids{Allocator()};
#endif
};

namespace term_dict {

inline TermPostings& TermReaderImpl::PostingsOf(IndexFeatures features,
                                                const PostingMeta& meta,
                                                PostingsSlot& slot) const {
  return _owner->Postings().Postings(_meta.index_features, features, meta,
                                     _has_score_bounds, slot);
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
