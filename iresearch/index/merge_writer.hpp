////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <duckdb/common/file_system.hpp>
#include <duckdb/main/database.hpp>
#include <string>
#include <string_view>
#include <vector>
#include <yaclib/async/future.hpp>

#include "iresearch/formats/ann_build_env.hpp"
#include "iresearch/formats/column/col_reader.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/index/index_meta.hpp"
#include "iresearch/index/index_reader.hpp"
#include "iresearch/index/segment_reader_impl.hpp"
#include "iresearch/index/segment_writer_options.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/noncopyable.hpp"
#include "iresearch/utils/string.hpp"

namespace irs {

struct DocRemap {
  explicit DocRemap(IResourceManager& rm) noexcept : id_map{{rm}} {}

  doc_id_t base_id = doc_limits::invalid();
  ManagedVector<doc_id_t> id_map;

  bool IsMasked(doc_id_t src) const noexcept {
    SDB_ASSERT(id_map.empty() || src < id_map.size());
    return !id_map.empty() && doc_limits::eof(id_map[src]);
  }

  doc_id_t Remap(doc_id_t src) const noexcept {
    if (!id_map.empty()) {
      SDB_ASSERT(src < id_map.size());
      return id_map[src];
    }
    return base_id + (src - doc_limits::min());
  }
};

class MergeWriter : public util::Noncopyable {
 public:
  using FlushProgress = std::function<bool()>;

  struct ReaderCtx {
    ReaderCtx(const SubReader* reader, IResourceManager& rm) noexcept;
    ReaderCtx(const SubReader& reader, IResourceManager& rm) noexcept
      : ReaderCtx{&reader, rm} {}

    const SubReader* reader;
    DocRemap remap;
  };

  MergeWriter(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
              std::string_view root, const SegmentWriterOptions& options)
    : _fs{fs},
      _root{root},
      _readers{{IResourceManager::gNoop}},
      _scorer{options.scorer},
      _db{db},
      _field_options{options.field_options},
      _hnsw_bases{options.hnsw_bases},
      _released{options.released},
      _registry{options.registry} {}
  MergeWriter(MergeWriter&&) = default;
  MergeWriter& operator=(MergeWriter&&) = delete;

  template<typename Iterator>
  void Reset(Iterator begin, Iterator end) {
    _readers.reserve(_readers.size() + std::distance(begin, end));
    while (begin != end) {
      _readers.emplace_back(*begin++, _readers.get_allocator().Manager());
    }
  }

  // Flush all added readers into a single segment.
  auto Flush(SegmentMeta& segment, const FlushProgress& progress = {},
             const AnnBuildEnv* env = nullptr)
    -> yaclib::Future<std::shared_ptr<const FileTracker>>;

  std::shared_ptr<const SegmentReaderImpl> FlushPiece(SegmentMeta& segment,
                                                      uint64_t id);

  SegmentInputs TakeInputs() noexcept { return std::move(_inputs); }

  const ReaderCtx& operator[](size_t i) const noexcept {
    SDB_ASSERT(i < _readers.size());
    return _readers[i];
  }

 private:
  duckdb::FileSystem& _fs;
  std::string _root;
  ManagedVector<ReaderCtx> _readers;
  ScorerPtr _scorer;
  duckdb::DatabaseInstance& _db;
  // Non-owning; the caller pins it for the whole merge.
  const IndexFieldOptions* _field_options = nullptr;
  std::shared_ptr<HnswBases> _hnsw_bases;
  std::shared_ptr<ReleasedSegments> _released;
  std::shared_ptr<SegmentRegistry> _registry;
  SegmentInputs _inputs;
};

static_assert(std::is_nothrow_move_constructible_v<MergeWriter>);

}  // namespace irs
