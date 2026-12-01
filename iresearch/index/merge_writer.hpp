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

#include <functional>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/index/segment.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/index/segment_writer.hpp"
#include "iresearch/utils/noncopyable.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

struct DocRemap {
  explicit DocRemap(TrackedAllocator<> alloc) : id_map{alloc} {}

  doc_id_t base_id = doc_limits::invalid();
  TrackedVector<doc_id_t> id_map;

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
    ReaderCtx(const SegmentView& reader, TrackedAllocator<> alloc) noexcept
      : reader{&reader}, remap{alloc} {}

    const SegmentView* reader;
    DocRemap remap;
  };

  MergeWriter(std::shared_ptr<const SegmentDirectory> directory,
              const SegmentWriterOptions& options, TrackedAllocator<> alloc);

  void Reset(std::span<const SegmentView> sources);

  WrittenSegment Flush(uint64_t id, const FlushProgress& progress = {},
                       const Workers* workers = nullptr);

  WrittenSegment FlushPiece(uint64_t id);

  doc_id_t Base(size_t i) const noexcept {
    SDB_ASSERT(i < _readers.size());
    return _readers[i].remap.base_id;
  }

  const ReaderCtx& operator[](size_t i) const noexcept {
    SDB_ASSERT(i < _readers.size());
    return _readers[i];
  }

 private:
  std::shared_ptr<const SegmentDirectory> _directory;
  TrackedAllocator<> _alloc;
  TrackedVector<ReaderCtx> _readers;
  ScorerPtr _scorer;
  const IndexFieldOptions* _field_options;
};

}  // namespace irs
