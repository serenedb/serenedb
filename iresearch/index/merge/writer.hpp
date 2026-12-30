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
#include <optional>
#include <span>
#include <vector>

#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/progress.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/index/segment/writer.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/meta/noncopyable.hpp"

namespace irs {

class MergeWriter : public util::Noncopyable {
 public:
  using FlushProgress = std::function<bool()>;

  using ReaderCtx = MergeInput;

  MergeWriter(std::shared_ptr<const SegmentDirectory> directory,
              const SegmentWriterOptions& options)
    : _directory{std::move(directory)}, _options{options} {}

  void Reset(std::span<const SegmentView> sources);

  std::optional<WrittenSegment> Flush(duckdb::ClientContext& context,
                                      uint64_t id,
                                      const FlushProgress& progress = {},
                                      const Workers* workers = nullptr,
                                      bool presorted = true);

  WrittenSegment FlushPiece(uint64_t id);

  const std::shared_ptr<const SegmentDirectory>& Directory() const noexcept {
    return _directory;
  }
  MergeDocMap& Inputs() noexcept { return _readers; }
  SegmentWriterOptions Options(const Workers* workers) const;

  uint32_t Base(size_t i) const noexcept {
    SDB_ASSERT(i < _readers.size());
    return _readers[i].remap.base_id;
  }

  const ReaderCtx& operator[](size_t i) const noexcept {
    SDB_ASSERT(i < _readers.size());
    return _readers[i];
  }

 private:
  std::shared_ptr<const SegmentDirectory> _directory;
  MergeDocMap _readers;
  SegmentWriterOptions _options;
};

}  // namespace irs
