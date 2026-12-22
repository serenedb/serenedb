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

#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/merge_plan.hpp"
#include "iresearch/index/merge/merge_profile.hpp"
#include "iresearch/index/merge/merge_progress.hpp"
#include "iresearch/index/segment.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/index/segment_writer.hpp"
#include "iresearch/utils/noncopyable.hpp"

namespace irs {

WrittenSegment OpenMerged(
  const std::shared_ptr<const SegmentDirectory>& directory,
  FileTracker& tracker, uint64_t id, MergePlan& plan);

[[nodiscard]] std::optional<WrittenSegment> MergeSegments(
  const std::shared_ptr<const SegmentDirectory>& directory, uint64_t id,
  MergeDocMap& doc_map, const SegmentWriterOptions& options,
  const MergeProgress& progress = {}, MergeProfile* profile = nullptr,
  bool presorted = true);

class MergeWriter : public util::Noncopyable {
 public:
  using ReaderCtx = MergeInput;

  MergeWriter(std::shared_ptr<const SegmentDirectory> directory,
              const SegmentWriterOptions& options);

  void Reset(std::span<const SegmentView> sources);

  std::optional<WrittenSegment> Flush(uint64_t id,
                                      const MergeProgress& progress = {},
                                      bool presorted = true) {
    return MergeSegments(_directory, id, _readers, _options, progress, nullptr,
                         presorted);
  }

  WrittenSegment FlushPiece(uint64_t id);

  const std::shared_ptr<const SegmentDirectory>& Directory() const noexcept {
    return _directory;
  }
  const SegmentWriterOptions& Options() const noexcept { return _options; }
  MergeDocMap& Readers() noexcept { return _readers; }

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
