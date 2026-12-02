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

#include <duckdb/main/client_context.hpp>

#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/merge_plan.hpp"
#include "iresearch/index/merge/merge_profile.hpp"
#include "iresearch/index/merge/merge_progress.hpp"
#include "iresearch/index/merge/merge_workers.hpp"
#include "iresearch/index/segment_directory.hpp"
#include "iresearch/index/segment_writer.hpp"

namespace irs {

[[nodiscard]] MergeWorkers MergeWorkersOf(duckdb::ClientContext& context);

[[nodiscard]] bool ExecuteMerge(MergePlan& plan);

[[nodiscard]] bool ExecuteMerge(duckdb::ClientContext& context,
                                MergePlan& plan);

[[nodiscard]] WrittenSegment MergeSegments(
  std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
  MergeDocMap& doc_map, const SegmentWriterOptions& options,
  duckdb::shared_ptr<duckdb::DedicatedPool> pool,
  const MergeProgress& progress = {}, MergeProfile* profile = nullptr,
  bool presorted = true);

[[nodiscard]] WrittenSegment MergeSegments(
  duckdb::ClientContext& context,
  std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
  MergeDocMap& doc_map, const SegmentWriterOptions& options,
  const MergeProgress& progress = {}, MergeProfile* profile = nullptr,
  bool presorted = true);

}  // namespace irs
