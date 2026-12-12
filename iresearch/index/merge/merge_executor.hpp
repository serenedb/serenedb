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

#include <cstddef>
#include <cstdint>
#include <functional>
#include <iresearch/common/unique_ptr.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/query_result.hpp>
#include <memory>
#include <optional>

#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/merge_plan.hpp"
#include "iresearch/index/merge/merge_profile.hpp"
#include "iresearch/index/merge/merge_progress.hpp"
#include "iresearch/index/merge/merge_work.hpp"
#include "iresearch/index/segment_directory.hpp"
#include "iresearch/index/segment_writer.hpp"
#include "iresearch/store/storage.hpp"

namespace irs {

struct StatementRun {
  StatementRun(duckdb::ClientContext& context, MergePlan& plan);

  MergePlan& plan;
  size_t threads;
  MergeStages stages;
  bool failed = false;
};

class MergeStatement {
 public:
  MergeStatement(duckdb::ClientContext& context, MergePlan& plan);
  MergeStatement(const MergeStatement&) = delete;
  MergeStatement& operator=(const MergeStatement&) = delete;

  void OnFinished(std::function<void()> callback);

  [[nodiscard]] bool Finish();

 private:
  StatementRun _run;
  duckdb::unique_ptr<duckdb::QueryResult> _result;
};

class RunningMerge {
 public:
  RunningMerge(duckdb::ClientContext& context,
               std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
               MergeDocMap& doc_map, const SegmentWriterOptions& options,
               const MergeProgress& progress = {}, bool presorted = true);
  RunningMerge(const RunningMerge&) = delete;
  RunningMerge& operator=(const RunningMerge&) = delete;
  ~RunningMerge();

  void OnFinished(std::function<void()> callback);

  [[nodiscard]] WrittenSegment Finish();

  const MergeProfile& Profile() const noexcept { return _plan.Profile(); }

 private:
  std::shared_ptr<const SegmentDirectory> _directory;
  uint64_t _id;
  FileTracker _tracker;
  MergePlan _plan;
  std::optional<MergeStatement> _statement;
  bool _merged = false;
};

[[nodiscard]] WrittenSegment MergeSegments(
  duckdb::ClientContext& context,
  std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
  MergeDocMap& doc_map, const SegmentWriterOptions& options,
  const MergeProgress& progress = {}, MergeProfile* profile = nullptr,
  bool presorted = true);

}  // namespace irs
