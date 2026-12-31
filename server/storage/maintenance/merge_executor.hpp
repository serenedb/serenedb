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
#include <memory>
#include <optional>

#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/plan.hpp"
#include "iresearch/index/merge/profile.hpp"
#include "iresearch/index/merge/progress.hpp"
#include "iresearch/index/merge/run.hpp"
#include "iresearch/index/merge/writer.hpp"
#include "iresearch/index/segment/directory.hpp"
#include "iresearch/index/segment/writer.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "server/session/result/query_result.hpp"

namespace irs {

class MergeStatement {
 public:
  MergeStatement(duckdb::ClientContext& context, MergePlan& plan);
  MergeStatement(const MergeStatement&) = delete;
  MergeStatement& operator=(const MergeStatement&) = delete;

  void OnFinished(std::function<void()> callback) {
    _result->OnFinished(std::move(callback));
  }

  void Finish();

 private:
  std::unique_ptr<duckdb::QueryResult> _result;
};

struct MergeStatus {
  uint64_t parts_done = 0;
  uint64_t parts_planned = 0;
  uint64_t memory = 0;
  uint64_t peak_memory = 0;
};

class RunningMerge {
 public:
  RunningMerge(duckdb::ClientContext& context,
               std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
               MergeDocMap& doc_map, const SegmentWriterOptions& options,
               const MergeProgress& progress = {}, bool presorted = true,
               MergeProgress makes_way = {});
  RunningMerge(const RunningMerge&) = delete;
  RunningMerge& operator=(const RunningMerge&) = delete;
  ~RunningMerge();

  void OnFinished(std::function<void()> callback) {
    _statement.OnFinished(std::move(callback));
  }

  [[nodiscard]] std::optional<WrittenSegment> Finish();

  const MergeProfile& Profile() const noexcept {
    return _merge.Plan().Profile();
  }

  MergeStatus Status() const noexcept;

  size_t Threads() const noexcept { return _threads; }

 private:
  SegmentMerge _merge;
  size_t _threads;
  MergeStatement _statement;
};

[[nodiscard]] std::unique_ptr<RunningMerge> StartMerge(
  duckdb::ClientContext& context, MergeWriter& writer, uint64_t id,
  const MergeProgress& progress, const Workers* workers, bool presorted = true,
  MergeProgress makes_way = {});

}  // namespace irs
