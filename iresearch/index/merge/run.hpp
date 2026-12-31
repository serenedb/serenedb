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

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include "iresearch/index/files.hpp"
#include "iresearch/index/merge/admission.hpp"
#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/plan.hpp"
#include "iresearch/index/merge/profile.hpp"
#include "iresearch/index/merge/progress.hpp"
#include "iresearch/index/merge/work.hpp"
#include "iresearch/index/segment/directory.hpp"
#include "iresearch/index/segment/writer.hpp"
#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/operator_result_type.hpp"
#include "iresearch/runtime/client_context.hpp"

namespace irs {

size_t MergeThreads(duckdb::ClientContext& context, const MergePlan& plan);

class MergeRun {
 public:
  struct Worker {
    std::unique_ptr<MergeUnitItem> item;
    StageUnit unit;
    uint64_t memory = 0;
  };

  MergeRun(duckdb::ClientContext& context, MergePlan& plan,
           duckdb::StateWithBlockableTasks& blocked);
  MergeRun(const MergeRun&) = delete;
  MergeRun& operator=(const MergeRun&) = delete;
  ~MergeRun();

  size_t Threads() const noexcept { return _threads; }

  duckdb::SourceResultType Step(Worker& worker,
                                const duckdb::InterruptState& interrupt);

 private:
  using Clock = std::chrono::steady_clock;

  duckdb::SourceResultType Work(Worker& worker,
                                const duckdb::InterruptState& interrupt);
  bool Rests(Clock::time_point now) const;
  void Finish(const Worker& worker, bool ok);
  void Resize(bool computed);
  void WakeSpare();

  MergePlan& _plan;
  duckdb::StateWithBlockableTasks& _blocked;
  size_t _threads;
  std::atomic<size_t> _width = 1;
  std::vector<duckdb::InterruptState> _spare;
  MergeStages _stages;
  std::unique_ptr<duckdb::TemporaryMemoryState> _reservation;
  std::shared_ptr<MergeAdmission> _admission;
  std::shared_ptr<MergeWaker> _waker;
  Clock::time_point _rests_until;
  bool _works = false;
};

class SegmentMerge {
 public:
  SegmentMerge(std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
               MergeDocMap& doc_map, const SegmentWriterOptions& options,
               const MergeProgress& progress = {}, bool presorted = true,
               MergeProgress makes_way = {});
  SegmentMerge(const SegmentMerge&) = delete;
  SegmentMerge& operator=(const SegmentMerge&) = delete;
  ~SegmentMerge();

  MergePlan& Plan() noexcept { return _plan; }
  const MergePlan& Plan() const noexcept { return _plan; }

  [[nodiscard]] std::optional<WrittenSegment> Finish();

 private:
  std::shared_ptr<const SegmentDirectory> _directory;
  uint64_t _id;
  FileTracker _tracker;
  MergePlan _plan;
  bool _merged = false;
};

void RunMerge(duckdb::ClientContext& context, MergePlan& plan);

std::optional<WrittenSegment> MergeSegments(
  duckdb::ClientContext& context,
  std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
  MergeDocMap& doc_map, const SegmentWriterOptions& options,
  const MergeProgress& progress = {}, MergeProfile* profile = nullptr,
  bool presorted = true);

}  // namespace irs
