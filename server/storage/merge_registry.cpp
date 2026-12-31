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

#include "server/storage/merge_registry.hpp"

#include <utility>

#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/timestamp.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::search {
namespace {

duckdb::timestamp_tz_t Now() {
  return duckdb::timestamp_tz_t{duckdb::Timestamp::GetCurrentTimestamp()};
}

size_t HistorySize() {
  return duckdb::Settings::Get<duckdb::SdbMergesHistorySizeSetting>(
    irs::Runtime::Get().Config());
}

}  // namespace

MergeInfo DescribeMerge(uint64_t merge_id, uint64_t store, MergeOrigin origin,
                        std::span<const irs::SegmentView> inputs) {
  MergeInfo info{
    .merge_id = merge_id,
    .store = store,
    .origin = origin,
    .started = Now(),
  };
  const bool keeps_deleted = origin == MergeOrigin::Pieces;
  info.inputs.reserve(inputs.size());
  for (const auto& input : inputs) {
    const uint64_t bytes = input.Base().Bytes();
    info.inputs.push_back(input.Id());
    info.input_docs += input.Docs();
    info.input_live_docs += input.LiveDocs();
    info.input_bytes += bytes;
    SDB_ASSERT(input.Docs() != 0);
    const auto kept = keeps_deleted ? input.Docs() : input.LiveDocs();
    info.estimated_bytes +=
      static_cast<uint64_t>(static_cast<double>(bytes) * kept / input.Docs());
  }
  return info;
}

MergeRegistry::Entry::Entry(MergeRegistry& registry, MergeInfo info,
                            const irs::RunningMerge& merge)
  : _registry{registry},
    _info{std::move(info)},
    _merge{merge},
    _begin{duckdb::TimePoint::Tick()} {
  _info.threads = static_cast<uint32_t>(merge.Threads());
  absl::MutexLock lock{&_registry._mutex};
  _registry._running.push_back(this);
}

MergeRegistry::Entry::~Entry() {
  if (!_listed) {
    return;
  }
  absl::MutexLock lock{&_registry._mutex};
  std::erase(_registry._running, this);
}

void MergeRegistry::Entry::Finish(MergeEnd end, uint64_t output_docs,
                                  uint64_t output_bytes, std::string error) {
  SDB_ASSERT(_listed);
  FinishedMerge finished{
    .finished = Now(),
    .end = end,
    .output_docs = output_docs,
    .output_bytes = output_bytes,
    .total_ms = static_cast<uint64_t>(_begin.ElapsedMillis()),
    .peak_memory = _merge.Status().peak_memory,
    .error = std::move(error),
  };
  const auto& profile = _merge.Profile();
  for (size_t step = 0; step != irs::kMergeStepCount; ++step) {
    finished.step_ms[step] =
      profile.Nanos(static_cast<irs::MergeStep>(step)) / 1'000'000;
  }
  const auto size = HistorySize();
  {
    absl::MutexLock lock{&_registry._mutex};
    std::erase(_registry._running, this);
    _listed = false;
  }
  finished.info = std::move(_info);
  _registry._history.Add(std::move(finished), size);
}

RunningMergeRow MergeRegistry::Entry::Snapshot() const {
  return {
    .info = _info,
    .elapsed_ms = static_cast<uint64_t>(_begin.ElapsedMillis()),
    .status = _merge.Status(),
  };
}

std::vector<RunningMergeRow> MergeRegistry::Running() const {
  std::vector<RunningMergeRow> rows;
  absl::MutexLock lock{&_mutex};
  rows.reserve(_running.size());
  for (const auto* entry : _running) {
    rows.push_back(entry->Snapshot());
  }
  return rows;
}

std::vector<FinishedMerge> MergeRegistry::History() {
  return _history.Get(HistorySize());
}

}  // namespace sdb::search
