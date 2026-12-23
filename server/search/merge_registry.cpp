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

#include "search/merge_registry.h"

#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <utility>

#include "query/config.h"
#include "query/config_variable_names.h"

namespace sdb::search {
namespace {

duckdb::timestamp_tz_t Now() {
  return duckdb::timestamp_tz_t{duckdb::Timestamp::GetCurrentTimestamp()};
}

uint64_t MillisSince(std::chrono::steady_clock::time_point begin) {
  return static_cast<uint64_t>(
    std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - begin)
      .count());
}

size_t HistorySize() {
  return GetGlobalSetting(duckdb::DBConfig::GetConfig(irs::Runtime::Get().Db()),
                          kSdbMergesHistorySizeSetting)
    .GetValue<uint64_t>();
}

}  // namespace

MergeInfo DescribeMerge(uint64_t merge_id, duckdb::idx_t database,
                        duckdb::idx_t relation, MergeOrigin origin,
                        std::span<const irs::SegmentView> inputs) {
  MergeInfo info{
    .merge_id = merge_id,
    .database = database,
    .relation = relation,
    .origin = origin,
    .started = Now(),
  };
  info.inputs.reserve(inputs.size());
  for (const auto& input : inputs) {
    const uint64_t bytes = input.Base().Bytes();
    info.inputs.push_back(input.Id());
    info.input_docs += input.Docs();
    info.input_live_docs += input.LiveDocs();
    info.input_bytes += bytes;
    if (input.Docs() != 0) {
      info.estimated_bytes += static_cast<uint64_t>(
        static_cast<double>(bytes) * input.LiveDocs() / input.Docs());
    }
  }
  return info;
}

MergeRegistry::Entry::Entry(MergeRegistry& registry, MergeInfo info,
                            const irs::RunningMerge& merge)
  : _registry{registry},
    _info{std::move(info)},
    _merge{merge},
    _begin{std::chrono::steady_clock::now()} {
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
    .total_ms = MillisSince(_begin),
    .peak_memory = _merge.Status().peak_memory,
    .error = std::move(error),
  };
  const auto& profile = _merge.Profile();
  for (size_t step = 0; step != irs::kMergeStepCount; ++step) {
    finished.step_ms[step] =
      profile.Nanos(static_cast<irs::MergeStep>(step)) / 1'000'000;
  }
  const auto size = HistorySize();
  absl::MutexLock lock{&_registry._mutex};
  std::erase(_registry._running, this);
  _listed = false;
  finished.info = std::move(_info);
  _registry._history.Add(std::move(finished), size);
}

RunningMergeRow MergeRegistry::Entry::Snapshot() const {
  return {
    .info = _info,
    .elapsed_ms = MillisSince(_begin),
    .status = _merge.Status(),
  };
}

std::vector<RunningMergeRow> MergeRegistry::Running(
  duckdb::idx_t database) const {
  std::vector<RunningMergeRow> rows;
  absl::MutexLock lock{&_mutex};
  for (const auto* entry : _running) {
    if (entry->Database() == database) {
      rows.push_back(entry->Snapshot());
    }
  }
  return rows;
}

std::vector<FinishedMerge> MergeRegistry::History(duckdb::idx_t database) {
  auto rows = _history.Get(HistorySize());
  std::erase_if(rows,
                [&](const auto& row) { return row.info.database != database; });
  return rows;
}

}  // namespace sdb::search
