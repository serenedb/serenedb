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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <cstdint>
#include <iresearch/common/time_point.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/timestamp_base.hpp>
#include <magic_enum/magic_enum.hpp>
#include <span>
#include <string>
#include <vector>

#include "iresearch/index/merge/merge_executor.hpp"
#include "iresearch/index/merge/merge_profile.hpp"
#include "iresearch/index/segment_view.hpp"
#include "utils/run_history.h"

namespace sdb::search {

enum class MergeOrigin : uint8_t {
  Background,
  Rewrite,
  WriteOut,
  Pieces,
  Vacuum,
};

enum class MergeEnd : uint8_t {
  Merged,
  Failed,
  Stopped,
};

struct MergeInfo {
  uint64_t merge_id = 0;
  duckdb::idx_t database = 0;
  duckdb::idx_t relation = 0;
  MergeOrigin origin = MergeOrigin::Background;
  uint32_t threads = 0;
  duckdb::timestamp_tz_t started{0};
  std::vector<uint64_t> inputs;
  uint64_t input_docs = 0;
  uint64_t input_live_docs = 0;
  uint64_t input_bytes = 0;
  uint64_t estimated_bytes = 0;
};

MergeInfo DescribeMerge(uint64_t merge_id, duckdb::idx_t database,
                        duckdb::idx_t relation, MergeOrigin origin,
                        std::span<const irs::SegmentView> inputs);

struct WaitingMerge {
  duckdb::idx_t database = 0;
  duckdb::idx_t relation = 0;
  duckdb::timestamp_tz_t since{0};
};

struct RunningMergeRow {
  MergeInfo info;
  uint64_t elapsed_ms = 0;
  irs::MergeStatus status;
};

struct FinishedMerge {
  MergeInfo info;
  duckdb::timestamp_tz_t finished{0};
  MergeEnd end = MergeEnd::Merged;
  uint64_t output_docs = 0;
  uint64_t output_bytes = 0;
  uint64_t total_ms = 0;
  std::array<uint64_t, irs::kMergeStepCount> step_ms{};
  uint64_t peak_memory = 0;
  std::string error;
};

class MergeRegistry {
 public:
  class [[nodiscard]] Entry {
   public:
    Entry(MergeRegistry& registry, MergeInfo info,
          const irs::RunningMerge& merge);
    ~Entry();

    Entry(const Entry&) = delete;
    Entry& operator=(const Entry&) = delete;

    void Finish(MergeEnd end, uint64_t output_docs, uint64_t output_bytes,
                std::string error = {});

    RunningMergeRow Snapshot() const;

    duckdb::idx_t Database() const noexcept { return _info.database; }

   private:
    MergeRegistry& _registry;
    MergeInfo _info;
    const irs::RunningMerge& _merge;
    duckdb::TimePoint _begin;
    bool _listed = true;
  };

  std::vector<RunningMergeRow> Running(duckdb::idx_t database) const;
  std::vector<FinishedMerge> History(duckdb::idx_t database);

 private:
  mutable absl::Mutex _mutex;
  std::vector<Entry*> _running ABSL_GUARDED_BY(_mutex);
  utils::RunHistory<FinishedMerge> _history;
};

}  // namespace sdb::search
namespace magic_enum {

template<>
constexpr customize::customize_t customize::enum_name<sdb::search::MergeOrigin>(
  sdb::search::MergeOrigin value) noexcept {
  using sdb::search::MergeOrigin;
  switch (value) {
    case MergeOrigin::Background:
      return "background";
    case MergeOrigin::Rewrite:
      return "rewrite";
    case MergeOrigin::WriteOut:
      return "write_out";
    case MergeOrigin::Pieces:
      return "pieces";
    case MergeOrigin::Vacuum:
      return "vacuum";
  }
  return invalid_tag;
}

template<>
constexpr customize::customize_t customize::enum_name<sdb::search::MergeEnd>(
  sdb::search::MergeEnd value) noexcept {
  using sdb::search::MergeEnd;
  switch (value) {
    case MergeEnd::Merged:
      return "merged";
    case MergeEnd::Failed:
      return "failed";
    case MergeEnd::Stopped:
      return "stopped";
  }
  return invalid_tag;
}

}  // namespace magic_enum
