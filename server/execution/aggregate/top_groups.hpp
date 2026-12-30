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

#include <absl/functional/function_ref.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>
#include <utility>

#include "server/execution/aggregate/group_counts.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/aggregate/key_looks.hpp"

namespace duckdb {

class ClientContext;
class Event;
class PhysicalOperator;
class Pipeline;

}  // namespace duckdb
namespace irs {

class TopGroups {
 public:
  struct Trial {
    size_t chunks = 0;
    size_t rows = 0;
    size_t noted_chunks = 0;
    size_t noted_rows = 0;
    size_t next_look = 1;
    size_t rows_to_look_at = 0;
    std::unique_ptr<KeyLook> look;
  };

  TopGroups(GroupKeys keys, GroupKeys input_keys, size_t bytes_per_group,
            size_t limit)
    : _keys{std::move(keys)},
      _input_keys{std::move(input_keys)},
      _bytes_per_group{bytes_per_group},
      _limit{limit} {}

  static std::shared_ptr<TopGroups> TryCreate(
    const duckdb::GroupedAggregateData& data, duckdb::PhysicalOperator& input,
    size_t bytes_per_group);

  void Start();
  void Stop() {
    _shared.reset();
    _counts.reset();
  }
  std::string_view Way() const;

  bool IsTrial() const { return _read == Read::Trial; }
  bool EndsTrial() const {
    return IsTrial() && _counts_first.load(std::memory_order_relaxed);
  }
  bool CountsFirstAfter(duckdb::ClientContext& context, Trial& trial,
                        duckdb::DataChunk& chunk);
  bool KeepsGroups() const { return !EndsTrial() && _read != Read::Counts; }
  bool ReadsWinners() const { return _read == Read::Winners; }
  bool ReadsAgain(duckdb::Pipeline& pipeline, duckdb::Event& event,
                  duckdb::ClientContext& context,
                  absl::FunctionRef<void(size_t threads)> restart);

  const GroupKeys& Keys() const { return _keys; }
  GroupCounts* Counts() const { return _counts.get(); }
  void SetScan(duckdb::ClientContext& context, size_t windows,
               size_t live_windows, const void* version);
  bool Reads(const void* version) const { return _version == version; }
  void PassWindows(size_t windows) {
    if (_shared) {
      _shared->passed_windows.fetch_add(windows, std::memory_order_relaxed);
    }
  }

 private:
  enum class Read : uint8_t {
    None,
    Trial,
    Counts,
    Winners,
    Everything,
  };

  struct Shared {
    std::atomic<size_t> chunks{0};
    std::atomic<size_t> rows{0};
    std::atomic<size_t> passed_windows{0};
    std::atomic<size_t> looks_taken{0};
    std::atomic<size_t> next_look{0};
    KeyLooks looks;
  };
  struct ReadSoFar {
    size_t rows;
    double rows_passed;
    double rows_of_table;
    double rows_to_come;
  };

  ReadSoFar Note(Trial& trial);
  size_t RowsToLookAt(Trial& trial);
  bool PaysToCount(const KeysMet& met, const ReadSoFar& read,
                   double memory) const;

  const GroupKeys _keys;
  const GroupKeys _input_keys;
  const size_t _bytes_per_group;
  const size_t _limit;
  Read _read = Read::None;
  std::atomic<bool> _counts_first{false};
  std::unique_ptr<Shared> _shared;
  size_t _windows = 0;
  size_t _live_windows = 0;
  double _least_rows = 0;
  const void* _version = nullptr;
  std::unique_ptr<GroupCounts> _counts;
};

}  // namespace irs
