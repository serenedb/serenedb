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

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <tuple>
#include <utility>

#include "server/execution/aggregate/group_counts.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/aggregate/radix_partitioned_hashtable.hpp"

namespace duckdb {

class ClientContext;
class Event;
class PhysicalOperator;
class Pipeline;

}  // namespace duckdb
namespace irs {

class TopGroups {
 public:
  using LookAtGroups = absl::FunctionRef<std::optional<duckdb::GroupsSeen>(
    std::span<uint64_t> key_bits)>;

  struct Trial {
    bool Add(size_t more_rows);

    size_t chunks = 0;
    size_t rows = 0;
    size_t next_judgement = 1;
    size_t noted_chunks = 0;
    size_t noted_rows = 0;
    duckdb::GroupsSeen seen;
  };

  TopGroups(GroupKeys keys, size_t limit)
    : _keys{std::move(keys)}, _limit{limit} {}

  static std::shared_ptr<TopGroups> TryCreate(
    const duckdb::GroupedAggregateData& data, duckdb::PhysicalOperator& input);

  void Start();
  void Stop() { _counts.reset(); }
  std::string_view Way() const;

  bool IsTrial() const { return _read == Read::Trial; }
  bool EndsTrial() const {
    return IsTrial() && _counts_first.load(std::memory_order_relaxed);
  }
  bool Judge(duckdb::ClientContext& context, Trial& trial, size_t threads,
             LookAtGroups look_at_groups);
  bool KeepsGroups() const { return !EndsTrial() && _read != Read::Counts; }
  bool ReadsWinners() const { return _read == Read::Winners; }
  bool ReadsAgain(duckdb::Pipeline& pipeline, duckdb::Event& event,
                  duckdb::ClientContext& context,
                  absl::FunctionRef<void(size_t threads)> restart);

  const GroupKeys& Keys() const { return _keys; }
  GroupCounts* Counts() const { return _counts.get(); }
  void SetScan(size_t windows, size_t live_windows, const void* version);
  bool Reads(const void* version) const { return _version == version; }

 private:
  static constexpr size_t kRowsPerLook = 2 * STANDARD_VECTOR_SIZE;
  static constexpr size_t kKeyBits = size_t{1} << 16;

  enum class Read : uint8_t {
    None,
    Trial,
    Counts,
    Winners,
    Everything,
  };

  using Facts = std::array<double, sizeof(duckdb::GroupsSeen) / sizeof(double)>;

  duckdb::GroupsSeen Add(Trial& trial, const duckdb::GroupsSeen& seen,
                         std::span<const uint64_t> key_bits);
  double KeysSeen(const duckdb::GroupsSeen& seen) const;
  bool PaysToCount(duckdb::ClientContext& context,
                   const duckdb::GroupsSeen& seen, double rows) const;

  const GroupKeys _keys;
  const size_t _limit;
  Read _read = Read::None;
  std::atomic<bool> _counts_first{false};
  ABSL_CACHELINE_ALIGNED std::atomic<size_t> _read_chunks{0};
  std::atomic<size_t> _read_rows{0};
  std::atomic<size_t> _next_decision{0};
  std::array<std::atomic<double>, std::tuple_size_v<Facts>> _seen{};
  ABSL_CACHELINE_ALIGNED std::array<std::atomic<uint64_t>, kKeyBits / 64>
    _keys_seen{};
  ABSL_CACHELINE_ALIGNED size_t _windows = 0;
  size_t _live_windows = 0;
  const void* _version = nullptr;
  std::unique_ptr<GroupCounts> _counts;
};

}  // namespace irs
