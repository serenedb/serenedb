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
#include <optional>
#include <string_view>
#include <utility>

#include "server/execution/aggregate/group_counts.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/aggregate/key_sample.hpp"

namespace duckdb {

class ClientContext;
class Event;
class PhysicalOperator;
class Pipeline;

}  // namespace duckdb
namespace irs {

class TopGroups {
 public:
  TopGroups(GroupKeys keys, size_t bytes_per_group, size_t limit,
            size_t aggregates, bool depends_on_order)
    : _keys{std::move(keys)},
      _bytes_per_group{bytes_per_group},
      _limit{limit},
      _aggregates{aggregates},
      _depends_on_order{depends_on_order} {}

  static std::shared_ptr<TopGroups> TryCreate(
    const duckdb::GroupedAggregateData& data, duckdb::PhysicalOperator& input,
    size_t bytes_per_group);

  void Start() {
    _read = Read::Trial;
    _counts_first = false;
  }
  void Stop() {
    _sampler.reset();
    _counts.reset();
  }
  std::string_view Way() const;

  bool IsTrial() const { return _read == Read::Trial; }
  bool DependsOnOrder() const { return _depends_on_order; }
  void StartTrial(duckdb::ClientContext& context, size_t places, size_t windows,
                  const void* version);
  bool IsDecided() const { return _sampler->IsOver(); }
  bool Look(size_t place, duckdb::DataChunk& rows) {
    return _sampler->Look(place, rows);
  }
  void Leave(duckdb::ClientContext& context, size_t place, size_t windows);
  bool EndsTrial() const {
    return IsTrial() && _counts_first.load(std::memory_order_relaxed);
  }

  bool KeepsGroups() const { return !EndsTrial() && _read != Read::Counts; }
  bool ReadsWinners() const { return _read == Read::Winners; }
  bool ReadsAgain(duckdb::Pipeline& pipeline, duckdb::Event& event,
                  duckdb::ClientContext& context,
                  absl::FunctionRef<void(size_t threads)> restart);

  const GroupKeys& Keys() const { return _keys; }
  GroupCounts* Counts() const { return _counts.get(); }
  bool Reads(const void* version) const { return _version == version; }

 private:
  enum class Read : uint8_t {
    None,
    Trial,
    Counts,
    Winners,
    Everything,
  };

  std::optional<bool> PaysToCount(duckdb::ClientContext& context,
                                  const KeySample& sample) const;

  const GroupKeys _keys;
  const size_t _bytes_per_group;
  const size_t _limit;
  const size_t _aggregates;
  const bool _depends_on_order;
  Read _read = Read::None;
  std::atomic<bool> _counts_first{false};
  size_t _windows = 0;
  const void* _version = nullptr;
  std::unique_ptr<KeySampler> _sampler;
  std::unique_ptr<GroupCounts> _counts;
};

}  // namespace irs
