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

#include <cstddef>
#include <cstdint>
#include <memory>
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
  TopGroups(GroupKeys keys, size_t groups, size_t bytes_per_group, size_t limit)
    : _keys{std::move(keys)},
      _groups{groups},
      _bytes_per_group{bytes_per_group},
      _limit{limit} {}

  static std::shared_ptr<TopGroups> TryCreate(
    const duckdb::GroupedAggregateData& data, duckdb::PhysicalOperator& input,
    size_t groups, size_t bytes_per_group);

  void Start() {
    _read = Read::Sample;
    _counts_first = false;
  }
  void Stop() { _counts.reset(); }
  std::string_view Way() const;

  bool MayCount() const;
  bool CountsFirst(duckdb::ClientContext& context, const KeySample& sample);
  void StartCounting(duckdb::ClientContext& context, size_t windows,
                     const void* version);
  bool KeepsGroups() const { return _read != Read::Counts; }
  bool ReadsWinners() const { return _read == Read::Winners; }
  bool ReadsAgain(duckdb::Pipeline& pipeline, duckdb::Event& event,
                  duckdb::ClientContext& context,
                  absl::FunctionRef<void(size_t threads)> restart);

  const GroupKeys& Keys() const { return _keys; }
  size_t Limit() const { return _limit; }
  GroupCounts* Counts() const { return _counts.get(); }
  bool Reads(const void* version) const { return _version == version; }

 private:
  enum class Read : uint8_t {
    None,
    Sample,
    Counts,
    Winners,
    Everything,
  };

  const GroupKeys _keys;
  const size_t _groups;
  const size_t _bytes_per_group;
  const size_t _limit;
  Read _read = Read::None;
  bool _counts_first = false;
  const void* _version = nullptr;
  std::unique_ptr<GroupCounts> _counts;
};

}  // namespace irs
