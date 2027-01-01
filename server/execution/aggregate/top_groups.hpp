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
  TopGroups(GroupKeys keys, size_t limit, size_t aggregates)
    : _keys{std::move(keys)}, _limit{limit}, _aggregates{aggregates} {}

  static std::shared_ptr<TopGroups> TryCreate(
    const duckdb::GroupedAggregateData& data, duckdb::PhysicalOperator& input);

  void Start() {
    _read = Read::Open;
    _counts_first = false;
  }
  void Stop() {
    _sampler.reset();
    _counts.reset();
  }
  std::string_view Way() const;

  bool IsOpen() const { return _read == Read::Open; }
  void StartLooks(duckdb::ClientContext& context, size_t looks, size_t rows,
                  size_t threads);
  void Look(size_t look, duckdb::DataChunk& rows, size_t read_rows) {
    _sampler->Look(look, rows, read_rows);
  }
  template<typename LookAt, typename CountKeys>
  void Choose(duckdb::ClientContext& context, const LookAt& look_at,
              const CountKeys& count_keys) {
    auto& steps = _sampler->Steps();
    steps.Run(0, _sampler->Looks(), look_at);
    steps.Run(1, 1, [&](size_t) {
      if (CountsFirst(context)) {
        count_keys();
      }
    });
  }

  bool KeepsGroups() const { return _read != Read::Keys; }
  bool ReadsWinners() const { return _read == Read::Winners; }
  bool StartNextRead(duckdb::Pipeline& pipeline, duckdb::Event& event,
                     duckdb::ClientContext& context,
                     absl::FunctionRef<void(size_t threads)> restart);

  const GroupKeys& Keys() const { return _keys; }
  GroupCounts* Counts() const { return _counts.get(); }

 private:
  enum class Read : uint8_t {
    None,
    Open,
    Keys,
    Winners,
    Everything,
  };

  bool CountsFirst(duckdb::ClientContext& context);
  bool PaysToCount(const KeySample& sample) const;

  const GroupKeys _keys;
  const size_t _limit;
  const size_t _aggregates;
  Read _read = Read::None;
  bool _counts_first = false;
  size_t _rows = 0;
  size_t _threads = 0;
  std::unique_ptr<KeySampler> _sampler;
  std::unique_ptr<GroupCounts> _counts;
};

}  // namespace irs
