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
  TopGroups(GroupKeys keys, size_t limit, size_t aggregates,
            size_t rows_expected)
    : _keys{std::move(keys)},
      _limit{limit},
      _aggregates{aggregates},
      _rows_expected{rows_expected} {}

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
  size_t LeastRows(size_t threads) const;
  size_t RowsExpected() const { return _rows_expected; }
  void StartLooks(duckdb::ClientContext& context, size_t looks, size_t rows,
                  size_t threads);
  size_t MostReadPerLook() const { return _most_read_per_look; }
  size_t KeysPerLook() const { return _keys_per_look; }
  bool LooksOn(size_t look) const {
    return _sampler->RunsSeen(look) < _keys_per_look;
  }
  void Look(size_t look, duckdb::DataChunk& rows, size_t read_rows) {
    _sampler->Add(look, rows, read_rows);
  }
  bool PassesFew() const;
  bool Weigh();
  bool CountsFirst(duckdb::ClientContext& context);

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

  bool PaysToCount(const KeySample& sample, double rare_keys) const;

  const GroupKeys _keys;
  const size_t _limit;
  const size_t _aggregates;
  const size_t _rows_expected;
  Read _read = Read::None;
  bool _counts_first = false;
  size_t _rows = 0;
  size_t _most_read_per_look = 0;
  size_t _keys_per_look = 0;
  size_t _threads = 0;
  std::unique_ptr<KeySampler> _sampler;
  std::unique_ptr<GroupCounts> _counts;
};

}  // namespace irs
