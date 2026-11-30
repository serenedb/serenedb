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

#include "iresearch/index/merge/merge_order.hpp"

#include <algorithm>

#include "iresearch/utils/assert.hpp"

namespace irs {

MergeOrder::MergeOrder(size_t inputs, uint64_t rows, IResourceManager& memory)
  : _narrow{{memory}},
    _wide{{memory}},
    _permutation{{memory}},
    _checkpoints(inputs, 0),
    _live(inputs, 0),
    _inputs{inputs} {
  SDB_ASSERT(inputs <= kSortedMergeInputsMax);
  if (inputs > kNarrowInputs) {
    _wide.resize(rows);
  } else {
    _narrow.resize(rows);
  }
}

bool MergeOrder::FinishStep() {
  SDB_ASSERT(_counted % kCheckpointRows == 0);
  const auto end = std::min(Rows(), _counted + kCheckpointRows);
  const auto ids = Inputs();
  for (auto row = _counted; row != end; ++row) {
    ++_live[ids[row]];
  }
  if (end - _counted == kCheckpointRows) {
    _checkpoints.insert(_checkpoints.end(), _live.begin(), _live.end());
  }
  _counted = end;
  return _counted != Rows();
}

void MergeOrder::LiveRowsBefore(uint64_t row, std::span<uint64_t> live) const {
  SDB_ASSERT(row <= Rows());
  SDB_ASSERT(live.size() == _inputs);
  const auto checkpoint = row / kCheckpointRows;
  std::copy_n(_checkpoints.begin() + checkpoint * _inputs, _inputs,
              live.begin());
  const auto ids = Inputs();
  for (auto r = checkpoint * kCheckpointRows; r != row; ++r) {
    ++live[ids[r]];
  }
}

}  // namespace irs
