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

#include <absl/synchronization/mutex.h>

#include <vector>

#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

class RangeLines {
 public:
  bool Add(idx_t range, idx_t count);
  bool Known(idx_t range) const { return range <= known; }
  idx_t Before(idx_t range) const;
  idx_t Line(idx_t range, idx_t record) const {
    return 1 + record + Before(range);
  }

 private:
  irs::TrackedVector<optional_idx> lines;
  idx_t known = 0;
  idx_t known_lines = 0;
};

class RangeFailure {
 public:
  bool Failed() const { return range.IsValid(); }
  bool Fail(idx_t range, idx_t record);
  optional_idx Line(const RangeLines& lines) const;

 private:
  optional_idx range;
  idx_t record = 0;
};

template<typename PAYLOAD>
class RangeErrors {
 public:
  template<typename RAISE>
  void Finish(idx_t range, idx_t records, RAISE&& raise) {
    absl::MutexLock guard(lock);
    lines.Add(range, records);
    RaiseIfLocated(raise);
  }
  template<typename RAISE>
  void Fail(idx_t range, idx_t record, PAYLOAD payload, RAISE&& raise) {
    absl::MutexLock guard(lock);
    if (failure.Fail(range, record)) {
      error = std::move(payload);
    }
    RaiseIfLocated(raise);
  }
  bool Failed() const {
    absl::MutexLock guard(lock);
    return failure.Failed();
  }

 private:
  template<typename RAISE>
  void RaiseIfLocated(RAISE&& raise) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    const auto line = failure.Line(lines);
    if (line.IsValid()) {
      raise(error, line.GetIndex());
    }
  }

  mutable absl::Mutex lock;
  RangeLines lines ABSL_GUARDED_BY(lock);
  RangeFailure failure ABSL_GUARDED_BY(lock);
  PAYLOAD error ABSL_GUARDED_BY(lock);
};

}  // namespace duckdb
