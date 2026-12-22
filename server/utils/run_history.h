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

#include <cstddef>
#include <deque>
#include <iresearch/common/identifier.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <string>
#include <utility>
#include <vector>

namespace sdb::utils {

inline constexpr size_t kDefaultRunHistorySize = 1024;

struct RunRecord {
  duckdb::idx_t database_oid = 0;
  duckdb::idx_t oid = 0;
  duckdb::Identifier catalog;
  duckdb::Identifier schema;
  duckdb::Identifier name;
  bool manual = false;
  duckdb::timestamp_t start;
  duckdb::timestamp_t finish;
  std::string error;
};

template<typename Record>
class RunHistory final {
 public:
  void Add(Record record, size_t size) {
    absl::MutexLock lock{&_mutex};
    _records.emplace_back(std::move(record));
    Trim(size);
  }

  std::vector<Record> Get(size_t size) {
    absl::MutexLock lock{&_mutex};
    Trim(size);
    return {_records.begin(), _records.end()};
  }

 private:
  void Trim(size_t size) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    while (_records.size() > size) {
      _records.pop_front();
    }
  }

  absl::Mutex _mutex;
  std::deque<Record> _records ABSL_GUARDED_BY(_mutex);
};

}  // namespace sdb::utils
