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

#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "server/remote/source.hpp"

namespace sdb::catalog::test {

struct TestTable {
  std::vector<std::string> columns;
  std::vector<int64_t> rows;
};

struct TestCounts {
  uint32_t described = 0;
  uint32_t compared = 0;
  uint32_t opened = 0;
  uint32_t committed = 0;
  uint32_t rolled_back = 0;
};

class TestRemote final {
 public:
  using Step = std::function<void(duckdb::ClientContext&)>;

  TestRemote();
  ~TestRemote();
  TestRemote(const TestRemote&) = delete;
  TestRemote& operator=(const TestRemote&) = delete;

  TestCounts Counts() const {
    absl::MutexLock lock{&_mutex};
    return _counts;
  }
  void Count(uint32_t TestCounts::* what) {
    absl::MutexLock lock{&_mutex};
    ++(_counts.*what);
  }

  auto With(auto&& use) {
    absl::MutexLock lock{&_mutex};
    return use(_tables);
  }

  Step on_describe;
  Step on_read;
  Step on_commit;
  bool unchanged = false;
  CommitResult answer = CommitResult::Done;

 private:
  mutable absl::Mutex _mutex;
  TestCounts _counts ABSL_GUARDED_BY(_mutex);
  std::map<std::string, TestTable> _tables ABSL_GUARDED_BY(_mutex);
};

void AddTestSource();

}  // namespace sdb::catalog::test
