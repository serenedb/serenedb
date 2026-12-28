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

#include "tests/server/test_functions.hpp"

#include "server/app/engine.hpp"

namespace sdb::test {
namespace {

void Add(duckdb::BuiltinFunctions& loader) {
  using Functions = irs::Registry<TestFunctions>;
  for (const auto name : Functions::Names()) {
    Functions::Find(name)->add(loader);
  }
}

}  // namespace

void AddTestFunctions() { static SDB_SQL_FUNCTIONS kTests{"tests", &Add}; }

}  // namespace sdb::test
