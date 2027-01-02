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

#include <cstdint>

#define SDB_TEST_DRIVER_EXPORT extern "C" __attribute__((visibility("default")))

namespace sdb::test {
namespace {

constinit int32_t gInitCalls = 0;

}  // namespace

SDB_TEST_DRIVER_EXPORT int32_t sdb_test_driver_abi_version() {
  return SDB_TEST_DRIVER_ABI;
}

SDB_TEST_DRIVER_EXPORT const char* sdb_test_driver_name() {
  return SDB_TEST_DRIVER_ABI == 1 ? "test driver v1" : "test driver v2";
}

SDB_TEST_DRIVER_EXPORT void sdb_test_driver_init() { ++gInitCalls; }

SDB_TEST_DRIVER_EXPORT int32_t sdb_test_driver_init_calls() {
  return gInitCalls;
}

}  // namespace sdb::test
