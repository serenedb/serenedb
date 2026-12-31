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

#include <string_view>

#include "server/app/command_registry.hpp"
#include "tests/gtest_command.hpp"
#include "third_party/croaring/tests/gtest.hpp"

namespace sdb::test {
namespace {

int RunCroaringTests(int argc, char** argv) {
  RegisterRoaringTests();
  auto args = CommandArgv(argc, argv, "croaring-test");
  int count = static_cast<int>(args.size()) - 1;
  return RunGoogleTests(count, args.data(), [](std::string_view file) {
    return file.find("third_party/croaring/") != std::string_view::npos;
  });
}

SDB_COMMAND kCroaringTest{"croaring-test", &RunCroaringTests};

}  // namespace
}  // namespace sdb::test
