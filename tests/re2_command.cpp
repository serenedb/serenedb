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

#include <gtest/gtest.h>

#include <cstdlib>
#include <string_view>

#include "server/app/command_registry.hpp"
#include "tests/gtest_command.hpp"

namespace sdb::test {
namespace {

int RunRe2Tests(int argc, char** argv) {
  auto args = CommandArgv(argc, argv, "re2-test");
  int count = static_cast<int>(args.size()) - 1;
  ::testing::InitGoogleTest(&count, args.data());
  if (!SelectTests([](std::string_view file) {
        return file.find("third_party/re2/") != std::string_view::npos;
      })) {
    return EXIT_FAILURE;
  }
  return RUN_ALL_TESTS();
}

SDB_COMMAND kRe2Test{"re2-test", &RunRe2Tests};

}  // namespace
}  // namespace sdb::test
