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

#include "server/app/command_registry.hpp"
#include <string_view>

#include "tests/iresearch/host.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace sdb::test {
namespace {

bool IsLoadTest(std::string_view file) {
  return file.contains("tests/iresearch/search/load_test.cpp");
}

int RunIResearchTests(int argc, char** argv, const char* command,
                      bool (*mine)(std::string_view file)) {
  const int code = TestEnv::Run(argc, argv, command, mine);
  ::tests::Host::Stop();
  return code;
}

int RunUnitTests(int argc, char** argv) {
  return RunIResearchTests(
    argc, argv, "iresearch-test", [](std::string_view file) {
      return file.contains("tests/iresearch/") && !IsLoadTest(file);
    });
}

int RunLoadTests(int argc, char** argv) {
  return RunIResearchTests(argc, argv, "iresearch-load-test", &IsLoadTest);
}

SDB_COMMAND kIResearchTest{"iresearch-test", &RunUnitTests};
SDB_COMMAND kIResearchLoadTest{"iresearch-load-test", &RunLoadTests};

}  // namespace
}  // namespace sdb::test
