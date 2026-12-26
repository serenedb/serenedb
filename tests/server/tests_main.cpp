////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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
#include <iresearch/main/connection.hpp>
#include <iresearch/utils/command.hpp>
#include <memory>

#include "app/embedded.hpp"
#include "catalog/test_source.hpp"
#include "engine_context.hpp"
#include "gtest_command.hpp"
#include "test_functions.hpp"

namespace sdb::test {
namespace {

constinit duckdb::Connection* gEngineConnection = nullptr;

int RunTests(int argc, char** argv) {
  auto args = CommandArgv(argc, argv, "test");
  int count = static_cast<int>(args.size()) - 1;
  ::testing::InitGoogleTest(&count, args.data());
  if (!SelectTests([](std::string_view file) {
        return file.find("tests/server/") != std::string_view::npos;
      })) {
    return EXIT_FAILURE;
  }
  catalog::test::AddTestSource();
  AddTestFunctions();
  app::StartEmbedded(true);
  auto connection = std::make_unique<duckdb::Connection>();
  gEngineConnection = connection.get();
  const int rc = RUN_ALL_TESTS();
  gEngineConnection = nullptr;
  connection.reset();
  app::StopEmbedded();
  return rc;
}

SDB_COMMAND kTest{"test", &RunTests};

}  // namespace

duckdb::ClientContext& EngineContext() { return *gEngineConnection->context; }

}  // namespace sdb::test
