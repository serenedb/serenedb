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

#include <algorithm>
#include <memory>
#include <span>
#include <string_view>

#include "server/app/command_registry.hpp"
#include "server/app/embedded.hpp"
#include "server/catalog/transaction.hpp"
#include "server/parser/info/transaction.hpp"
#include "server/session/connection.hpp"
#include "tests/gtest_command.hpp"
#include "tests/iresearch/tests_config.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/remote/test_source.hpp"
#include "tests/server/test_functions.hpp"

namespace sdb::test {
namespace {

constinit duckdb::Connection* gEngineConnection = nullptr;

int RunTests(int argc, char** argv) {
  const auto mine = [](std::string_view file) {
    return file.find("tests/server/") != std::string_view::npos;
  };
  if (std::ranges::contains(std::span{argv, static_cast<size_t>(argc)},
                            std::string_view{"--gtest_list_tests"})) {
    return RunGoogleTests(argc, argv, mine);
  }
  catalog::test::AddTestSource();
  AddTestFunctions();
  app::StartEmbedded(true);
  auto connection = std::make_unique<duckdb::Connection>();
  gEngineConnection = connection.get();
  const int rc = TestEnv::Run(argc, argv, "test", IRS_TEST_RESOURCE_DIR, mine);
  gEngineConnection = nullptr;
  connection.reset();
  app::StopEmbedded();
  return rc;
}

SDB_COMMAND kTest{"test", &RunTests};

}  // namespace

ConnectionContext& EngineContext() { return *gEngineConnection->context; }

void BeginStatement(ConnectionContext& context) {
  context.RunTransaction(duckdb::TransactionInfo{
    .type = duckdb::TransactionType::BEGIN_TRANSACTION,
  });
  context.Transaction().BeginStatement();
}

}  // namespace sdb::test
