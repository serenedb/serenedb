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

#include "server/database/runtime.hpp"
#include "server/app/command_registry.hpp"
#include <string_view>

#include "server/app/embedded.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/iresearch/host.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace sdb::test {
namespace {

constinit duckdb::Connection* gEngineConnection = nullptr;

int RunTests(int argc, char** argv) {
  app::StartEmbedded(true);
  auto connection = irs::Runtime::Get().CreateConnection();
  gEngineConnection = connection.get();
  const int rc = TestEnv::Run(argc, argv, "test", [](std::string_view file) {
    return file.contains("tests/server/");
  });
  gEngineConnection = nullptr;
  connection.reset();
  ::tests::Host::Stop();
  app::StopEmbedded();
  return rc;
}

SDB_COMMAND kTest{"test", &RunTests};

}  // namespace

duckdb::ClientContext& EngineContext() { return *gEngineConnection->context; }

}  // namespace sdb::test
