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

#include "server/app/command.hpp"

#include <absl/cleanup/cleanup.h>

#include <cstdio>
#include <cstdlib>
#include <exception>

#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/log/log.hpp"
#include "server/app/docs/bootstrap.hpp"
#include "server/app/embedded.hpp"

namespace sdb::app {
namespace {

int RunDocsBuilder(int argc, char* argv[]) {
  if (argc != 3) {
    std::fputs("usage: serenedb docs-index <corpus> <image>\n", stderr);
    return EXIT_FAILURE;
  }
  absl::Cleanup shutdown = [] { StopEmbedded(); };
  try {
    StartEmbedded(true);
    return docs::BuildDocsIndex(argv[1], argv[2]) ? EXIT_SUCCESS : EXIT_FAILURE;
  } catch (const std::exception& e) {
    SDB_ERROR(STARTUP, "cannot build the docs index: ",
              duckdb::ErrorData{e}.RawMessage());
    return EXIT_FAILURE;
  }
}

SDB_COMMAND kDocsIndex{"docs-index", &RunDocsBuilder};

}  // namespace
}  // namespace sdb::app
