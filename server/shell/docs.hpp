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

#include <functional>
#include <span>
#include <string>
#include <vector>

#include "iresearch/utils/typedefs.hpp"
#include "server/shell/state.hpp"

namespace duckdb_shell {

struct DocsRequest {
  std::vector<std::string> args;
  duckdb::idx_t width = 80;
  bool color = false;
  bool interactive = false;
};

struct DocsCompletion {
  std::string text;
  std::string label;
  bool selected = false;
};

struct DocsBackend {
  std::function<bool(const DocsRequest& request, std::string& out)> run;
  std::function<std::vector<DocsCompletion>(const std::string& argument)>
    complete;
  std::function<bool()> offered;
};

void RegisterDocsBackend(DocsBackend backend);

MetadataResult ShowDocumentation(ShellState& state,
                                 std::span<const std::string> args);

bool DocsCompletions(const char* line, duckdb::idx_t length,
                     duckdb::idx_t& argument_start,
                     std::vector<DocsCompletion>& completions);

}  // namespace duckdb_shell
