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

#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "server/app/docs/search.hpp"

namespace sdb::docs {

struct Choice {
  std::string title;
  std::string breadcrumb;
  std::string body;
  std::string path;
  std::optional<Object> object;
  bool directory = false;
  std::string url;
};

std::vector<Choice> DirectoryChoices(std::string_view directory,
                                     std::span<const Entry> entries);

void RegisterShellDocsBackend();

}  // namespace sdb::docs
