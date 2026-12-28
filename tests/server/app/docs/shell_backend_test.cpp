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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "server/app/docs/search.hpp"
#include "server/app/docs/shell_backend.hpp"

namespace sdb::docs {
namespace {

std::vector<std::string> Listed(const std::vector<Choice>& choices) {
  std::vector<std::string> listed;
  listed.reserve(choices.size());
  for (const auto& choice : choices) {
    listed.push_back(absl::StrCat(choice.directory ? "folder " : "page ",
                                  choice.title, " at ", choice.path));
  }
  return listed;
}

TEST(DocsShell, ListsAOnePageFolderAsItsPage) {
  const std::vector<Entry> pages{
    {.path = "guide/http/index.md#HTTP", .title = "HTTP"},
    {.path = "guide/intro.md#Introduction", .title = "Introduction"},
    {.path = "guide/sql/insert.md#INSERT", .title = "INSERT"},
    {.path = "guide/sql/select.md#SELECT", .title = "SELECT"},
    {.path = "guide/tools/cli/index.md#CLI", .title = "CLI"},
  };
  EXPECT_EQ(Listed(DirectoryChoices("guide", pages)),
            (std::vector<std::string>{
              "page HTTP at guide/http/index.md#HTTP",
              "page Introduction at guide/intro.md#Introduction",
              "folder sql/ at guide/sql",
              "page CLI at guide/tools/cli/index.md#CLI",
            }));
}

TEST(DocsShell, AOnePageFolderListsOnlyItsPage) {
  const std::vector<Entry> pages{
    {.path = "guide/http/index.md#HTTP", .title = "HTTP"},
  };
  EXPECT_EQ(
    Listed(DirectoryChoices("guide/http", pages)),
    (std::vector<std::string>{"page HTTP at guide/http/index.md#HTTP"}));
}

}  // namespace
}  // namespace sdb::docs
