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

#include "iresearch/analysis/dict/stopwords_loader.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>

#include <string>

#include "iresearch/index/files.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::analysis::dict {
namespace {

void ForEachWordOfFile(duckdb::FileSystem& fs, const std::string& file,
                       absl::FunctionRef<void(std::string_view)> each) {
  const auto text = ReadWhole<std::string>(duckdb::QueryContext{}, fs, file);
  for (const std::string_view line : absl::StrSplit(text, '\n')) {
    const auto end =
      absl::c_find_if(line, [](char c) { return absl::ascii_isspace(c); });
    if (end != line.begin()) {
      each(std::string_view{line.begin(), end});
    }
  }
}

}  // namespace

void ForEachStopword(std::string_view path,
                     absl::FunctionRef<void(std::string_view)> each) {
  const std::string root{path};
  auto fs = duckdb::FileSystem::CreateLocal();
  if (fs->FileExists(root)) {
    ForEachWordOfFile(*fs, root, each);
    return;
  }
  if (!fs->DirectoryExists(root)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CONFIG_FILE_ERROR),
      ERR_MSG("stop-word file or directory \"", root, "\" does not exist"));
  }
  fs->ListFiles(root,
                [&](duckdb::OpenFileInfo& info) {
                  if (!duckdb::FileSystem::IsDirectory(info)) {
                    ForEachWordOfFile(*fs, fs->JoinPath(root, info.path), each);
                  }
                },
                nullptr, {.strict = true});
}

}  // namespace irs::analysis::dict
