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
#include <string>

#include "iresearch/io/files/file_system.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/log/log.hpp"
#include "server/storage/backup/label.hpp"

namespace sdb::backup {

struct BackupCopy {
  std::string label_path;
  BackupLabel label;
  std::string pin;
  catalog::Log::Identity identity;
};

std::optional<BackupCopy> FindBackupCopy(
  duckdb::FileSystem& fs, const catalog::ServerDirectory& layout);
std::optional<BackupCopy> FindRestore(const catalog::ServerDirectory& layout);
void Restore(const catalog::ServerDirectory& layout, const BackupCopy& copy,
             const catalog::Log::Identity& identity);
void FinishRestore(const catalog::ServerDirectory& layout,
                   const BackupCopy& copy);

}  // namespace sdb::backup
