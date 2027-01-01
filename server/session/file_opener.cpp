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

#include "server/session/file_opener.hpp"

#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "server/session/connection_context.hpp"

namespace sdb {

void ConnectionFileOpener::CheckAccess(const std::string& path,
                                       duckdb::FileUse use) {
  const auto sufficient = [&] {
    switch (use) {
      case duckdb::FileUse::Read:
        return duckdb::RoleCapability::ReadServerFiles;
      case duckdb::FileUse::Write:
        return duckdb::RoleCapability::WriteServerFiles;
      case duckdb::FileUse::Find:
        return duckdb::RoleCapability::ReadServerFiles |
               duckdb::RoleCapability::WriteServerFiles;
    }
  }();
  _connection.CheckFileAccess(path, sufficient);
  if (use == duckdb::FileUse::Write) {
    return;
  }
  if (auto* reads = _connection.ReadsOfPlan()) {
    reads->files = true;
  } else if (const auto scope = _connection.access_scope) {
    scope->looks_at_files.store(true, std::memory_order_relaxed);
  }
}

duckdb::Logger& ConnectionFileOpener::GetLogger() const {
  return _connection.GetLogger();
}

duckdb::SettingLookupResult ConnectionFileOpener::TryGetCurrentSetting(
  const duckdb::Identifier& key, duckdb::Value& result) {
  return _connection.TryGetFileSetting(key, result);
}

duckdb::optional_ptr<duckdb::ClientContext>
ConnectionFileOpener::TryGetClientContext() {
  return _connection;
}

duckdb::FileSystem& ConnectionFileSystem::GetFileSystem() const {
  return *irs::Runtime::Get().Config().file_system;
}

}  // namespace sdb
