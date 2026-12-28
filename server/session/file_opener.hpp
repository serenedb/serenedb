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

#include "iresearch/io/files/opener.hpp"
#include "iresearch/io/files/opener_file_system.hpp"

namespace sdb {

class ConnectionContext;

class ConnectionFileOpener final : public duckdb::FileOpener {
 public:
  explicit ConnectionFileOpener(ConnectionContext& connection)
    : _connection{connection} {}

  using duckdb::FileOpener::TryGetCurrentSetting;

  void CheckAccess(const std::string& path, duckdb::FileUse use) final;
  duckdb::Logger& GetLogger() const final;
  duckdb::SettingLookupResult TryGetCurrentSetting(
    const duckdb::Identifier& key, duckdb::Value& result) final;
  duckdb::optional_ptr<duckdb::ClientContext> TryGetClientContext() final;

 private:
  ConnectionContext& _connection;
};

class ConnectionFileSystem final : public duckdb::OpenerFileSystem {
 public:
  explicit ConnectionFileSystem(ConnectionContext& connection)
    : _opener{connection} {}

  duckdb::FileSystem& GetFileSystem() const final;
  duckdb::optional_ptr<duckdb::FileOpener> GetOpener() const final {
    return _opener;
  }

 private:
  mutable ConnectionFileOpener _opener;
};

}  // namespace sdb
