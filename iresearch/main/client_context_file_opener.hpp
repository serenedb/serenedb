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

#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/opener_file_system.hpp"

namespace duckdb {

class ClientContext;

class ClientContextFileOpener final : public FileOpener {
 public:
  explicit ClientContextFileOpener(ClientContext& context)
    : context{context} {}

  using FileOpener::TryGetCurrentSetting;

  Logger& GetLogger() const final;
  SettingLookupResult TryGetCurrentSetting(const Identifier& key,
                                           Value& result) final;
  optional_ptr<ClientContext> TryGetClientContext() final { return context; }

 private:
  ClientContext& context;
};

class ClientFileSystem final : public OpenerFileSystem {
 public:
  explicit ClientFileSystem(ClientContext& context) : _opener{context} {}

  FileSystem& GetFileSystem() const final;
  optional_ptr<FileOpener> GetOpener() const final { return _opener; }

 private:
  mutable ClientContextFileOpener _opener;
};

}  // namespace duckdb
