////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>
#include <optional>
#include <string>

#include "server/catalog/store/boot.hpp"
#include "server/catalog/store/database_directory.hpp"
#include "server/storage/engine.hpp"
#include "server/app/lockfile.hpp"

namespace irs {

class Runtime;

}  // namespace irs
namespace sdb {

struct StorageConfig {
  catalog::ServerDirectory layout;
  std::string hba_config;
  std::string ident_config;
  bool default_database = true;
  bool require_existing = false;
  std::string abandon_wal;
};

catalog::ServerDirectory ReadServerDirectory();
StorageConfig ReadStorageConfig();

class Storage final {
 public:
  Storage(irs::Runtime& runtime, const StorageConfig& config);
  ~Storage();

  bool Close() noexcept;

 private:
  enum class State : uint8_t {
    kStarting,
    kRunning,
    kClosed,
  };

  void Lock(const catalog::ServerDirectory& layout);

  irs::Runtime& _runtime;
  FileLock _lock;
  std::optional<catalog::LockedOwner> _wal_owner;
  std::optional<catalog::LockedOwner> _temp_owner;
  search::SearchEngine _search;
  catalog::ServerDirectory _layout;
  State _state = State::kStarting;
};

}  // namespace sdb
