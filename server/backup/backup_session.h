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

#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <iresearch/main/client_context.hpp>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "pg/progress_registry.h"

namespace sdb::backup {

struct Cut {
  std::string snapshot;
};

struct CreatedBackup {
  uint64_t start_lsn = 0;
  std::string label_file;
};

CreatedBackup CreateBackup(duckdb::ClientContext& context,
                           std::string_view name,
                           pg::ProgressMetrics& progress);
void DropBackup(std::string_view name);
std::vector<std::string> Backups();

struct FinishedBackup {
  uint64_t lsn = 0;
  std::string label_file;
};

class BackupSession;

class BackupLease {
 public:
  BackupLease() = default;
  BackupLease(BackupLease&& other) noexcept
    : _session{std::exchange(other._session, nullptr)} {}
  BackupLease& operator=(BackupLease&& other) noexcept;
  ~BackupLease();

  explicit operator bool() const noexcept { return _session != nullptr; }

 private:
  friend class BackupSession;

  explicit BackupLease(BackupSession& session) noexcept : _session{&session} {}

  BackupSession* _session = nullptr;
};

struct StartedBackup {
  BackupLease lease;
  uint64_t start_lsn = 0;
};

class BackupSession final {
 public:
  static BackupSession& Instance();

  StartedBackup Begin(duckdb::ClientContext& context, int32_t pid,
                      std::string_view label, pg::ProgressMetrics& progress);
  FinishedBackup Finish(BackupLease lease);
  void End() noexcept;

 private:
  friend class BackupLease;

  void Abort() noexcept;
  void Stop() noexcept ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  absl::Mutex _mutex;
  bool _active ABSL_GUARDED_BY(_mutex) = false;
  std::string _name ABSL_GUARDED_BY(_mutex);
  int32_t _owner_pid ABSL_GUARDED_BY(_mutex) = 0;
  std::string _label_file ABSL_GUARDED_BY(_mutex);
};

}  // namespace sdb::backup
