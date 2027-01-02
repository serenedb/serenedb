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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/system/driver_loader.hpp"
#include "server/remote/adbc/driver.hpp"
#include "server/remote/source.hpp"

namespace sdb::remote {

class AdbcSource final : public catalog::Source {
 public:
  explicit AdbcSource(const catalog::Options& options);

  void Connect(catalog::RemoteCall& call) final;
  std::unique_ptr<catalog::RemoteSession> Begin(catalog::RemoteCall& call,
                                                bool read_only) final;

  const AdbcSettings& Settings() const noexcept { return _settings; }
  AdbcPool::Lease Take(duckdb::ClientContext& context);

  void Declare(std::string_view table, std::vector<duckdb::LogicalType> types)
    ABSL_LOCKS_EXCLUDED(_mutex);
  std::vector<duckdb::LogicalType> Declared(std::string_view table)
    ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  const AdbcSettings _settings;
  const std::shared_ptr<AdbcPool> _pool;
  std::atomic<const irs::DriverLibrary*> _library{nullptr};
  absl::Mutex _mutex;
  irs::containers::FlatHashMap<std::string, std::vector<duckdb::LogicalType>>
    _declared ABSL_GUARDED_BY(_mutex);
};

std::unique_ptr<catalog::RemoteSession> BeginAdbc(AdbcSource& source);

}  // namespace sdb::remote
