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
#include <cstdint>
#include <deque>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/logging/log_storage.hpp"
#include "iresearch/logging/log_type.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/logging/logging.hpp"

namespace duckdb {

class LogManager final {
 public:
  LogManager();

  LogManager(const LogManager&) = delete;
  LogManager& operator=(const LogManager&) = delete;

  std::shared_ptr<Logger> CreateLogger(const LoggingContext& context);
  Logger& GlobalLogger() noexcept { return _global; }
  std::shared_ptr<Logger> GlobalLoggerReference() noexcept {
    return {std::shared_ptr<Logger>{}, &_global};
  }

  const LogConfig& GetConfig() const noexcept {
    return *_config.load(std::memory_order_acquire);
  }
  void SetConfig(LogConfig config, const LogStorageOptions& options = {});
  void SetEnableLogging(bool enable);
  void SetLogMode(LogMode mode);
  void SetLogLevel(LogLevel level);
  void SetEnabledLogTypes(std::vector<std::string> types);
  void SetDisabledLogTypes(std::vector<std::string> types);
  void SetLogStorage(std::string_view name);
  void SetLogStorage(std::string_view name,
                     std::shared_ptr<LogStorage> storage);

  template<typename T>
  void RegisterLogType() {
    absl::MutexLock lock{_lock};
    _types.emplace_back(T::NAME, T::LEVEL, T::GetLogType());
  }
  const LogType* LookupLogType(std::string_view name) const;

  void Write(LogOrigin& origin, std::string_view type, LogLevel level,
             std::string_view message);
  void Flush();
  void TruncateLogStorage();

  std::unique_ptr<TableRef> ReadFile(LogTable table);
  LogScan BeginScan(LogTable table) const;
  void Scan(LogScan& scan, DataChunk& output) const;

 private:
  void Publish(LogConfig config) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_lock);
  void UseStorage(std::string& name, const LogStorageOptions& change)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_lock);
  void ReplaceStorage(std::shared_ptr<LogStorage> storage)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_lock);

  mutable absl::Mutex _lock;
  std::vector<std::unique_ptr<const LogConfig>> _configs
    ABSL_GUARDED_BY(_lock);
  std::atomic<const LogConfig*> _config;
  std::atomic<bool> _unflushed = false;
  Logger _global;
  const LogConfig _off;
  const std::atomic<const LogConfig*> _off_config{&_off};
  Logger _silent;
  LogStorageOptions _options ABSL_GUARDED_BY(_lock);
  std::shared_ptr<LogStorage> _storage ABSL_GUARDED_BY(_lock)
    ABSL_PT_GUARDED_BY(_lock);
  std::string _custom_name ABSL_GUARDED_BY(_lock);
  std::shared_ptr<LogStorage> _custom ABSL_GUARDED_BY(_lock);
  uint64_t _storage_number ABSL_GUARDED_BY(_lock) = 1;
  uint64_t _last_origin ABSL_GUARDED_BY(_lock) = 0;
  std::deque<LogType> _types ABSL_GUARDED_BY(_lock);
};

}  // namespace duckdb
