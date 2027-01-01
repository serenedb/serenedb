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

#include <absl/strings/str_format.h>

#include <atomic>
#include <memory>
#include <string_view>

#include "iresearch/runtime/log/type.hpp"
#include "iresearch/utils/log/logging.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class ClientContext;
class FileOpener;
class LogManager;

class Logger final {
 public:
  Logger(LogManager& manager, const std::atomic<const LogConfig*>& config,
         const LoggingContext& context) noexcept
    : _manager{manager}, _config{config}, _origin{context} {}

  Logger(const Logger&) = delete;
  Logger& operator=(const Logger&) = delete;

  static Logger& Get(const ClientContext& context) noexcept;
  static Logger& Get(const FileOpener& opener);
  static Logger& Get(const std::shared_ptr<Logger>& logger) noexcept {
    return *logger;
  }
  static std::shared_ptr<Logger> Of(optional_ptr<FileOpener> opener);

  bool ShouldLog(std::string_view type, LogLevel level) const noexcept {
    return _config.load(std::memory_order_acquire)->ShouldLog(type, level);
  }

  void WriteLog(std::string_view type, LogLevel level,
                std::string_view message);

  template<typename Arg, typename... Args>
  void WriteLog(std::string_view type, LogLevel level,
                const absl::FormatSpec<Arg, Args...>& format, const Arg& arg,
                const Args&... args) {
    WriteLog(type, level, absl::StrFormat(format, arg, args...));
  }

  void Flush();

  uint64_t Statement() const noexcept {
    return _origin.context.query_id.IsValid()
             ? _origin.context.query_id.GetIndex()
             : 0;
  }

 private:
  LogManager& _manager;
  const std::atomic<const LogConfig*>& _config;
  LogOrigin _origin;
};

}  // namespace duckdb

#define DUCKDB_LOG_INTERNAL(SOURCE, TYPE, LEVEL, ...)      \
  {                                                        \
    auto& sdb_logger_ = ::duckdb::Logger::Get(SOURCE);     \
    if (sdb_logger_.ShouldLog(TYPE, LEVEL)) [[unlikely]] { \
      sdb_logger_.WriteLog(TYPE, LEVEL, __VA_ARGS__);      \
    }                                                      \
  }

#define DUCKDB_LOG_TRACE(SOURCE, ...)                         \
  DUCKDB_LOG_INTERNAL(SOURCE, ::duckdb::DefaultLogType::NAME, \
                      ::duckdb::LogLevel::LOG_TRACE, __VA_ARGS__)
#define DUCKDB_LOG_DEBUG(SOURCE, ...)                         \
  DUCKDB_LOG_INTERNAL(SOURCE, ::duckdb::DefaultLogType::NAME, \
                      ::duckdb::LogLevel::LOG_DEBUG, __VA_ARGS__)
#define DUCKDB_LOG_INFO(SOURCE, ...)                          \
  DUCKDB_LOG_INTERNAL(SOURCE, ::duckdb::DefaultLogType::NAME, \
                      ::duckdb::LogLevel::LOG_INFO, __VA_ARGS__)
#define DUCKDB_LOG_WARNING(SOURCE, ...)                       \
  DUCKDB_LOG_INTERNAL(SOURCE, ::duckdb::DefaultLogType::NAME, \
                      ::duckdb::LogLevel::LOG_WARNING, __VA_ARGS__)
#define DUCKDB_LOG_ERROR(SOURCE, ...)                         \
  DUCKDB_LOG_INTERNAL(SOURCE, ::duckdb::DefaultLogType::NAME, \
                      ::duckdb::LogLevel::LOG_ERROR, __VA_ARGS__)

#define DUCKDB_LOG(SOURCE, TYPE, ...)                  \
  DUCKDB_LOG_INTERNAL(SOURCE, TYPE::NAME, TYPE::LEVEL, \
                      TYPE::ConstructLogMessage(__VA_ARGS__))
