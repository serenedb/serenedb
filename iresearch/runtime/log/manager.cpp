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

#include "iresearch/runtime/log/manager.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <utility>

#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/printer.hpp"

namespace duckdb {
namespace {

constinit const LogConfig kOff;
constinit const std::atomic<const LogConfig*> kAlwaysOff{&kOff};

}  // namespace

LogManager::LogManager()
  : _config{&kOff},
    _global{*this, _config, {.scope = LogContextScope::DATABASE}},
    _silent{*this, kAlwaysOff, {.scope = LogContextScope::CONNECTION}},
    _storage{MakeLogStorage(kOff.storage, {})} {
  RegisterLogType<DefaultLogType>();
  RegisterLogType<FileSystemLogType>();
  RegisterLogType<HTTPLogType>();
  RegisterLogType<HTTPFSInfoLogType>();
  RegisterLogType<QueryLogType>();
  RegisterLogType<PhysicalOperatorLogType>();
  RegisterLogType<MetricsLogType>();
  RegisterLogType<AdaptiveFilterLogType>();
  RegisterLogType<ParquetPrefetchLogType>();
  RegisterLogType<AsyncTaskScheduleLogType>();
  RegisterLogType<ProgressVerificationLogType>();
}

std::shared_ptr<Logger> LogManager::CreateLogger(
  const LoggingContext& context) {
  if (!GetConfig().enabled) {
    return {std::shared_ptr<Logger>{}, &_silent};
  }
  return std::make_shared<Logger>(*this, _config, context);
}

void LogManager::Publish(LogConfig config) {
  auto known = absl::c_find_if(
    _configs, [&](const auto& other) { return *other == config; });
  if (known == _configs.end()) {
    known = _configs.insert(
      known, std::make_unique<const LogConfig>(std::move(config)));
  }
  _config.store(known->get(), std::memory_order_release);
}

void LogManager::UseStorage(std::string& name,
                            const LogStorageOptions& change) {
  absl::AsciiStrToLower(&name);
  const bool same = name == GetConfig().storage;
  auto options = same ? Merged(_options, change) : change;
  if (same && options == _options) {
    return;
  }
  auto storage =
    _custom && name == _custom_name ? _custom : MakeLogStorage(name, options);
  FlushStorage();
  _storage = std::move(storage);
  _options = std::move(options);
  _flush_failed = false;
  ++_storage_number;
}

void LogManager::FlushStorage() {
  try {
    _storage->Flush();
    _flush_failed = false;
  } catch (const std::exception& ex) {
    ++_storage_number;
    if (!std::exchange(_flush_failed, true)) {
      Printer::Print(OutputStream::STREAM_STDERR,
                     absl::StrCat("could not write the log, its entries are "
                                  "dropped until a write succeeds: ",
                                  ErrorData{ex}.RawMessage()));
    }
  }
}

void LogManager::SetConfig(LogConfig config, const LogStorageOptions& options) {
  absl::MutexLock lock{_lock};
  UseStorage(config.storage, options);
  Publish(std::move(config));
}

void LogManager::SetEnableLogging(bool enable) {
  absl::MutexLock lock{_lock};
  auto config = GetConfig();
  config.enabled = enable;
  Publish(std::move(config));
}

void LogManager::SetLogMode(LogMode mode) {
  absl::MutexLock lock{_lock};
  auto config = GetConfig();
  config.mode = mode;
  Publish(std::move(config));
}

void LogManager::SetLogLevel(LogLevel level) {
  absl::MutexLock lock{_lock};
  auto config = GetConfig();
  config.level = level;
  Publish(std::move(config));
}

void LogManager::SetEnabledLogTypes(std::vector<std::string> types) {
  absl::MutexLock lock{_lock};
  auto config = GetConfig();
  config.enabled_log_types = std::move(types);
  Publish(std::move(config));
}

void LogManager::SetDisabledLogTypes(std::vector<std::string> types) {
  absl::MutexLock lock{_lock};
  auto config = GetConfig();
  config.disabled_log_types = std::move(types);
  Publish(std::move(config));
}

void LogManager::SetLogStorage(std::string_view name) {
  absl::MutexLock lock{_lock};
  auto config = GetConfig();
  if (absl::EqualsIgnoreCase(name, LogConfig::FILE_STORAGE_NAME) &&
      config.storage != LogConfig::FILE_STORAGE_NAME) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Cannot select 'file' log storage via 'SET logging_storage' "
              "because it requires a path. Use CALL "
              "enable_logging(storage='file', storage_path='...') instead."));
  }
  config.storage = name;
  UseStorage(config.storage, {});
  Publish(std::move(config));
}

void LogManager::SetLogStorage(std::string_view name,
                               std::shared_ptr<LogStorage> storage) {
  {
    absl::MutexLock lock{_lock};
    _custom_name = absl::AsciiStrToLower(name);
    _custom = std::move(storage);
  }
  SetLogStorage(name);
}

const LogType* LogManager::LookupLogType(std::string_view name) const {
  absl::MutexLock lock{_lock};
  const auto type = absl::c_find_if(_types, [&](const LogType& each) {
    return absl::EqualsIgnoreCase(each.name, name);
  });
  return type == _types.end() ? nullptr : &*type;
}

void LogManager::Write(LogOrigin& origin, std::string_view type, LogLevel level,
                       std::string_view message) {
  if (level == LogLevel::LOG_WARNING &&
      origin.context.scope != LogContextScope::DATABASE &&
      Settings::Get<WarningsAsErrorsSetting>(irs::Runtime::Get().Config())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(message));
  }
  const auto now = Timestamp::GetCurrentTimestamp();
  absl::MutexLock lock{_lock};
  const bool first = origin.written_to != _storage_number;
  if (first) {
    origin.id = ++_last_origin;
    origin.written_to = _storage_number;
  }
  _storage->Write({
    .timestamp = now,
    .level = level,
    .first_of_origin = first,
    .type = type,
    .message = message,
    .origin = origin,
  });
  const bool full = _storage->IsFull();
  _unflushed.store(!full, std::memory_order_relaxed);
  if (full) {
    FlushStorage();
  }
}

void LogManager::Flush() {
  if (!_unflushed.load(std::memory_order_relaxed)) {
    return;
  }
  absl::MutexLock lock{_lock};
  _unflushed.store(false, std::memory_order_relaxed);
  if (!_options.only_flush_on_full_buffer.value_or(false)) {
    FlushStorage();
  }
}

void LogManager::TruncateLogStorage() {
  absl::MutexLock lock{_lock};
  _storage->Truncate();
  ++_storage_number;
}

std::unique_ptr<TableRef> LogManager::ReadFile(LogTable table) {
  absl::MutexLock lock{_lock};
  if (GetConfig().storage != LogConfig::FILE_STORAGE_NAME) {
    return nullptr;
  }
  FlushStorage();
  return downCast<CsvLogStorage>(*_storage).Read(table);
}

LogScan LogManager::BeginScan(LogTable table) const {
  LogScan scan{.table = table};
  absl::MutexLock lock{_lock};
  if (GetConfig().storage == LogConfig::IN_MEMORY_STORAGE_NAME) {
    scan.log = std::static_pointer_cast<const MemoryLogStorage>(_storage);
    const auto& rows = scan.log->Rows(table);
    rows.InitializeScan(scan.state,
                        ColumnDataScanProperties::DISALLOW_ZERO_COPY);
    scan.rows = rows.Count();
  }
  return scan;
}

void LogManager::Scan(LogScan& scan, DataChunk& output) const {
  absl::MutexLock lock{_lock};
  scan.log->Rows(scan.table).Scan(scan.state, output);
}

}  // namespace duckdb
