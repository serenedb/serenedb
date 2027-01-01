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

#include "iresearch/runtime/log/logger.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/io/files/opener.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/runtime.hpp"

namespace duckdb {

bool LogConfig::Selects(std::string_view type) const noexcept {
  return mode == LogMode::ENABLE_SELECTED
           ? absl::c_linear_search(enabled_log_types, type)
           : !absl::c_linear_search(disabled_log_types, type);
}

Logger& Logger::Get(const ClientContext& context) noexcept {
  return context.GetLogger();
}

Logger& Logger::Get(const FileOpener& opener) { return opener.GetLogger(); }

std::shared_ptr<Logger> Logger::Of(optional_ptr<FileOpener> opener) {
  if (const auto context = FileOpener::TryGetClientContext(opener)) {
    return context->logger;
  }
  auto* runtime = irs::Runtime::Find();
  return runtime ? runtime->Logs().GlobalLoggerReference() : nullptr;
}

void Logger::WriteLog(std::string_view type, LogLevel level,
                      std::string_view message) {
  _manager.Write(_origin, type, level, message);
}

void Logger::Flush() { _manager.Flush(); }

}  // namespace duckdb
