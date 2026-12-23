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

#include <iresearch/logging/logger.hpp>
#include <iresearch/logging/logging.hpp>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace irs::http::test {

class CapturedLog final : public duckdb::Logger {
 public:
  CapturedLog(duckdb::LogManager& manager, std::string_view type)
    : duckdb::Logger{manager}, _type{type} {
    log_enabled = true;
  }

  std::vector<std::string> Messages() {
    std::lock_guard lock{_mutex};
    return _messages;
  }

  bool ShouldLog(std::string_view type, duckdb::LogLevel) final {
    return type == _type;
  }
  void Flush() final {}
  bool IsThreadSafe() final { return true; }
  const duckdb::LogConfig& GetConfig() const final { return _config; }

 private:
  void WriteLogInternal(std::string_view, duckdb::LogLevel,
                        std::string_view message) final {
    std::lock_guard lock{_mutex};
    _messages.emplace_back(message);
  }

  const std::string _type;
  std::mutex _mutex;
  std::vector<std::string> _messages;
  duckdb::LogConfig _config;
};

}  // namespace irs::http::test
