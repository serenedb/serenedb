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

#include <absl/cleanup/cleanup.h>

#include <string>

#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/log/logging.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::LogConfig;

TEST(FatalMessageTest, IsPrintedWhateverIsLogged) {
  auto& logs = irs::Runtime::Get().Logs();
  absl::Cleanup restore = [&, before = logs.GetConfig()] {
    logs.SetConfig(before);
  };
  const LogConfig configs[] = {
    {.enabled = false},
    {
      .enabled = true,
      .mode = duckdb::LogMode::ENABLE_SELECTED,
      .storage = std::string{LogConfig::STDOUT_STORAGE_NAME},
      .enabled_log_types = {"HTTP"},
    },
    {
      .enabled = true,
      .storage = std::string{LogConfig::IN_MEMORY_STORAGE_NAME},
    },
  };
  for (const auto& config : configs) {
    logs.SetConfig(config);
    EXPECT_DEATH(SDB_FATAL(GENERAL, "the disk is gone"), "the disk is gone");
  }
}

TEST(LogWithoutLoggerTest, TakesWarningsAndWorse) {
  absl::Cleanup restore = [] {
    irs::log::SetLogger(&irs::Runtime::Get().Logs().GlobalLogger());
  };
  irs::log::SetLogger(nullptr);
  EXPECT_FALSE(
    irs::log::IsEnabled(duckdb::LogLevel::LOG_INFO, irs::log::GENERAL));
  EXPECT_TRUE(
    irs::log::IsEnabled(duckdb::LogLevel::LOG_WARNING, irs::log::GENERAL));
  EXPECT_TRUE(
    irs::log::IsEnabled(duckdb::LogLevel::LOG_FATAL, irs::log::GENERAL));
}

}  // namespace
