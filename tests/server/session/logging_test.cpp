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

#include <gtest/gtest.h>

#include <cstddef>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/log/storage.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/log/logging.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/context.hpp"
#include "server/execution/thread_context.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "tests/server/test_functions.hpp"

namespace {

using duckdb::LogContextScope;
using duckdb::LogLevel;

class LoggingTest : public ::testing::Test {
 protected:
  void SetUp() final {
    _manager.SetConfig({.enabled = true});
    _manager.TruncateLogStorage();
  }

  void TearDown() final {
    _manager.TruncateLogStorage();
    _manager.SetConfig(_before);
  }

  duckdb::LogManager& _manager = irs::Runtime::Get().Logs();
  const duckdb::LogConfig _before = _manager.GetConfig();
};

struct TestLogStorage final : duckdb::LogStorage {
  struct Message {
    LogContextScope scope;
    std::string type;
    LogLevel level;
    std::string text;
  };

  explicit TestLogStorage(std::string_view prefix) : prefix{prefix} {}

  void Write(const duckdb::LogEntry& entry) final {
    if (entry.message.starts_with(prefix)) {
      messages.push_back({entry.origin.context.scope, std::string{entry.type},
                          entry.level, std::string{entry.message}});
    }
  }

  std::string prefix;
  std::vector<Message> messages;
};

TEST_F(LoggingTest, DatabaseAndConnectionLogOverloads) {
  const auto storage = std::make_shared<TestLogStorage>("log-a-lot:");
  _manager.SetLogStorage("test_log_storage", storage);
  _manager.SetLogLevel(LogLevel::LOG_TRACE);
  duckdb::Connection con;
  const auto check = [&](const auto& source, LogContextScope scope) {
    for (const auto level : magic_enum::enum_values<LogLevel>()) {
      for (const auto type : {"default", "custom_type"}) {
        const auto first = storage->messages.size();
        DUCKDB_LOG_INTERNAL(source, type, level, "log-a-lot: simple");
        DUCKDB_LOG_INTERNAL(source, type, level, "log-a-lot: %s", "format");
        DUCKDB_LOG_INTERNAL(source, type, level,
                            std::string{"log-a-lot: string"});
        ASSERT_EQ(storage->messages.size(), first + 3);
        for (size_t i = first; i < first + 3; ++i) {
          const auto& message = storage->messages[i];
          EXPECT_EQ(message.scope, scope);
          EXPECT_EQ(message.type, type);
          EXPECT_EQ(message.level, level);
        }
        EXPECT_EQ(storage->messages[first].text, "log-a-lot: simple");
        EXPECT_EQ(storage->messages[first + 1].text, "log-a-lot: format");
        EXPECT_EQ(storage->messages[first + 2].text, "log-a-lot: string");
      }
    }
  };
  check(_manager.GlobalLoggerReference(), LogContextScope::DATABASE);
  check(*con.context, LogContextScope::CONNECTION);
}

struct ThreadLogState final : duckdb::LocalTableFunctionState {
  explicit ThreadLogState(duckdb::ExecutionContext& context)
    : logger{context.thread.logger} {}

  std::shared_ptr<duckdb::Logger> logger;
};

std::unique_ptr<duckdb::LocalTableFunctionState> InitThreadLogger(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput&,
  duckdb::GlobalTableFunctionState*) {
  return std::make_unique<ThreadLogState>(context);
}

void LogFromThread(duckdb::ClientContext&, duckdb::TableFunctionInput& input,
                   duckdb::DataChunk&) {
  const auto& state = irs::utils::downCast<ThreadLogState>(*input.local_state);
  DUCKDB_LOG_INFO(state.logger, "thread_logger");
}

void RegisterThreadLogger(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(duckdb::TableFunction{"test_thread_logger",
                                           {},
                                           LogFromThread,
                                           duckdb::BindSuccess,
                                           nullptr,
                                           InitThreadLogger});
}

SDB_TEST_FUNCTIONS kThreadLogger{"thread logger", &RegisterThreadLogger};

TEST_F(LoggingTest, ThreadContext) {
  const auto storage = std::make_shared<TestLogStorage>("thread_logger");
  _manager.SetLogStorage("test_log_storage", storage);
  duckdb::Connection con;
  con.Query("FROM test_thread_logger()")->ThrowIfError();
  ASSERT_EQ(storage->messages.size(), 1);
  EXPECT_EQ(storage->messages.front().scope, LogContextScope::THREAD);
  EXPECT_EQ(storage->messages.front().text, "thread_logger");
}

TEST_F(LoggingTest, PluggableStorage) {
  duckdb::Connection con;
  const auto storage = std::make_shared<TestLogStorage>("HELLO, BRO");
  _manager.SetLogStorage("test_log_storage", storage);
  _manager.SetLogStorage(duckdb::LogConfig::IN_MEMORY_STORAGE_NAME);
  con.Query("SET logging_storage = 'test_log_storage'")->ThrowIfError();
  con.Query("SELECT write_log('HELLO, BRO')")->ThrowIfError();
  ASSERT_EQ(storage->messages.size(), 1);
  EXPECT_EQ(storage->messages.front().text, "HELLO, BRO");
}

struct TextLogType : duckdb::DefaultLogType {
  static constexpr std::string_view NAME = "TextLog";
};

TEST_F(LoggingTest, RegisterVarcharType) {
  duckdb::LogManager manager;
  manager.RegisterLogType<TextLogType>();
  const auto* type = manager.LookupLogType(TextLogType::NAME);
  ASSERT_TRUE(type);
  EXPECT_EQ(type->level, LogLevel::LOG_INFO);
  EXPECT_EQ(type->type, duckdb::LogicalType::VARCHAR);
}

}  // namespace
