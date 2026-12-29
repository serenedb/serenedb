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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/log/storage.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/log/logging.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/context.hpp"
#include "server/execution/thread_context.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "tests/server/test_functions.hpp"

namespace {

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

void LogMessages(const auto& source) {
  for (const auto level : magic_enum::enum_values<LogLevel>()) {
    for (const auto type : {"default", "custom_type"}) {
      DUCKDB_LOG_INTERNAL(source, type, level, "log-a-lot: simple");
      DUCKDB_LOG_INTERNAL(source, type, level, "log-a-lot: %s", "format");
      DUCKDB_LOG_INTERNAL(source, type, level,
                          std::string{"log-a-lot: string"});
    }
  }
}

TEST_F(LoggingTest, DatabaseAndConnectionLogOverloads) {
  _manager.SetLogLevel(LogLevel::LOG_TRACE);
  duckdb::Connection con;
  LogMessages(_manager.GlobalLoggerReference());
  LogMessages(*con.context);
  _manager.Flush();

  const auto result = con.Query(
    "SELECT scope, type, log_level, message FROM "
    "sdb_logs(denormalized_table=true) "
    "WHERE starts_with(message, 'log-a-lot:') ORDER BY 1, 2, 3, 4");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  const auto rows = result->Collection().GetRows();
  size_t row = 0;
  for (const auto scope : {"CONNECTION", "DATABASE"}) {
    for (const auto type : {"custom_type", "default"}) {
      for (const auto level :
           {"DEBUG", "ERROR", "FATAL", "INFO", "TRACE", "WARNING"}) {
        for (const auto text :
             {"log-a-lot: format", "log-a-lot: simple", "log-a-lot: string"}) {
          SCOPED_TRACE(row);
          ASSERT_LT(row, rows.size());
          EXPECT_EQ(rows.GetValue(0, row).ToString(), scope);
          EXPECT_EQ(rows.GetValue(1, row).ToString(), type);
          EXPECT_EQ(rows.GetValue(2, row).ToString(), level);
          EXPECT_EQ(rows.GetValue(3, row).ToString(), text);
          ++row;
        }
      }
    }
  }
  EXPECT_EQ(row, rows.size());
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
  duckdb::Connection con;
  con.Query("FROM test_thread_logger()")->ThrowIfError();
  const auto result = con.Query(
    "SELECT scope, message FROM sdb_logs(denormalized_table=true) "
    "WHERE starts_with(message, 'thread_logger')");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(result->RowCount(), 1);
  const auto& logs = result->Collection();
  EXPECT_EQ(logs.GetValue(0, 0).ToString(), "THREAD");
  EXPECT_EQ(logs.GetValue(1, 0).ToString(), "thread_logger");
}

struct TestLogStorage final : duckdb::LogStorage {
  void Write(const duckdb::LogEntry& entry) final {
    if (entry.message == "HELLO, BRO") {
      received = true;
    }
  }

  bool received = false;
};

TEST_F(LoggingTest, PluggableStorage) {
  duckdb::Connection con;
  const auto storage = std::make_shared<TestLogStorage>();
  _manager.SetLogStorage("test_log_storage", storage);
  _manager.SetLogStorage(duckdb::LogConfig::IN_MEMORY_STORAGE_NAME);
  con.Query("SET logging_storage = 'test_log_storage'")->ThrowIfError();
  con.Query("SELECT write_log('HELLO, BRO')")->ThrowIfError();
  EXPECT_TRUE(storage->received);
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
