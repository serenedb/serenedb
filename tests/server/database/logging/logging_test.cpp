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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <cstddef>
#include <iresearch/common/identifier.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/execution/execution_context.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/function.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/logging/log_manager.hpp>
#include <iresearch/logging/log_storage.hpp>
#include <iresearch/logging/log_type.hpp>
#include <iresearch/logging/logger.hpp>
#include <iresearch/logging/logging.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/parallel/thread_context.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "app/embedded.h"

namespace {

using duckdb::Logger;
using duckdb::LogLevel;

struct Level {
  LogLevel value;
  std::string_view name;
};

constexpr Level kLevels[] = {
  {.value = LogLevel::LOG_TRACE, .name = "TRACE"},
  {.value = LogLevel::LOG_DEBUG, .name = "DEBUG"},
  {.value = LogLevel::LOG_INFO, .name = "INFO"},
  {.value = LogLevel::LOG_WARNING, .name = "WARNING"},
  {.value = LogLevel::LOG_ERROR, .name = "ERROR"},
  {.value = LogLevel::LOG_FATAL, .name = "FATAL"},
};

void LogAll(auto& source) {
  for (const auto& level : kLevels) {
    DUCKDB_LOG_INTERNAL(source, "default", level.value, "log-a-lot: 'simple'");
    DUCKDB_LOG_INTERNAL(source, "default", level.value, "log-a-lot: '%s'",
                        "format");
    DUCKDB_LOG_INTERNAL(source, "default", level.value,
                        std::string{"log-a-lot: 'string type'"});
    DUCKDB_LOG_INTERNAL(source, "custom_type", level.value,
                        "log-a-lot: 'simple with type'");
    DUCKDB_LOG_INTERNAL(source, "custom_type", level.value, "log-a-lot: '%s'",
                        "format with type");
    DUCKDB_LOG_INTERNAL(source, "custom_type", level.value,
                        std::string{"log-a-lot: 'string type with type'"});
  }
}

struct Message {
  std::string_view type;
  std::string_view text;
};

constexpr Message kMessages[] = {
  {.type = "default", .text = "log-a-lot: 'simple'"},
  {.type = "default", .text = "log-a-lot: 'format'"},
  {.type = "default", .text = "log-a-lot: 'string type'"},
  {.type = "custom_type", .text = "log-a-lot: 'simple with type'"},
  {.type = "custom_type", .text = "log-a-lot: 'format with type'"},
  {.type = "custom_type", .text = "log-a-lot: 'string type with type'"},
};

struct Filter {
  std::string_view types;
  std::string_view mode;
  std::span<const Message> expected;
};

TEST(LoggingTest, LevelsAndTypeFilters) {
  constexpr auto kCustom = std::span{kMessages}.last(3);
  constexpr Filter kFilters[] = {
    {.types = "", .mode = "", .expected = kMessages},
    {.types = "SET enabled_log_types='custom_type,default'",
     .mode = "SET logging_mode='enable_selected'",
     .expected = kMessages},
    {.types = "SET enabled_log_types='custom_type'",
     .mode = "SET logging_mode='enable_selected'",
     .expected = kCustom},
    {.types = "SET disabled_log_types='default'",
     .mode = "SET logging_mode='disable_selected'",
     .expected = kCustom},
    {.types = "SET disabled_log_types='custom_type,default'",
     .mode = "SET logging_mode='disable_selected'",
     .expected = {}},
  };
  for (size_t min = 0; min < std::size(kLevels); ++min) {
    const auto levels = std::span{kLevels}.subspan(min);
    for (const auto& filter : kFilters) {
      SCOPED_TRACE(absl::StrCat(levels.front().name, " ", filter.types));
      auto db = sdb::app::NewInstance();
      duckdb::Connection con{db};
      con.Query("SET enable_logging=true")->ThrowIfError();
      con.Query(absl::StrCat("SET logging_level='", levels.front().name, "'"))
        ->ThrowIfError();
      if (!filter.types.empty()) {
        con.Query(filter.types)->ThrowIfError();
        con.Query(filter.mode)->ThrowIfError();
      }

      LogAll(*db.instance);
      LogAll(*con.context);

      // The private database has no log view. Request the same context join
      // and timestamp order directly from the registered table function.
      auto result = con.Query(
        "SELECT type, log_level, message FROM "
        "sdb_logs(denormalized_table=true) "
        "WHERE starts_with(message, 'log-a-lot:')");
      ASSERT_FALSE(result->HasError()) << result->GetError();
      constexpr size_t kSources = 2;
      ASSERT_EQ(result->RowCount(),
                kSources * levels.size() * filter.expected.size());
      const auto& logs = result->Collection();
      size_t row = 0;
      for (size_t source = 0; source < kSources; ++source) {
        for (const auto& level : levels) {
          for (const auto& message : filter.expected) {
            SCOPED_TRACE(row);
            EXPECT_EQ(logs.GetValue(0, row).GetValue<std::string>(),
                      message.type);
            EXPECT_EQ(logs.GetValue(1, row).GetValue<std::string>(),
                      level.name);
            EXPECT_EQ(logs.GetValue(2, row).GetValue<std::string>(),
                      message.text);
            ++row;
          }
        }
      }
    }
  }
}

struct ThreadLogState final : duckdb::LocalTableFunctionState {
  // The execution context no longer has a Logger::Get overload. Retain its
  // thread logger so the scan still logs with the initiating thread's scope.
  explicit ThreadLogState(duckdb::ExecutionContext& context)
    : logger{context.thread.logger} {}

  std::shared_ptr<Logger> logger;
};

std::unique_ptr<duckdb::LocalTableFunctionState> InitThreadLogger(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput&,
  duckdb::GlobalTableFunctionState*) {
  return std::make_unique<ThreadLogState>(context);
}

std::unique_ptr<duckdb::FunctionData> BindThreadLogger(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  names.emplace_back("value");
  types.emplace_back(duckdb::LogicalType::INTEGER);
  return std::make_unique<duckdb::TableFunctionData>();
}

void LogFromThread(duckdb::ClientContext&, duckdb::TableFunctionInput& input,
                   duckdb::DataChunk&) {
  const auto& state = input.local_state->Cast<ThreadLogState>();
  DUCKDB_LOG_INTERNAL(state.logger, "duckdb.", LogLevel::LOG_INFO,
                      "thread_logger");
}

TEST(LoggingTest, ThreadContext) {
  auto db = sdb::app::NewInstance();
  duckdb::Connection con{db};
  // SereneDB registers table functions directly without an extension loader.
  duckdb::BuiltinFunctions builtins{*db.instance};
  builtins.AddFunction(duckdb::TableFunction{"test_thread_logger",
                                             {},
                                             LogFromThread,
                                             BindThreadLogger,
                                             nullptr,
                                             InitThreadLogger});
  con.Query("SET enable_logging=true")->ThrowIfError();
  con.Query("FROM test_thread_logger()")->ThrowIfError();
  auto result = con.Query(
    "SELECT scope, message FROM sdb_logs(denormalized_table=true) "
    "WHERE starts_with(message, 'thread_logger')");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(result->RowCount(), 1);
  const auto& logs = result->Collection();
  EXPECT_EQ(logs.GetValue(0, 0).GetValue<std::string>(), "THREAD");
  EXPECT_EQ(logs.GetValue(1, 0).GetValue<std::string>(), "thread_logger");
}

struct MyLogStorage final : duckdb::LogStorage {
  void WriteLogEntry(duckdb::timestamp_t, LogLevel, std::string_view,
                     std::string_view message,
                     const duckdb::RegisteredLoggingContext&) final {
    messages.emplace(message);
  }

  void WriteLogEntries(duckdb::DataChunk&,
                       const duckdb::RegisteredLoggingContext&) final {}
  void Flush(duckdb::LoggingTargetTable) final {}
  void FlushAll() final {}
  bool IsEnabled(duckdb::LoggingTargetTable table) final {
    return table == duckdb::LoggingTargetTable::ALL_LOGS;
  }
  const std::string GetStorageName() final { return "MyLogStorage"; }

  irs::containers::FlatHashSet<std::string> messages;
};

TEST(LoggingTest, PluggableStorage) {
  auto db = sdb::app::NewInstance();
  duckdb::Connection con{db};
  auto storage = std::make_shared<MyLogStorage>();
  auto& manager = db.instance->GetLogManager();
  // Registration activates custom storage in SereneDB. Switch back to memory
  // so the SQL setting must select the registered storage by name.
  manager.SetLogStorage(*db.instance, "my_log_storage", storage);
  manager.SetLogStorage(*db.instance,
                        duckdb::LogConfig::IN_MEMORY_STORAGE_NAME);
  con.Query("SET enable_logging=true")->ThrowIfError();
  con.Query("SET logging_storage='my_log_storage'")->ThrowIfError();
  con.Query("SELECT write_log('HELLO, BRO')")->ThrowIfError();
  EXPECT_TRUE(storage->messages.contains("HELLO, BRO"));
}

struct CorrectLogType final : duckdb::LogType {
  CorrectLogType() : LogType{"CorrectLogType", LogLevel::LOG_INFO} {}
};

TEST(LoggingTest, RegisterVarcharType) {
  auto db = sdb::app::NewInstance();
  duckdb::Connection con{db};
  auto& manager = db.instance->GetLogManager();
  ASSERT_NO_THROW(manager.RegisterLogType(std::make_unique<CorrectLogType>()));
  const auto type = manager.LookupLogType("CorrectLogType");
  ASSERT_TRUE(type);
  EXPECT_FALSE(type->is_structured);
  EXPECT_EQ(type->type, duckdb::LogicalType::VARCHAR);
}

}  // namespace
