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

#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <cstdint>
#include <iresearch/common/types/value.hpp>
#include <iresearch/logging/log_type.hpp>
#include <iresearch/logging/logger.hpp>
#include <iresearch/logging/logging.hpp>
#include <iresearch/main/client_context.hpp>
#include <string>
#include <string_view>

namespace sdb::remote {

enum class QueryLogName : uint8_t {
  Postgres,
  ClickHouse,
};

template<QueryLogName Name>
class QueryLog final : public duckdb::LogType {
 public:
  static constexpr const char* NAME = Name == QueryLogName::Postgres
                                        ? "PostgresQueryLog"
                                        : "ClickHouseQueryLog";
  static constexpr auto LEVEL = duckdb::LogLevel::LOG_DEBUG;

  QueryLog()
    : LogType{NAME, LEVEL,
              duckdb::LogicalType::STRUCT(
                {{"query", duckdb::LogicalType::VARCHAR},
                 {"duration_ms", duckdb::LogicalType::BIGINT}})} {}

  static std::string ConstructLogMessage(std::string_view query,
                                         absl::Time start) {
    return duckdb::Value::STRUCT(
             {{"query", duckdb::Value{std::string{query}}},
              {"duration_ms", duckdb::Value::BIGINT(absl::ToInt64Milliseconds(
                                absl::Now() - start))}})
      .ToString();
  }
};

using PostgresQueryLog = QueryLog<QueryLogName::Postgres>;
using ClickHouseQueryLog = QueryLog<QueryLogName::ClickHouse>;

template<typename Log>
void LogQuery(duckdb::ClientContext& context, std::string_view query,
              absl::Time start) {
  using duckdb::Logger;
  DUCKDB_LOG(context, Log, query, start);
}

}  // namespace sdb::remote
