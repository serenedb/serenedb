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

#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/pragma/show_queries.hpp"
#include "server/function/pragma_function.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

template<const std::string_view& Query>
std::string Replace(ClientContext&, const FunctionParameters&) {
  return std::string{Query};
}

template<typename Setting, bool On>
void Set(ClientContext& context, const FunctionParameters&) {
  sdb::SessionSettings::Change(context, Setting::Name, SetScope::SESSION,
                               Value::BOOLEAN(On),
                               &sdb::ConnectionContext::Get(context).Role());
}

void EnableProfiling(ClientContext& context, const FunctionParameters&) {
  sdb::SessionSettings::SetAgain(context, EnableProfilingSetting::Name,
                                 Value{context.config.profiler_print_format});
}

void DisableProfiling(ClientContext& context, const FunctionParameters&) {
  sdb::SessionSettings::Change(context, EnableProfilingSetting::Name,
                               SetScope::SESSION, Value{});
}

template<bool On>
void VerifyParallelism(ClientContext& context, const FunctionParameters&) {
  sdb::SessionSettings::CheckLock(context, "verify_parallelism");
  context.config.verify_parallelism = On;
}

constexpr std::string_view kVersion =
  "SELECT * FROM pg_catalog.pragma_version()";
constexpr std::string_view kPlatform =
  "SELECT * FROM pg_catalog.pragma_platform()";
constexpr std::string_view kUserAgent =
  "SELECT * FROM pg_catalog.pragma_user_agent()";
constexpr std::string_view kDatabaseSize =
  "SELECT * FROM pg_catalog.pragma_database_size()";
constexpr std::string_view kFunctions =
  "SELECT function_name AS name, upper(function_type) AS type, "
  "parameter_types AS parameters, varargs, return_type, "
  "has_side_effects AS side_effects FROM pg_catalog.sdb_functions() "
  "WHERE function_type IN ('scalar', 'aggregate') ORDER BY 1";

struct Query {
  std::string_view name;
  pragma_query_t query;
};

constexpr Query kQueries[] = {
  {"database_size", Replace<kDatabaseSize>},
  {"functions", Replace<kFunctions>},
  {"platform", Replace<kPlatform>},
  {"show_databases", Replace<kShowDatabases>},
  {"show_tables",
   [](ClientContext&, const FunctionParameters&) { return ShowTablesQuery(); }},
  {"show_tables_expanded", Replace<kShowAllTables>},
  {"user_agent", Replace<kUserAgent>},
  {"version", Replace<kVersion>},
};

struct Switch {
  std::string_view name;
  pragma_function_t set;
};

constexpr Switch kSwitches[] = {
  {"enable_profile", EnableProfiling},
  {"enable_profiling", EnableProfiling},
  {"disable_profile", DisableProfiling},
  {"disable_profiling", DisableProfiling},
  {"verify_parallelism", VerifyParallelism<true>},
  {"disable_verify_parallelism", VerifyParallelism<false>},
  {"enable_optimizer", Set<EnableOptimizerSetting, true>},
  {"disable_optimizer", Set<EnableOptimizerSetting, false>},
  {"enable_progress_bar", Set<EnableProgressBarSetting, true>},
  {"disable_progress_bar", Set<EnableProgressBarSetting, false>},
  {"enable_print_progress_bar", Set<EnableProgressBarPrintSetting, true>},
  {"disable_print_progress_bar", Set<EnableProgressBarPrintSetting, false>},
};

std::string StorageInfo(ClientContext&, const FunctionParameters& parameters) {
  return absl::StrCat(
    "SELECT * FROM pg_catalog.pragma_storage_info(",
    SQLString::ToString(StringValue::Get(parameters.values.front())), ")");
}

}  // namespace

void RegisterPragmaFunctions(BuiltinFunctions& builtins) {
  for (const auto& pragma : kQueries) {
    builtins.AddFunction(PragmaFunction{pragma.name, pragma.query});
  }
  for (const auto& pragma : kSwitches) {
    builtins.AddFunction(PragmaFunction{pragma.name, pragma.set});
  }
  builtins.AddFunction(PragmaFunction{
    "storage_info",
    StorageInfo,
    FunctionSignature{}.AddPositionalOnly("table_name", LogicalType::VARCHAR),
  });
}

}  // namespace duckdb
