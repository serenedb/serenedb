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

#include <absl/strings/str_replace.h>

#include <atomic>
#include <cstdlib>
#include <memory>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/tableref/column_data_ref.hpp"
#include "iresearch/shell/shell_state.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "linenoise/history.hpp"

namespace duckdb {
namespace {

using duckdb_shell::ShellState;

void GetEnv(DataChunk& args, ExpressionState&, Vector& result) {
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, [&](string_t name) {
      const char* value = std::getenv(name.GetString().c_str());
      return StringVector::AddString(result, value ? value : "");
    });
}

std::unique_ptr<FunctionData> BindGetEnv(BindScalarFunctionInput& input) {
  if (!Settings::Get<EnableExternalAccessSetting>(input.GetClientContext())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("getenv is disabled through configuration"));
  }
  return nullptr;
}

struct HistoryEntry {
  idx_t id = 0;
  std::string sql;
};

constexpr std::tuple kHistoryColumns{
  Col{"id", &HistoryEntry::id},
  Col{"sql", &HistoryEntry::sql},
};

ListedRows<HistoryEntry> ListHistory(ClientContext&, TableFunctionInitInput&) {
  const auto count = History::GetLength();
  std::vector<HistoryEntry> entries;
  entries.reserve(count);
  for (idx_t i = 0; i < count; ++i) {
    entries.push_back({
      .id = i + 1,
      .sql = absl::StrReplaceAll(History::GetEntry(i), {{"\r\n", "\n"}}),
    });
  }
  return entries;
}

bool IsShell(const ClientContext& context) {
  return ShellState::interrupt_context.load(std::memory_order_acquire) ==
         &context;
}

}  // namespace

void RegisterShell(BuiltinFunctions& loader) {
  loader.AddFunction(ScalarFunction{"getenv",
                                    {{"name", LogicalType::VARCHAR}},
                                    LogicalType::VARCHAR,
                                    GetEnv,
                                    BindGetEnv});
  loader.AddFunction(
    ListingFunction<kHistoryColumns, ListHistory>("shell_history"));
}

std::unique_ptr<TableRef> ShellScanLastResult(ClientContext& context,
                                              std::string_view name) {
  if (name != "_" || !IsShell(context)) {
    return nullptr;
  }
  auto& state = ShellState::Get();
  if (!state.last_result) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_TABLE),
      ERR_MSG("failed to query last result \"_\": no result available"));
  }
  state.last_result_referenced = true;
  return std::make_unique<ColumnDataRef>(state.last_result->Collection(),
                                         state.last_result->GetNames());
}

void ReleaseShellResult(ClientContext& context) {
  if (!IsShell(context)) {
    return;
  }
  if (auto& state = ShellState::Get(); !state.last_result_referenced) {
    state.last_result.reset();
  }
}

}  // namespace duckdb
