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

#include "iresearch/execution/operator/persistent/csv_rejects_table.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/definition.h"
#include "catalog/lookup.h"
#include "catalog/relation.h"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/planner/binder/statement/ddl.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

using sdb::catalog::Asked;
using sdb::catalog::Object;

namespace {

struct RejectedError {
  CSVErrorType type;
  std::string_view name;
};

constexpr auto kRejectedErrors = std::to_array<RejectedError>({
  {CSVErrorType::CAST_ERROR, "CAST"},
  {CSVErrorType::TOO_FEW_COLUMNS, "MISSING COLUMNS"},
  {CSVErrorType::TOO_MANY_COLUMNS, "TOO MANY COLUMNS"},
  {CSVErrorType::UNTERMINATED_QUOTES, "UNQUOTED VALUE"},
  {CSVErrorType::MAXIMUM_LINE_SIZE, "LINE SIZE OVER MAXIMUM"},
  {CSVErrorType::INVALID_ENCODING, "INVALID ENCODING"},
  {CSVErrorType::INVALID_STATE, "INVALID STATE"},
});

constexpr std::string_view kErrorType = "CSV_ERROR_TYPE";

struct RejectsColumn {
  std::string_view name;
  LogicalTypeId type;
};

constexpr auto kScanColumns = std::to_array<RejectsColumn>({
  {"scan_id", LogicalTypeId::UBIGINT},
  {"file_id", LogicalTypeId::UBIGINT},
  {"file_path", LogicalTypeId::VARCHAR},
  {"delimiter", LogicalTypeId::VARCHAR},
  {"quote", LogicalTypeId::VARCHAR},
  {"escape", LogicalTypeId::VARCHAR},
  {"newline_delimiter", LogicalTypeId::VARCHAR},
  {"skip_rows", LogicalTypeId::UINTEGER},
  {"has_header", LogicalTypeId::BOOLEAN},
  {"columns", LogicalTypeId::VARCHAR},
  {"date_format", LogicalTypeId::VARCHAR},
  {"timestamp_format", LogicalTypeId::VARCHAR},
  {"user_arguments", LogicalTypeId::VARCHAR},
});

constexpr auto kErrorColumns = std::to_array<RejectsColumn>({
  {"scan_id", LogicalTypeId::UBIGINT},
  {"file_id", LogicalTypeId::UBIGINT},
  {"line", LogicalTypeId::UBIGINT},
  {"line_byte_position", LogicalTypeId::UBIGINT},
  {"byte_position", LogicalTypeId::UBIGINT},
  {"column_idx", LogicalTypeId::UBIGINT},
  {"column_name", LogicalTypeId::VARCHAR},
  {"error_type", LogicalTypeId::ENUM},
  {"csv_line", LogicalTypeId::VARCHAR},
  {"error_message", LogicalTypeId::VARCHAR},
});

QualifiedName Temporary(std::string_view name) {
  QualifiedName temporary{Identifier{name}};
  temporary.temporary = true;
  return temporary;
}

const Object* Find(ClientContext& context, std::string_view name) {
  const auto written = Temporary(name);
  const auto found =
    sdb::catalog::SessionLookup(context).FindRelation(Asked{.name = written});
  const auto* local =
    found ? std::get_if<sdb::catalog::LocalRelation>(&*found) : nullptr;
  return local ? local->object : nullptr;
}

bool HasColumns(const Object& relation, std::span<const RejectsColumn> columns) {
  const auto* table = relation.If<sdb::catalog::TableDefinition>();
  return table &&
         absl::c_equal(table->columns, columns,
                       [](const sdb::catalog::Column& own,
                          const RejectsColumn& column) {
                         return own.name == column.name &&
                                own.type.id() == column.type;
                       });
}

void MakeErrorType(ClientContext& context) {
  const auto name = Temporary(kErrorType);
  if (sdb::catalog::SessionLookup(context).Find(sdb::catalog::NameSet::Types,
                                                Asked{.name = name})) {
    return;
  }
  std::array<std::string_view, kRejectedErrors.size()> labels;
  absl::c_transform(kRejectedErrors, labels.begin(),
                    [](const RejectedError& error) { return error.name; });
  auto info = std::make_unique<CreateTypeInfo>();
  info->temporary = true;
  info->name = name;
  info->type = EnumOf(labels);
  RunStatement(context, nullptr, CreateStatement{std::move(info)});
}

void MakeTable(ClientContext& context, std::string_view name,
               std::span<const RejectsColumn> columns) {
  auto info = std::make_unique<CreateTableInfo>();
  info->temporary = true;
  info->name = Temporary(name);
  info->columns.reserve(columns.size());
  for (const auto& column : columns) {
    info->columns.push_back({
      .name = Identifier{column.name},
      .type = column.type == LogicalTypeId::ENUM
                ? LogicalType::UNBOUND(std::make_unique<TypeExpression>(
                    Temporary(kErrorType),
                    std::vector<std::unique_ptr<ParsedExpression>>{}))
                : LogicalType{column.type},
    });
  }
  RunStatement(context, nullptr, CreateStatement{std::move(info)});
}

}  // namespace

std::string_view RejectedErrorName(CSVErrorType type) noexcept {
  const auto it =
    absl::c_find_if(kRejectedErrors, [&](const RejectedError& error) {
      return error.type == type;
    });
  return it == kRejectedErrors.end() ? std::string_view{} : it->name;
}

RejectedFiles& RejectedFiles::Of(ClientContext& context) {
  return *context.registered_state->GetOrCreate<RejectedFiles>(
    "csv_rejected_files");
}

RejectsTables RejectedFiles::Tables(ClientContext& context,
                                    std::string_view scans,
                                    std::string_view errors) {
  if (scans == errors) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("The names of the rejects scan and rejects error tables can't be "
              "the same. Use different names for these tables."));
  }
  absl::MutexLock lock{&_mutex};
  const auto* known_scans = Find(context, scans);
  const auto* known_errors = Find(context, errors);
  if (!known_scans && !known_errors) {
    MakeErrorType(context);
    MakeTable(context, scans, kScanColumns);
    MakeTable(context, errors, kErrorColumns);
    known_scans = Find(context, scans);
    known_errors = Find(context, errors);
  } else if (!known_scans || !known_errors ||
             !HasColumns(*known_scans, kScanColumns) ||
             !HasColumns(*known_errors, kErrorColumns)) {
    const auto in_use = [](const Object* table, std::string_view what) {
      return table ? absl::StrCat(what, " Table name \"", table->header.name,
                                  "\" is already in use. ")
                   : std::string{};
    };
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DUPLICATE_TABLE),
      ERR_MSG(in_use(known_scans, "Reject Scan"),
              in_use(known_errors, "Reject Error"),
              "Either drop the used name(s), or give other name options in the "
              "CSV Reader function."));
  }
  return {known_scans->header.oid, known_errors->header.oid};
}

uint64_t RejectedFiles::FirstNumber(uint64_t query, const void* scan,
                                    uint64_t files) {
  absl::MutexLock lock{&_mutex};
  if (_query != query) {
    _query = query;
    _next = 0;
    _first.clear();
  }
  if (!scan) {
    return _next++;
  }
  const auto [it, added] = _first.try_emplace(scan, _next);
  if (added) {
    _next += std::max<uint64_t>(files, 1);
  }
  return it->second;
}

}  // namespace duckdb
