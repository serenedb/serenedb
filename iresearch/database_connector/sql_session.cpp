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

#include "iresearch/database_connector/sql_session.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <atomic>
#include <iresearch/common/constants.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/utils/assert.hpp>
#include <utility>

namespace sdb::remote {
namespace {

struct SqlRead {
  SqlSession& session;
  duckdb::ClientContext& context;
  const catalog::RemoteObject& object;
  std::vector<duckdb::column_t> columns;
  std::vector<std::string> statements;
  std::atomic<size_t> next{0};
};

class SqlRows final : public catalog::RemoteRows {
 public:
  SqlRows(std::shared_ptr<SqlRead> read, bool first) noexcept
    : _read{std::move(read)}, _first{first} {}

  uint64_t Batch() const noexcept final { return _statement; }

  bool Next(duckdb::DataChunk& out) final {
    for (;;) {
      if (!_running && !Start()) {
        return false;
      }
      if (_cursor->Next(out)) {
        return true;
      }
      _running = false;
    }
  }

 private:
  bool Start() {
    if (_read->next.load(std::memory_order_relaxed) >=
        _read->statements.size()) {
      _cursor.reset();
      return false;
    }
    if (!_cursor) {
      _cursor = _read->session.Open(_read->context, _read->object,
                                    _read->columns, _first);
      if (!_cursor) {
        return false;
      }
    }
    _statement = _read->next.fetch_add(1, std::memory_order_relaxed);
    if (_statement >= _read->statements.size()) {
      _cursor.reset();
      return false;
    }
    _cursor->Start(_read->statements[_statement]);
    _running = true;
    return true;
  }

  std::shared_ptr<SqlRead> _read;
  std::unique_ptr<SqlCursor> _cursor;
  size_t _statement = 0;
  bool _first;
  bool _running = false;
};

std::string Conditions(const SqlDialect& dialect,
                       const catalog::RemoteObject& object,
                       const catalog::ReadRequest& request) {
  std::string out;
  if (!request.filters) {
    return out;
  }
  for (const auto& entry : *request.filters) {
    const auto mark = out.size();
    absl::StrAppend(&out, mark == 0 ? "" : " AND ");
    if (!AppendColumnFilter(dialect, out, object,
                            request.filter_columns[entry.GetIndex()],
                            entry.Filter())) {
      SDB_ASSERT(duckdb::ExpressionFilter::IsOptionalFilter(entry.Filter()));
      out.resize(mark);
    }
  }
  return out;
}

std::string SelectFrom(const SqlDialect& dialect,
                       const catalog::RemoteObject& object,
                       std::span<const duckdb::column_t> columns) {
  const auto& own = static_cast<const SqlOwn&>(*object.own);
  std::string out = "SELECT ";
  std::string_view separator;
  for (const auto column : columns) {
    absl::StrAppend(&out, separator);
    if (!duckdb::IsVirtualColumn(column)) {
      absl::StrAppend(&out, own.selects[column]);
    } else if (column == duckdb::COLUMN_IDENTIFIER_EMPTY ||
               own.row_id_select.empty()) {
      absl::StrAppend(&out, dialect.NoColumn());
    } else {
      absl::StrAppend(&out, own.row_id_select);
    }
    separator = ", ";
  }
  if (columns.empty()) {
    absl::StrAppend(&out, dialect.NoColumn());
  }
  absl::StrAppend(&out, " FROM ");
  if (object.path.empty()) {
    absl::StrAppend(&out, "(", object.text, ") AS q");
  } else {
    AppendPath(dialect, out, object.path);
  }
  return out;
}

void AppendEnd(const SqlDialect& dialect, std::string& out,
               const catalog::RemoteObject& object,
               const catalog::ReadRequest& request) {
  std::string_view separator = " ORDER BY ";
  for (const auto& order : request.order) {
    const auto& column = object.columns[order.column];
    std::string name;
    dialect.AppendName(name, column.name);
    absl::StrAppend(&out, separator);
    [[maybe_unused]] const bool ordered = dialect.AppendOrder(
      out, name, column.type, order.order, order.nulls);
    SDB_ASSERT(ordered);
    separator = ", ";
  }
  if (request.limit) {
    absl::StrAppend(&out, " LIMIT ", *request.limit);
  }
  if (request.offset != 0) {
    absl::StrAppend(&out, " OFFSET ", request.offset);
  }
}

}  // namespace

bool AppendColumnFilter(const SqlDialect& dialect, std::string& out,
                        const catalog::RemoteObject& object,
                        duckdb::column_t column,
                        const duckdb::TableFilter& filter) {
  const auto& expression =
    *duckdb::ExpressionFilter::GetExpressionFilter(filter, "remote scan").expr;
  if (duckdb::IsVirtualColumn(column)) {
    return dialect.AppendRowIdFilter(out, expression);
  }
  const auto& described = object.columns[column];
  if (!described.comparable) {
    return false;
  }
  std::string name;
  dialect.AppendName(name, described.name);
  return AppendFilter(dialect, out, name, expression);
}

std::vector<std::unique_ptr<catalog::RemoteRows>> SqlSession::Read(
  catalog::RemoteCall& call, const catalog::RemoteObject& object,
  const catalog::ReadRequest& request) {
  std::vector<std::string> statements;
  if (static_cast<const SqlOwn&>(*object.own).plain) {
    statements.push_back(object.text);
  } else {
    const auto conditions = Conditions(_dialect, object, request);
    const auto select = SelectFrom(_dialect, object, request.columns);
    const bool whole = request.readers < 2 || object.path.empty() ||
                       !request.order.empty() || request.limit ||
                       request.offset != 0;
    const auto parts =
      whole ? std::vector<std::string>{} : Split(call, object, request.readers);
    statements.reserve(std::max<size_t>(parts.size(), 1));
    for (const auto& part : parts) {
      statements.push_back(absl::StrCat(select, " WHERE ", part,
                                        conditions.empty() ? "" : " AND ",
                                        conditions));
    }
    if (parts.empty()) {
      auto& statement = statements.emplace_back(absl::StrCat(
        select, conditions.empty() ? "" : " WHERE ", conditions));
      AppendEnd(_dialect, statement, object, request);
    }
  }
  const auto readers = std::min<size_t>(request.readers, statements.size());
  std::shared_ptr<SqlRead> read{new SqlRead{
    .session = *this,
    .context = call.session,
    .object = object,
    .columns = {request.columns.begin(), request.columns.end()},
    .statements = std::move(statements),
  }};
  std::vector<std::unique_ptr<catalog::RemoteRows>> rows;
  rows.reserve(readers);
  for (size_t i = 0; i != std::max<size_t>(readers, 1); ++i) {
    rows.push_back(std::make_unique<SqlRows>(read, i == 0));
  }
  return rows;
}

}  // namespace sdb::remote
