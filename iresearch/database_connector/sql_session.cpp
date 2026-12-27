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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <atomic>
#include <iresearch/common/constants.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

namespace sdb::remote {
namespace {

struct SharedRead {
  SqlSession& session;
  SqlRead read;
  std::vector<std::string> statements;
  std::atomic<size_t> next{0};
};

class SqlRows final : public catalog::RemoteRows {
 public:
  SqlRows(std::shared_ptr<SharedRead> shared, bool first) noexcept
    : _shared{std::move(shared)}, _first{first} {}

  uint64_t Batch() const noexcept final { return _statement; }

  bool Next(duckdb::DataChunk& out) final {
    while (_running || Start()) {
      if (_cursor->Next(out)) {
        return true;
      }
      _running = false;
    }
    _cursor.reset();
    return false;
  }

 private:
  bool Start() {
    const auto count = _shared->statements.size();
    if (_shared->next.load(std::memory_order_relaxed) >= count) {
      return false;
    }
    if (!_cursor) {
      _cursor = _shared->session.Open(_shared->read, _first);
      if (!_cursor) {
        return false;
      }
    }
    _statement = _shared->next.fetch_add(1, std::memory_order_relaxed);
    if (_statement >= count) {
      return false;
    }
    _cursor->Start(_shared->statements[_statement]);
    _running = true;
    return true;
  }

  std::shared_ptr<SharedRead> _shared;
  std::unique_ptr<SqlCursor> _cursor;
  size_t _statement = 0;
  bool _first;
  bool _running = false;
};

const SqlOwn& OwnOf(const catalog::RemoteObject& object) noexcept {
  return static_cast<const SqlOwn&>(*object.own);
}

const SqlVirtualColumn* FindVirtual(const SqlOwn& own,
                                    duckdb::column_t column) {
  const auto it = absl::c_find_if(own.virtual_columns, [&](const auto& known) {
    return known.column == column;
  });
  return it == own.virtual_columns.end() ? nullptr : &*it;
}

std::string Conditions(const SqlDialect& dialect,
                       const catalog::RemoteObject& object,
                       const catalog::ReadRequest& request) {
  std::string out;
  if (!request.filters) {
    return out;
  }
  for (const auto& entry : *request.filters) {
    const auto& filter =
      *duckdb::ExpressionFilter::GetExpressionFilter(entry.Filter(), "remote")
         .expr;
    const auto mark = out.size();
    absl::StrAppend(&out, mark == 0 ? "" : " AND ");
    if (!AppendColumnFilter(dialect, out, object,
                            request.filter_columns[entry.GetIndex()], filter)) {
      SDB_ASSERT(duckdb::ExpressionFilter::IsOptionalFilter(entry.Filter()));
      out.resize(mark);
    }
  }
  return out;
}

std::string SelectText(const SqlDialect& dialect,
                       const catalog::RemoteObject& object,
                       std::span<const duckdb::column_t> columns) {
  const auto& own = OwnOf(object);
  std::string out = "SELECT ";
  std::string_view separator;
  for (const auto column : columns) {
    const auto select = [&] -> std::string_view {
      if (!duckdb::IsVirtualColumn(column)) {
        return SelectOf(object, static_cast<uint32_t>(column));
      }
      const auto* known = FindVirtual(own, column);
      return known ? known->select : dialect.no_column;
    }();
    absl::StrAppend(&out, std::exchange(separator, ", "), select);
  }
  absl::StrAppend(&out, columns.empty() ? dialect.no_column : "");
  return out;
}

std::vector<uint32_t> ColumnsRead(const catalog::RemoteObject& object,
                                  std::span<const duckdb::column_t> columns) {
  std::vector<uint32_t> read;
  read.reserve(columns.size());
  for (const auto column : columns) {
    if (!duckdb::IsVirtualColumn(column)) {
      read.push_back(static_cast<uint32_t>(column));
    } else if (const auto* known = FindVirtual(OwnOf(object), column);
               known && known->reads) {
      read.push_back(*known->reads);
    }
  }
  return read;
}

}  // namespace

bool AppendOrder(const SqlDialect& dialect, std::string& out,
                 const catalog::RemoteObject& object,
                 const catalog::RemoteOrder& order) {
  const auto& column = object.columns[order.column];
  return dialect.append_order(
    out, {
           .column = OwnOf(object).columns[order.column].name,
           .type = column.type,
           .remote_type = column.remote_type,
           .descending = order.descending,
           .nulls_first = order.nulls_first,
         });
}

std::string OrderText(const SqlDialect& dialect,
                      const catalog::RemoteObject& object,
                      std::span<const catalog::RemoteOrder> order) {
  std::string out;
  std::string_view separator = "ORDER BY ";
  for (const auto& key : order) {
    out += std::exchange(separator, ", ");
    [[maybe_unused]] const bool ordered =
      AppendOrder(dialect, out, object, key);
    SDB_ASSERT(ordered);
  }
  return out;
}

std::string LimitText(std::optional<uint64_t> limit, uint64_t offset) {
  std::string out;
  if (limit) {
    absl::StrAppend(&out, "LIMIT ", *limit);
  }
  if (offset != 0) {
    absl::StrAppend(&out, limit ? " " : "", "OFFSET ", offset);
  }
  return out;
}

std::string_view SelectOf(const catalog::RemoteObject& object,
                          uint32_t column) {
  const std::string_view select = OwnOf(object).columns[column].select;
  if (select.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot read column \"", object.columns[column].name, "\" of \"",
              absl::StrJoin(object.path, "."), "\""),
      ERR_DETAIL("A field of its type ", object.columns[column].remote_type,
                 " can only be read as text."));
  }
  return select;
}

void ThrowColumnChanged(const catalog::RemoteObject& object, uint32_t column) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("the type of column \"", object.columns[column].name,
                          object.path.empty() ? "" : "\" of \"",
                          absl::StrJoin(object.path, "."), "\" has changed"),
                  ERR_HINT("Run it again."));
}

std::string FromText(const SqlOwn& own, std::span<const uint32_t> columns,
                     std::string_view rest) {
  if (absl::c_none_of(
        columns, [&](uint32_t column) { return own.columns[column].nested; })) {
    return absl::StrCat(" FROM ", own.from, rest);
  }
  std::vector<std::string_view> names;
  names.reserve(columns.size());
  for (const auto column : columns) {
    if (const std::string_view name = own.columns[column].name;
        !absl::c_linear_search(names, name)) {
      names.push_back(name);
    }
  }
  return absl::StrCat(" FROM (SELECT ", absl::StrJoin(names, ", "), " FROM ",
                      own.from, rest, ")");
}

bool AppendColumnFilter(const SqlDialect& dialect, std::string& out,
                        const catalog::RemoteObject& object,
                        duckdb::column_t column,
                        const duckdb::Expression& filter) {
  const auto& own = OwnOf(object);
  if (duckdb::IsVirtualColumn(column)) {
    const auto* known = FindVirtual(own, column);
    return known && known->filters &&
           AppendFilter(*known->filters, out, known->select, filter);
  }
  return object.columns[column].comparable &&
         AppendFilter(dialect, out, own.columns[column].name, filter);
}

void SetQueryColumns(const SqlDialect& dialect,
                     const catalog::RemoteObject& query,
                     std::span<const std::string_view> casts, SqlOwn& own) {
  irs::containers::FlatHashSet<std::string_view> names;
  const bool distinct = absl::c_all_of(query.columns, [&](const auto& column) {
    return names.emplace(column.name).second;
  });
  own.columns.reserve(query.columns.size());
  for (size_t i = 0; i != query.columns.size(); ++i) {
    auto name = distinct ? QuotedName(dialect, query.columns[i].name)
                         : absl::StrCat("c", i);
    auto select = casts.empty() ? name : absl::StrCat(name, casts[i]);
    own.columns.push_back(
      {.name = std::move(name), .select = std::move(select)});
  }
  own.from = absl::StrCat("(", query.text, "\n) AS q");
  if (!distinct) {
    absl::StrAppend(
      &own.from, "(",
      absl::StrJoin(own.columns, ", ",
                    [](std::string* out, const SqlColumn& column) {
                      absl::StrAppend(out, column.name);
                    }),
      ")");
  }
}

std::vector<duckdb::LogicalType> TypesOf(const SqlRead& read) {
  std::vector<duckdb::LogicalType> types;
  types.reserve(read.columns.size());
  for (const auto column : read.columns) {
    types.push_back(!duckdb::IsVirtualColumn(column)
                      ? read.object.columns[column].type
                    : column == duckdb::COLUMN_IDENTIFIER_EMPTY
                      ? duckdb::LogicalType::BOOLEAN
                      : read.object.virtual_columns.at(column).type);
  }
  return types;
}

void SetRowCount(const SqlRead& read, uint64_t rows, duckdb::DataChunk& out) {
  for (size_t i = 0; i != read.columns.size(); ++i) {
    if (duckdb::IsVirtualColumn(read.columns[i])) {
      duckdb::FlatVector::SetNull(out.data[i], 0, true);
    } else {
      *duckdb::FlatVector::GetDataMutable<int64_t>(out.data[i]) =
        static_cast<int64_t>(rows);
    }
  }
  out.SetChildCardinality(1);
}

catalog::RemoteObject SqlSession::Planned(catalog::RemoteCall&,
                                          const duckdb::SQLStatement& create,
                                          const catalog::RemotePath& target) {
  const auto& table = irs::utils::downCast<duckdb::CreateTableInfo>(
    *irs::utils::downCast<duckdb::CreateStatement>(create).info);
  catalog::RemoteObject planned{.path = target};
  planned.columns.reserve(table.columns.size());
  for (const auto& column : table.columns) {
    planned.columns.push_back({
      .name = column.name.GetIdentifierName(),
      .type = _dialect.stored_type(column.type),
    });
  }
  return planned;
}

std::vector<std::unique_ptr<catalog::RemoteRows>> SqlSession::Read(
  catalog::RemoteCall& call, const catalog::RemoteObject& object,
  const catalog::ReadRequest& request) {
  std::vector<std::string> statements;
  std::string snapshot;
  if (request.query && (object.columns.empty() ||
                        (request.query->plain && !_dialect.nests_everything))) {
    statements.push_back(object.text);
  } else {
    const auto conditions = Conditions(_dialect, object, request);
    const auto select = SelectText(_dialect, object, request.columns);
    const auto read = ColumnsRead(object, request.columns);
    const auto statement = [&](std::string_view rest) {
      return absl::StrCat(select, FromText(OwnOf(object), read, rest));
    };
    const bool whole = request.readers < 2 || request.query ||
                       !request.order.empty() || request.limit ||
                       request.offset != 0;
    auto parts = whole ? SqlParts{} : Split(call, object, request.readers);
    snapshot = std::move(parts.snapshot);
    statements.reserve(std::max<size_t>(parts.conditions.size(), 1));
    for (const auto& part : parts.conditions) {
      statements.push_back(statement(absl::StrCat(
        " WHERE ", part, conditions.empty() ? "" : " AND ", conditions)));
    }
    if (statements.empty()) {
      const auto order = OrderText(_dialect, object, request.order);
      const auto limit = LimitText(request.limit, request.offset);
      statements.push_back(statement(absl::StrCat(
        conditions.empty() ? "" : " WHERE ", conditions,
        order.empty() ? "" : " ", order, limit.empty() ? "" : " ", limit)));
    }
  }
  const auto readers =
    std::clamp<size_t>(request.readers, 1, statements.size());
  const auto shared = std::make_shared<SharedRead>(
    *this,
    SqlRead{
      .context = call.session,
      .object = object,
      .columns = {request.columns.begin(), request.columns.end()},
      .query = request.query,
      .snapshot = std::move(snapshot),
    },
    std::move(statements));
  std::vector<std::unique_ptr<catalog::RemoteRows>> rows;
  rows.reserve(readers);
  for (size_t i = 0; i != readers; ++i) {
    rows.push_back(std::make_unique<SqlRows>(shared, i == 0));
  }
  return rows;
}

}  // namespace sdb::remote
