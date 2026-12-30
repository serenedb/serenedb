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

#include "server/remote/clickhouse/writer.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/memory_tag.hpp"
#include "iresearch/io/buffer/pool_reservation.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/remote/cloud/aws/sigv4.hpp"

namespace sdb::remote {
namespace {

constexpr uint64_t kRequestBytes = 64 << 20;

const ClickHouseOwn& OwnOf(const catalog::RemoteObject& object) noexcept {
  return static_cast<const ClickHouseOwn&>(*object.own);
}

std::vector<duckdb::LogicalType> SentTypes(const catalog::RemoteObject& object,
                                           std::span<const uint32_t> columns) {
  std::vector<duckdb::LogicalType> types;
  types.reserve(columns.size());
  for (const auto column : columns) {
    types.push_back(ClickHouseSendType(object.columns[column].type));
  }
  return types;
}

std::vector<duckdb::Identifier> NamesOf(const catalog::RemoteObject& object,
                                        std::span<const uint32_t> columns) {
  std::vector<duckdb::Identifier> names;
  names.reserve(columns.size());
  for (const auto column : columns) {
    names.emplace_back(object.columns[column].name);
  }
  return names;
}

class Insert final : public catalog::RemoteSink {
 public:
  Insert(catalog::RemoteSession& session, const ClickHouseChannel& channel,
         const catalog::RemoteObject& object, std::span<const uint32_t> columns)
    : _session{session},
      _channel{channel},
      _object{object},
      _writer{_channel.context, SentTypes(object, columns),
              NamesOf(object, columns), _channel.settings.compression} {
    const auto& own = OwnOf(object);
    _checked.reserve(columns.size());
    std::string names;
    for (const auto column : columns) {
      absl::StrAppend(&names, names.empty() ? "" : ", ",
                      own.columns[column].name);
      const auto* type = own.TypeOf(column);
      _checked.push_back(type && HasTime(*type) ? type : nullptr);
    }
    _sql = absl::StrCat("INSERT INTO ", own.from, columns.empty() ? "" : " (",
                        names, columns.empty() ? "" : ")", " FORMAT ",
                        columns.empty() ? "JSONEachRow" : "ArrowStream");
    irs::aws::AppendUriEncoded(_params, _sql, true);
    if (!columns.empty()) {
      _sent.Initialize(_channel.context, SentTypes(object, columns));
    }
  }

  void Write(duckdb::DataChunk& in) final {
    const auto count = in.size();
    if (count == 0) {
      return;
    }
    _rows += count;
    if (_checked.empty()) {
      for (duckdb::idx_t row = 0; row != count; ++row) {
        absl::StrAppend(&_empty_rows, "{}");
      }
    } else {
      _sent.Reset();
      ClickHouseConvert(_channel.context, in, _sent, count, {});
      for (size_t i = 0; i != _checked.size(); ++i) {
        if (_checked[i]) {
          _sent.data[i].Flatten();
          CheckClickHouseRange(*_checked[i], _sent.data[i], count);
        }
      }
      _writer.Append(_sent);
    }
    if (_writer.Size() + _empty_rows.size() >= kRequestBytes) {
      Send();
    }
  }

  uint64_t Finish() final {
    Send();
    return _rows;
  }

 private:
  void Send() {
    if (_writer.Empty() && _empty_rows.empty()) {
      return;
    }
    absl::Cleanup failed = [&] {
      catalog::RemoteChanged(_session, _object.path);
    };
    ClickHouseExecute(
      _channel, {
                  .op = "inserting",
                  .sql = _sql,
                  .params = _params,
                  .body = _empty_rows.empty()
                            ? _writer.Body()
                            : std::vector<std::span<const char>>{_empty_rows},
                  .writes = true,
                });
    std::move(failed).Cancel();
    _writer.Clear();
    _empty_rows.clear();
  }

  catalog::RemoteSession& _session;
  const ClickHouseChannel _channel;
  const catalog::RemoteObject& _object;
  std::string _sql;
  std::string _params = "&query=";
  std::vector<const ClickHouseType*> _checked;
  duckdb::DataChunk _sent;
  ClickHouseArrowWriter _writer;
  std::string _empty_rows;
  uint64_t _rows = 0;
};

class Mutation final : public catalog::RemoteSink {
 public:
  Mutation(catalog::RemoteSession& session, const ClickHouseChannel& channel,
           const catalog::RemoteObject& object,
           const catalog::WriteRequest& request)
    : _session{session},
      _channel{channel},
      _object{object},
      _given{request.given.begin(), request.given.end()},
      _defaults{request.defaults.begin(), request.defaults.end()},
      _values(request.given.size()),
      _verb{request.kind == catalog::WriteKind::Update ? "update" : "delete"} {}

  void Write(duckdb::DataChunk& in) final {
    const auto count = in.size();
    auto bytes = _literal_memory.Size();
    for (size_t i = 0; i != _given.size(); ++i) {
      irs::containers::ReserveMore(_values[i], count);
      for (duckdb::idx_t row = 0; row != count; ++row) {
        const auto& literal = _values[i].emplace_back(
          ClickHouseLiteral(in.data[i + 1].GetValue(row)));
        if (literal.capacity() > std::string{}.capacity()) {
          bytes += literal.capacity() + 1;
        }
      }
    }
    _literal_memory.Resize(bytes);
    duckdb::UnifiedVectorFormat format;
    in.data.front().ToUnifiedFormat(format);
    const auto* ids = duckdb::UnifiedVectorFormat::GetData<int64_t>(format);
    irs::containers::ReserveMore(_ids, count);
    for (duckdb::idx_t row = 0; row != count; ++row) {
      _ids.push_back(ids[format.sel->get_index(row)]);
    }
  }

  uint64_t Finish() final {
    if (_ids.empty()) {
      return 0;
    }
    absl::Cleanup failed = [&] {
      catalog::RemoteChanged(_session, _object.path);
    };
    const auto& own = OwnOf(_object);
    const auto rows = DistinctRows();
    const std::string_view key = own.columns[own.row_id].name;
    const auto ids = absl::StrJoin(
      rows, ",",
      [&](std::string* out, size_t row) { absl::StrAppend(out, _ids[row]); });
    CheckKeys(key, ids, rows.size());
    auto sql = absl::StrCat("ALTER TABLE ", own.from,
                            HasValues() ? " UPDATE " : " DELETE");
    std::string_view separator;
    for (size_t i = 0; i != _given.size(); ++i) {
      const std::string_view column = own.columns[_given[i]].name;
      absl::StrAppend(&sql, separator, column, " = multiIf(");
      for (const auto row : rows) {
        absl::StrAppend(&sql, key, " = ", _ids[row], ", ", _values[i][row],
                        ", ");
      }
      absl::StrAppend(&sql, column, ")");
      separator = ", ";
    }
    for (const auto position : _defaults) {
      const std::string_view column = own.columns[position].name;
      const std::string_view value = _object.columns[position].default_text;
      absl::StrAppend(&sql, separator, column, " = ",
                      value.empty() ? "defaultValueOfArgumentType(" : value,
                      value.empty() ? column : "", value.empty() ? ")" : "");
      separator = ", ";
    }
    absl::StrAppend(&sql, " WHERE ", key, " IN (", ids,
                    ") SETTINGS mutations_sync = 1");
    ClickHouseExecute(_channel, {
                                  .op = HasValues() ? "updating" : "deleting",
                                  .sql = sql,
                                  .writes = true,
                                });
    std::move(failed).Cancel();
    return _ids.size();
  }

 private:
  bool HasValues() const noexcept {
    return !_given.empty() || !_defaults.empty();
  }

  [[noreturn]] void ThrowShared(std::string_view detail) const {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CARDINALITY_VIOLATION),
      ERR_MSG("cannot ", _verb, " rows of \"", absl::StrJoin(_object.path, "."),
              "\" on server \"", _channel.server.header.name, "\""),
      ERR_DETAIL(detail));
  }

  irs::TrackedVector<size_t> DistinctRows() const {
    irs::TrackedFlatHashMap<int64_t, size_t> first;
    first.reserve(_ids.size());
    irs::TrackedVector<size_t> rows;
    rows.reserve(_ids.size());
    for (size_t row = 0; row != _ids.size(); ++row) {
      const auto [it, inserted] = first.try_emplace(_ids[row], row);
      if (inserted) {
        rows.push_back(row);
        continue;
      }
      for (const auto& values : _values) {
        if (values[row] != values[it->second]) {
          ThrowShared(absl::StrCat("The rows with the key ", _ids[row],
                                   " would get different values."));
        }
      }
    }
    return rows;
  }

  void CheckKeys(std::string_view key, std::string_view ids,
                 size_t expected) const {
    const auto& own = OwnOf(_object);
    uint64_t found = 0;
    std::string select = "SELECT count()";
    for (const auto column : _given) {
      absl::StrAppend(&select, ", any(",
                      ClickHouseTypeCheck(own, _object, column), ")");
    }
    ReadClickHouse(
      _channel, "counting rows",
      absl::StrCat(select, " FROM ", own.from, " WHERE ", key, " IN (", ids,
                   ")"),
      [&](duckdb::DataChunk& chunk) {
        found = duckdb::FlatVector::GetData<uint64_t>(chunk.data.front())[0];
      },
      &_object);
    if (found > expected) {
      ThrowShared(absl::StrCat("Several rows share a value of the key ", key,
                               ", so it does not identify a row."));
    }
  }

  catalog::RemoteSession& _session;
  const ClickHouseChannel _channel;
  const catalog::RemoteObject& _object;
  std::vector<uint32_t> _given;
  std::vector<uint32_t> _defaults;
  irs::TrackedVector<int64_t> _ids;
  duckdb::BufferPoolReservation _literal_memory{
    duckdb::Allocator::DefaultAllocator().Budget(),
    duckdb::MemoryTag::ALLOCATOR};
  irs::TrackedVector<irs::TrackedVector<std::string>> _values;
  std::string_view _verb;
};

}  // namespace

std::unique_ptr<catalog::RemoteSink> ClickHouseWrite(
  catalog::RemoteSession& session, const ClickHouseChannel& channel,
  const catalog::RemoteObject& object, const catalog::WriteRequest& request) {
  if (request.kind == catalog::WriteKind::Insert) {
    return std::make_unique<Insert>(session, channel, object, request.given);
  }
  return std::make_unique<Mutation>(session, channel, object, request);
}

}  // namespace sdb::remote
