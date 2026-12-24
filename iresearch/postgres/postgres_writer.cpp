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

#include "iresearch/postgres/postgres_writer.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

#include <atomic>
#include <cstring>
#include <iresearch/common/message_buffer.hpp>
#include <iresearch/common/types/geometry_crs.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/pg/catalog/oids.hpp>
#include <iresearch/pg/copy_binary.hpp>
#include <iresearch/pg/protocol.hpp>
#include <iresearch/pg/serialize.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/pg/types/tid.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/postgres/postgres_dialect.hpp"
#include "iresearch/postgres/postgres_types.hpp"

namespace sdb::remote {
namespace {

constexpr size_t kInsertBytes = 8000;
constexpr size_t kDeleteBytes = 64 << 10;

const PostgresOwn& OwnOf(const catalog::RemoteObject& object) noexcept {
  return static_cast<const PostgresOwn&>(*object.own);
}

class ZeroBytes final {
 public:
  explicit ZeroBytes(duckdb::ClientContext& context) {
    duckdb::Value value;
    if (context.TryGetCurrentSetting("pg_null_byte_replacement", value) &&
        !value.IsNull()) {
      _replacement = duckdb::StringValue::Get(value);
    }
  }

  void Replace(duckdb::DataChunk& rows) const {
    const auto count = rows.size();
    for (auto& column : rows.data) {
      if (!Has(column, count)) {
        continue;
      }
      if (!_replacement) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
          ERR_MSG("Postgres does not support NULL-bytes in VARCHAR values"),
          ERR_HINT("SET pg_null_byte_replacement = '' removes them, another "
                   "text replaces them."));
      }
      duckdb::Vector own{column.GetType(), count};
      duckdb::VectorOperations::Copy(column, own, count, 0, 0);
      Replace(own, count);
      column.Reference(own);
    }
  }

 private:
  static bool Has(const duckdb::Vector& vector, duckdb::idx_t count) {
    switch (vector.GetType().id()) {
      case duckdb::LogicalTypeId::VARCHAR: {
        const auto* strings =
          duckdb::FlatVector::GetData<duckdb::string_t>(vector);
        const auto& validity = duckdb::FlatVector::Validity(vector);
        for (duckdb::idx_t i = 0; i != count; ++i) {
          if (validity.RowIsValid(i) &&
              std::memchr(strings[i].GetData(), 0, strings[i].GetSize())) {
            return true;
          }
        }
        return false;
      }
      case duckdb::LogicalTypeId::LIST:
        return Has(duckdb::ListVector::GetChild(vector),
                   duckdb::ListVector::GetListSize(vector));
      case duckdb::LogicalTypeId::STRUCT:
        return absl::c_any_of(
          duckdb::StructVector::GetEntries(vector),
          [&](const duckdb::Vector& field) { return Has(field, count); });
      default:
        return false;
    }
  }

  void Replace(duckdb::Vector& vector, duckdb::idx_t count) const {
    switch (vector.GetType().id()) {
      case duckdb::LogicalTypeId::VARCHAR: {
        auto* strings =
          duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vector);
        const auto& validity = duckdb::FlatVector::Validity(vector);
        for (duckdb::idx_t i = 0; i != count; ++i) {
          if (validity.RowIsValid(i)) {
            strings[i] = duckdb::StringVector::AddString(
              vector,
              absl::StrReplaceAll(strings[i].AsView(),
                                  {{std::string_view{"\0", 1}, *_replacement}}));
          }
        }
        return;
      }
      case duckdb::LogicalTypeId::LIST:
        Replace(duckdb::ListVector::GetChildMutable(vector),
                duckdb::ListVector::GetListSize(vector));
        return;
      case duckdb::LogicalTypeId::STRUCT:
        for (auto& field : duckdb::StructVector::GetEntries(vector)) {
          Replace(field, count);
        }
        return;
      default:
        return;
    }
  }

  std::optional<std::string> _replacement;
};

int32_t SridOf(const duckdb::LogicalType& type) {
  if (type.id() != duckdb::LogicalTypeId::GEOMETRY ||
      !duckdb::GeoType::HasCRS(type)) {
    return 0;
  }
  const std::string_view id = duckdb::GeoType::GetCRS(type).GetIdentifier();
  const auto colon = id.find(':');
  int32_t srid = 0;
  return colon != std::string_view::npos &&
             absl::SimpleAtoi(id.substr(colon + 1), &srid)
           ? srid
           : 0;
}

void AddSrid(duckdb::Vector& from, duckdb::Vector& to, duckdb::idx_t count,
             int32_t srid) {
  constexpr uint32_t kHasSrid = 0x20000000;
  constexpr size_t kTypeEnd = 1 + sizeof(uint32_t);
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    from, to, count, [&](duckdb::string_t wkb) {
      const auto size = wkb.GetSize();
      if (size < kTypeEnd) {
        return duckdb::StringVector::CopyBlob(to, wkb);
      }
      const auto* data = wkb.GetData();
      auto ewkb = duckdb::StringVector::EmptyString(to, size + sizeof(srid));
      auto* out = ewkb.GetDataWriteable();
      uint32_t type;
      std::memcpy(&type, data + 1, sizeof(type));
      type |= kHasSrid;
      out[0] = data[0];
      std::memcpy(out + 1, &type, sizeof(type));
      std::memcpy(out + kTypeEnd, &srid, sizeof(srid));
      std::memcpy(out + kTypeEnd + sizeof(srid), data + kTypeEnd,
                  size - kTypeEnd);
      ewkb.Finalize();
      return ewkb;
    });
}

struct SentColumns {
  void Add(const duckdb::LogicalType& type, const PostgresType& remote) {
    binary = binary && !WritesAsText(type, remote);
    types.push_back(type);
    wire.push_back(WireType(remote));
  }

  std::vector<duckdb::LogicalType> types;
  std::vector<irs::pg::RemoteType> wire;
  bool binary = true;
};

class CopyWriter final {
 public:
  CopyWriter(duckdb::ClientContext& context, SentColumns columns)
    : _types{std::move(columns.types)}, _binary{columns.binary} {
    irs::pg::FillContext(context, _context);
    if (!_binary) {
      irs::pg::SetCopyText(_context, '\t', "\\N");
      columns.wire.clear();
    }
    auto sent = _types;
    if (_binary) {
      _srids.reserve(_types.size());
      for (auto& type : sent) {
        if (_srids.emplace_back(SridOf(type)) != 0) {
          type = duckdb::LogicalType::BLOB;
        }
      }
    }
    if (absl::c_all_of(_srids, [](int32_t srid) { return srid == 0; })) {
      _srids.clear();
    } else {
      _sent.Initialize(context, sent);
    }
    const std::vector formats(sent.size(), _binary
                                             ? irs::pg::VarFormat::Binary
                                             : irs::pg::VarFormat::CopyText);
    _serializer = std::make_unique<irs::pg::ChunkSerializer>(
      sent, formats, _context, columns.wire);
  }

  std::string_view Format() const noexcept {
    return _binary ? "BINARY" : "TEXT";
  }

  void Begin() noexcept { _header = _binary; }

  void Write(duckdb::message::Buffer& out, duckdb::DataChunk& rows) {
    irs::pg::RowShape shape{.group_tag = PQ_MSG_COPY_DATA};
    if (_binary) {
      shape.field_count = true;
      shape.first = std::exchange(_header, false) ? irs::pg::kPgCopyHeader
                                                  : std::string_view{};
    } else {
      shape.delimited = true;
      shape.after = _context.copy_newline;
    }
    _serializer->Write(out, _context, Sent(rows), 0, rows.size(), shape);
  }

  bool End(irs::pg::Connection& wire) const {
    if (!_binary) {
      return true;
    }
    char trailer[sizeof(int16_t)];
    absl::big_endian::Store16(trailer,
                              static_cast<uint16_t>(irs::pg::kPgCopyTrailer));
    return wire.PutCopyData({trailer, sizeof(trailer)});
  }

 private:
  const duckdb::DataChunk& Sent(duckdb::DataChunk& rows) {
    if (_srids.empty()) {
      return rows;
    }
    _sent.Reset();
    for (size_t i = 0; i != _srids.size(); ++i) {
      if (_srids[i] != 0) {
        AddSrid(rows.data[i], _sent.data[i], rows.size(), _srids[i]);
      } else {
        _sent.data[i].Reference(rows.data[i]);
      }
    }
    _sent.SetCardinalityUnsafe(rows.size());
    return _sent;
  }

  const std::vector<duckdb::LogicalType> _types;
  const bool _binary;
  bool _header = false;
  irs::pg::SerializationContext _context;
  std::vector<int32_t> _srids;
  duckdb::DataChunk _sent;
  std::unique_ptr<irs::pg::ChunkSerializer> _serializer;
};

struct CopyPlan {
  catalog::RemotePath path;
  std::string before;
  std::string target;
  std::string after;
  SentColumns columns;
};

class CopySink final : public catalog::RemoteSink, public ConnectionUser {
 public:
  CopySink(duckdb::ClientContext& context, PostgresTransaction& transaction,
           CopyPlan plan)
    : _context{context},
      _transaction{transaction},
      _zero_bytes{context},
      _writer{context, std::move(plan.columns)},
      _path{std::move(plan.path)},
      _before{std::move(plan.before)},
      _copy{absl::StrCat("COPY ", plan.target, " FROM STDIN (FORMAT ",
                         _writer.Format(), ")")},
      _after{std::move(plan.after)} {}

  ~CopySink() final {
    absl::MutexLock lock{&_transaction.Mutex()};
    _transaction.Leave(*this);
  }

  void Write(duckdb::DataChunk& rows) final {
    if (rows.size() == 0) {
      return;
    }
    rows.Flatten();
    _zero_bytes.Replace(rows);
    const duckdb::TaskScheduler::BlockingScope blocking;
    absl::MutexLock lock{&_transaction.Mutex()};
    _connection = &_transaction.Use(_context, this);
    if (!_copying) {
      _transaction.Changes(_path);
      if (!_before.empty()) {
        _connection->Run(std::exchange(_before, {}));
      }
      _connection->CopyIn(_copy);
      _writer.Begin();
      _copying = true;
    }
    auto& wire = _connection->Wire();
    _writer.Write(wire.SendBuffer(), rows);
    if (!wire.FlushBacklog()) {
      _connection->Throw(_copy);
    }
  }

  uint64_t Finish() final {
    const duckdb::TaskScheduler::BlockingScope blocking;
    absl::MutexLock lock{&_transaction.Mutex()};
    if (!_connection) {
      return 0;
    }
    _connection = &_transaction.Use(_context, this);
    LetGo();
    _transaction.Leave(*this);
    return _after.empty() ? _rows : _connection->Run(_after).AffectedRows();
  }

  void LetGo() final {
    if (std::exchange(_copying, false)) {
      if (!_writer.End(_connection->Wire())) {
        _connection->Throw(_copy);
      }
      _rows += _connection->EndCopyIn(_copy);
    }
  }

  void Abandon() noexcept final { _copying = false; }

 private:
  duckdb::ClientContext& _context;
  PostgresTransaction& _transaction;
  PostgresConnection* _connection = nullptr;
  const ZeroBytes _zero_bytes;
  CopyWriter _writer;
  const catalog::RemotePath _path;
  std::string _before;
  const std::string _copy;
  const std::string _after;
  uint64_t _rows = 0;
  bool _copying = false;
};

class InsertSink final : public catalog::RemoteSink {
 public:
  InsertSink(duckdb::ClientContext& context, PostgresTransaction& transaction,
             catalog::RemotePath path, std::string target,
             std::string on_conflict,
             const std::vector<duckdb::LogicalType>& types)
    : _context{context},
      _transaction{transaction},
      _zero_bytes{context},
      _path{std::move(path)},
      _head{absl::StrCat("INSERT INTO ", target, " VALUES ")},
      _tail{std::move(on_conflict)} {
    if (types.empty()) {
      return;
    }
    irs::pg::FillContext(context, _serialization);
    irs::pg::SetCopyCsv(_serialization, ',', '\'', '\'', "NULL", "", false);
    const std::vector formats(types.size(),
                              irs::pg::VarFormat::CopyCsvQuoted);
    _serializer = std::make_unique<irs::pg::ChunkSerializer>(types, formats,
                                                             _serialization);
  }

  void Write(duckdb::DataChunk& rows) final {
    if (_serializer) {
      rows.Flatten();
      _zero_bytes.Replace(rows);
      _serializer->Write(
        _values, _serialization, rows, 0, rows.size(),
        {.delimited = true, .before = "(", .after = "),"});
    } else {
      duckdb::message::Writer writer{_values};
      for (duckdb::idx_t i = 0; i != rows.size(); ++i) {
        writer.Write("(DEFAULT),");
      }
      writer.Commit(false);
    }
    if (_values.TotalCommitted() - _sent >= kInsertBytes) {
      Flush();
    }
  }

  uint64_t Finish() final {
    if (_values.TotalCommitted() != _sent) {
      Flush();
    }
    return _rows;
  }

 private:
  void Flush() {
    auto sql = _head;
    sql.reserve(sql.size() + _values.TotalCommitted() - _sent + _tail.size());
    for (const auto piece : _values.Written()) {
      sql.append(reinterpret_cast<const char*>(piece.data()), piece.size());
    }
    sql.pop_back();
    sql.append(_tail);
    _sent = _values.TotalCommitted();
    _values.Clear();
    const duckdb::TaskScheduler::BlockingScope blocking;
    absl::MutexLock lock{&_transaction.Mutex()};
    _transaction.Changes(_path);
    _rows += _transaction.Use(_context, nullptr).Run(sql).AffectedRows();
  }

  duckdb::ClientContext& _context;
  PostgresTransaction& _transaction;
  const ZeroBytes _zero_bytes;
  const catalog::RemotePath _path;
  const std::string _head;
  const std::string _tail;
  irs::pg::SerializationContext _serialization;
  std::unique_ptr<irs::pg::ChunkSerializer> _serializer;
  duckdb::message::Buffer _values{1 << 16, 1 << 24};
  size_t _sent = 0;
  uint64_t _rows = 0;
};

class DeleteSink final : public catalog::RemoteSink {
 public:
  DeleteSink(duckdb::ClientContext& context, PostgresTransaction& transaction,
             const catalog::RemoteObject& object)
    : _context{context},
      _transaction{transaction},
      _path{object.path},
      _from{OwnOf(object).from},
      _parts{object.row_id_columns.size() > 1} {}

  void Write(duckdb::DataChunk& rows) final {
    rows.Flatten();
    const auto* ids = duckdb::FlatVector::GetData<int64_t>(rows.data[0]);
    const auto* parts =
      _parts ? duckdb::FlatVector::GetData<int64_t>(rows.data[1]) : nullptr;
    for (duckdb::idx_t i = 0; i != rows.size(); ++i) {
      char text[irs::pg::kTidBufferSize];
      const std::string_view separator = _ids.empty() ? "" : ",";
      absl::StrAppend(
        &_ids, separator, "\"",
        std::string_view{text, irs::pg::WriteTid(ids[i], text)}, "\"");
      if (parts) {
        absl::StrAppend(&_part_ids, separator, parts[i]);
      }
    }
    if (_ids.size() >= kDeleteBytes) {
      Flush();
    }
  }

  uint64_t Finish() final {
    if (!_ids.empty()) {
      Flush();
    }
    return _rows;
  }

 private:
  void Flush() {
    const auto sql =
      _parts
        ? absl::StrCat("DELETE FROM ", _from, " AS t USING unnest('{", _ids,
                       "}'::tid[], '{", _part_ids,
                       "}'::oid[]) AS u(id, part) WHERE t.ctid = u.id AND "
                       "t.tableoid = u.part")
        : absl::StrCat("DELETE FROM ", _from, " WHERE ctid = ANY('{", _ids,
                       "}'::tid[])");
    _ids.clear();
    _part_ids.clear();
    const duckdb::TaskScheduler::BlockingScope blocking;
    absl::MutexLock lock{&_transaction.Mutex()};
    _transaction.Changes(_path);
    _rows += _transaction.Use(_context, nullptr).Run(sql).AffectedRows();
  }

  duckdb::ClientContext& _context;
  PostgresTransaction& _transaction;
  const catalog::RemotePath _path;
  const std::string _from;
  std::string _ids;
  std::string _part_ids;
  uint64_t _rows = 0;
  const bool _parts;
};

std::string TemporaryName() {
  constinit static std::atomic<uint64_t> gNext{1};
  return absl::StrCat("sdb_rows_",
                      gNext.fetch_add(1, std::memory_order_relaxed));
}

std::string Joined(std::span<const uint32_t> columns,
                   absl::FunctionRef<void(std::string&, size_t)> append) {
  std::string out;
  for (size_t i = 0; i != columns.size(); ++i) {
    absl::StrAppend(&out, i == 0 ? "" : ", ");
    append(out, i);
  }
  return out;
}

std::string TargetOf(const catalog::RemoteObject& object,
                     std::span<const uint32_t> given) {
  const auto& own = OwnOf(object);
  bool whole = given.empty() || given.size() == object.columns.size();
  for (size_t i = 0; whole && i != given.size(); ++i) {
    whole = given[i] == i;
  }
  return whole ? own.from
               : absl::StrCat(own.from, " (",
                              Joined(given,
                                     [&](std::string& out, size_t i) {
                                       out += own.columns[given[i]].name;
                                     }),
                              ")");
}

std::string TemporaryTable(std::string_view name, std::string_view row_ids,
                           const PostgresOwn& own,
                           std::span<const uint32_t> given) {
  return absl::StrCat(
    "CREATE LOCAL TEMPORARY TABLE ", name, " ON COMMIT DROP AS SELECT ",
    row_ids, row_ids.empty() || given.empty() ? "" : ", ",
    Joined(given,
           [&](std::string& out, size_t i) {
             absl::StrAppend(&out, own.columns[given[i]].name, " AS c", i);
           }),
    " FROM ", own.from, " WITH NO DATA");
}

void AddColumns(const catalog::RemoteObject& object,
                std::span<const uint32_t> given, SentColumns& columns) {
  for (const auto column : given) {
    columns.Add(object.columns[column].type, OwnOf(object).types[column]);
  }
}

std::unique_ptr<catalog::RemoteSink> Insert(
  duckdb::ClientContext& context, PostgresTransaction& transaction,
  const catalog::RemoteObject& object, const catalog::WriteRequest& request) {
  std::string on_conflict;
  if (request.on_conflict) {
    AppendOnConflict(kPostgresDialect, on_conflict, object.path.back(),
                     *request.on_conflict);
  }
  const auto given = request.given;
  auto target = TargetOf(object, given);
  SentColumns columns{.binary = transaction.Source().Settings().binary_copy};
  AddColumns(object, given, columns);
  if (given.empty() || transaction.Source().UsesText()) {
    return std::make_unique<InsertSink>(context, transaction, object.path,
                                        std::move(target),
                                        std::move(on_conflict), columns.types);
  }
  if (on_conflict.empty()) {
    return std::make_unique<CopySink>(context, transaction,
                                      CopyPlan{
                                        .path = object.path,
                                        .target = std::move(target),
                                        .columns = std::move(columns),
                                      });
  }
  const auto rows = TemporaryName();
  return std::make_unique<CopySink>(
    context, transaction,
    CopyPlan{
      .path = object.path,
      .before = TemporaryTable(rows, {}, OwnOf(object), given),
      .target = rows,
      .after = absl::StrCat("INSERT INTO ", target, " SELECT ",
                            Joined(given,
                                   [](std::string& out, size_t i) {
                                     absl::StrAppend(&out, "c", i);
                                   }),
                            " FROM ", rows, on_conflict),
      .columns = std::move(columns),
    });
}

std::unique_ptr<catalog::RemoteSink> Update(
  duckdb::ClientContext& context, PostgresTransaction& transaction,
  const catalog::RemoteObject& object, const catalog::WriteRequest& request) {
  const auto& own = OwnOf(object);
  const auto given = request.given;
  const bool parts = object.row_id_columns.size() > 1;
  SentColumns columns{.binary = transaction.Source().Settings().binary_copy &&
                                !transaction.Source().UsesText()};
  columns.Add(irs::pg::TID(), {.oid = irs::pg::kTid});
  if (parts) {
    columns.Add(irs::pg::OID(), {.oid = irs::pg::kOid});
  }
  AddColumns(object, given, columns);
  const auto rows = TemporaryName();
  return std::make_unique<CopySink>(
    context, transaction,
    CopyPlan{
      .path = object.path,
      .before = TemporaryTable(
        rows, parts ? "ctid AS id, tableoid AS part" : "ctid AS id", own,
        given),
      .target = rows,
      .after = absl::StrCat(
        "UPDATE ", own.from, " AS t SET ",
        Joined(given,
               [&](std::string& out, size_t i) {
                 absl::StrAppend(&out, own.columns[given[i]].name, " = u.c", i);
               }),
        given.empty() || request.defaults.empty() ? "" : ", ",
        Joined(request.defaults,
               [&](std::string& out, size_t i) {
                 absl::StrAppend(&out, own.columns[request.defaults[i]].name,
                                 " = DEFAULT");
               }),
        " FROM ", rows, " AS u WHERE t.ctid = u.id",
        parts ? " AND t.tableoid = u.part" : ""),
      .columns = std::move(columns),
    });
}

}  // namespace

std::unique_ptr<catalog::RemoteSink> WriteRows(
  duckdb::ClientContext& context, PostgresTransaction& transaction,
  const catalog::RemoteObject& object, const catalog::WriteRequest& request) {
  switch (request.kind) {
    case catalog::WriteKind::Insert:
      return Insert(context, transaction, object, request);
    case catalog::WriteKind::Update:
      return Update(context, transaction, object, request);
    case catalog::WriteKind::Delete:
      return std::make_unique<DeleteSink>(context, transaction, object);
  }
}

}  // namespace sdb::remote
