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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

#include <atomic>
#include <cstring>
#include <iresearch/common/message_buffer.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector/vector_iterator.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/pg/catalog/oids.hpp>
#include <iresearch/pg/copy_binary.hpp>
#include <iresearch/pg/protocol.hpp>
#include <iresearch/pg/serialize.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/pg/types/tid.hpp>
#include <iresearch/utils/down_cast.hpp>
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
  explicit ZeroBytes(const duckdb::ClientContext& context) {
    const auto& value =
      duckdb::Settings::Find(context,
                             duckdb::PgNullByteReplacementSetting::SettingIndex)
        .value;
    if (!value.IsNull()) {
      _replacement = duckdb::StringValue::Get(value);
    }
  }

  void Replace(duckdb::DataChunk& rows) const {
    const auto count = rows.size();
    for (auto& column : rows.data) {
      if (!Has(column)) {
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
  static bool Has(const duckdb::Vector& vector) {
    switch (vector.GetType().id()) {
      case duckdb::LogicalTypeId::VARCHAR:
        for (const auto& text : vector.ValidValues<duckdb::string_t>()) {
          if (text.GetValue().AsView().contains('\0')) {
            return true;
          }
        }
        return false;
      case duckdb::LogicalTypeId::LIST:
        return Has(duckdb::ListVector::GetChild(vector));
      case duckdb::LogicalTypeId::STRUCT:
        return absl::c_any_of(duckdb::StructVector::GetEntries(vector), Has);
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
              vector, absl::StrReplaceAll(
                        strings[i].AsView(),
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
    vectors.push_back(remote.read == PostgresType::Read::Vector);
    types.push_back(type);
    wire.push_back(WireType(remote));
  }

  std::vector<duckdb::LogicalType> types;
  std::vector<irs::pg::RemoteType> wire;
  std::vector<bool> vectors;
  bool binary = true;
};

class SentRows final {
 public:
  SentRows(duckdb::ClientContext& context, const SentColumns& columns)
    : _types{columns.types} {
    bool same = true;
    _srids.reserve(_types.size());
    for (size_t i = 0; i != _types.size(); ++i) {
      const auto srid =
        _srids.emplace_back(columns.binary ? SridOf(columns.types[i]) : 0);
      if (srid != 0) {
        _types[i] = duckdb::LogicalType::BLOB;
      } else if (columns.vectors[i]) {
        _types[i] = duckdb::LogicalType::VARCHAR;
      }
      same = same && _types[i] == columns.types[i];
    }
    if (!same) {
      _rows.Initialize(context, _types);
    }
  }

  const std::vector<duckdb::LogicalType>& Types() const noexcept {
    return _types;
  }

  const duckdb::DataChunk& Of(duckdb::DataChunk& rows) {
    if (_rows.ColumnCount() == 0) {
      return rows;
    }
    _rows.Reset();
    for (size_t i = 0; i != _types.size(); ++i) {
      auto& from = rows.data[i];
      auto& to = _rows.data[i];
      if (_srids[i] != 0) {
        AddSrid(from, to, rows.size(), _srids[i]);
      } else if (from.GetType() != _types[i]) {
        duckdb::VectorOperations::DefaultCast(from, to, rows.size());
      } else {
        to.Reference(from);
      }
    }
    _rows.SetCardinalityUnsafe(rows.size());
    return _rows;
  }

 private:
  std::vector<duckdb::LogicalType> _types;
  std::vector<int32_t> _srids;
  duckdb::DataChunk _rows;
};

class CopyWriter final {
 public:
  CopyWriter(duckdb::ClientContext& context, SentColumns columns)
    : _rows{context, columns},
      _binary{columns.binary},
      _context{RemoteText(&context)} {
    if (!_binary) {
      irs::pg::SetCopyText(_context, '\t', "\\N");
      columns.wire.clear();
    }
    const auto& types = _rows.Types();
    const std::vector formats(types.size(), _binary
                                              ? irs::pg::VarFormat::Binary
                                              : irs::pg::VarFormat::CopyText);
    _serializer = std::make_unique<irs::pg::ChunkSerializer>(
      types, formats, _context, columns.wire);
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
    _serializer->Write(out, _context, _rows.Of(rows), 0, rows.size(), shape);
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
  SentRows _rows;
  const bool _binary;
  bool _header = false;
  irs::pg::SerializationContext _context;
  std::unique_ptr<irs::pg::ChunkSerializer> _serializer;
};

struct CopyPlan {
  const catalog::RemoteObject& object;
  std::span<const uint32_t> given;
  std::string before;
  std::string target;
  std::string after;
  SentColumns columns;
};

std::string Joined(std::span<const uint32_t> columns,
                   absl::FunctionRef<void(std::string&, size_t)> append) {
  std::string out;
  for (size_t i = 0; i != columns.size(); ++i) {
    absl::StrAppend(&out, i == 0 ? "" : ", ");
    append(out, i);
  }
  return out;
}

std::string NamesOf(const catalog::RemoteObject& object,
                    std::span<const uint32_t> columns) {
  return Joined(columns, [&](std::string& out, size_t i) {
    out += OwnOf(object).columns[columns[i]].name;
  });
}

auto ForgetUnlessWritten(duckdb::ClientContext& context,
                         PostgresTransaction& transaction,
                         const catalog::RemoteObject& object) {
  return absl::Cleanup{
    [&] { catalog::ForgetRemote(context, transaction.Source(), object); }};
}

class CopySink final : public catalog::RemoteSink, public ConnectionUser {
 public:
  CopySink(duckdb::ClientContext& context, PostgresTransaction& transaction,
           CopyPlan plan)
    : _context{context},
      _transaction{transaction},
      _zero_bytes{context},
      _writer{context, std::move(plan.columns)},
      _object{plan.object},
      _given{plan.given.begin(), plan.given.end()},
      _select{absl::StrCat("SELECT ", NamesOf(_object, _given), " FROM ",
                           OwnOf(_object).from)},
      _before{std::move(plan.before)},
      _copy{absl::StrCat("COPY ", plan.target, " FROM STDIN (FORMAT ",
                         _writer.Format(), ")")},
      _after{std::move(plan.after)} {}

  ~CopySink() final {
    if (_connection) {
      absl::MutexLock lock{&_transaction.Mutex()};
      _transaction.Leave(*this);
    }
  }

  void Write(duckdb::DataChunk& rows) final {
    if (rows.size() == 0) {
      return;
    }
    _zero_bytes.Replace(rows);
    const duckdb::TaskScheduler::BlockingScope blocking;
    auto failed = ForgetUnlessWritten(_context, _transaction, _object);
    absl::MutexLock lock{&_transaction.Mutex()};
    _connection = &_transaction.Use(_context, this);
    if (!_copying) {
      _transaction.Changes(_object.path);
      if (!_before.empty()) {
        _connection->Run(std::exchange(_before, {}));
      }
      const auto described = _connection->CopyIn(_copy, _select);
      for (size_t i = 0; i != _given.size(); ++i) {
        CheckColumn(_object, _given[i], described.GetField(i));
      }
      _writer.Begin();
      _copying = true;
    }
    auto& wire = _connection->Wire();
    _writer.Write(wire.SendBuffer(), rows);
    if (!wire.FlushBacklog()) {
      _connection->Throw(_copy);
    }
    std::move(failed).Cancel();
  }

  uint64_t Finish() final {
    const duckdb::TaskScheduler::BlockingScope blocking;
    auto failed = ForgetUnlessWritten(_context, _transaction, _object);
    absl::MutexLock lock{&_transaction.Mutex()};
    if (_connection) {
      _transaction.Leave(*this);
      LetGo();
    }
    if (_rows != 0 && !_after.empty()) {
      _rows = _transaction.Use(_context, nullptr).Run(_after).AffectedRows();
    }
    std::move(failed).Cancel();
    return _rows;
  }

  void LetGo() final {
    auto& connection = *std::exchange(_connection, nullptr);
    if (std::exchange(_copying, false)) {
      if (!_writer.End(connection.Wire())) {
        connection.Throw(_copy);
      }
      _rows += connection.EndCopyIn(_copy);
    }
  }

  void Abandon() noexcept final {
    _connection = nullptr;
    _copying = false;
  }

 private:
  duckdb::ClientContext& _context;
  PostgresTransaction& _transaction;
  PostgresConnection* _connection = nullptr;
  const ZeroBytes _zero_bytes;
  CopyWriter _writer;
  const catalog::RemoteObject& _object;
  const std::vector<uint32_t> _given;
  const std::string _select;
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
             std::string on_conflict, const SentColumns& columns)
    : _context{context},
      _transaction{transaction},
      _zero_bytes{context},
      _path{std::move(path)},
      _head{absl::StrCat("INSERT INTO ", target, " VALUES ")},
      _tail{std::move(on_conflict)},
      _sent_rows{context, columns},
      _serialization{RemoteText(&context)} {
    const auto& types = _sent_rows.Types();
    if (types.empty()) {
      return;
    }
    irs::pg::SetCopyCsv(_serialization, ',', '\'', '\'', "NULL", "", false);
    const std::vector formats(types.size(), irs::pg::VarFormat::CopyCsvQuoted);
    _serializer = std::make_unique<irs::pg::ChunkSerializer>(types, formats,
                                                             _serialization);
  }

  void Write(duckdb::DataChunk& rows) final {
    if (_serializer) {
      _zero_bytes.Replace(rows);
      _serializer->Write(_values, _serialization, _sent_rows.Of(rows), 0,
                         rows.size(),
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
    _rows += _transaction.Change(_context, _path, sql);
  }

  duckdb::ClientContext& _context;
  PostgresTransaction& _transaction;
  const ZeroBytes _zero_bytes;
  const catalog::RemotePath _path;
  const std::string _head;
  const std::string _tail;
  SentRows _sent_rows;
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
      absl::StrAppend(&_ids, separator, "\"",
                      std::string_view{text, irs::pg::WriteTid(ids[i], text)},
                      "\"");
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
      _parts ? absl::StrCat(
                 "WITH u AS (SELECT * FROM unnest('{", _ids, "}'::tid[], '{",
                 _part_ids, "}'::oid[]) AS u(id, part)) DELETE FROM ", _from,
                 " AS t USING u WHERE t.ctid = ANY(ARRAY(SELECT id FROM "
                 "u)) AND t.ctid = u.id AND t.tableoid = u.part")
             : absl::StrCat("DELETE FROM ", _from,
                            " WHERE ctid = ANY(ARRAY(SELECT unnest('{", _ids,
                            "}'::tid[])))");
    _ids.clear();
    _part_ids.clear();
    _rows += _transaction.Change(_context, _path, sql);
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

std::string TargetOf(const catalog::RemoteObject& object,
                     std::span<const uint32_t> given) {
  const auto& from = OwnOf(object).from;
  return given.empty() ? from
                       : absl::StrCat(from, " (", NamesOf(object, given), ")");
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

std::string LastOfEachKey(std::string_view rows,
                          const catalog::RemoteObject& object,
                          std::span<const uint32_t> given,
                          const duckdb::OnConflictInfo& conflict) {
  if (conflict.action_type != duckdb::OnConflictAction::UPDATE) {
    return std::string{rows};
  }
  std::string key;
  std::string nulls;
  for (const auto& part : conflict.target) {
    if (part->GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
      return std::string{rows};
    }
    const auto& name = irs::utils::downCast<duckdb::ColumnRefExpression>(*part)
                         .ColumnNames()
                         .back();
    const auto it = absl::c_find_if(given, [&](uint32_t column) {
      return name == object.columns[column].name;
    });
    if (it == given.end()) {
      return std::string{rows};
    }
    const auto column = absl::StrCat("c", it - given.begin());
    absl::StrAppend(&key, key.empty() ? "" : ", ", column);
    if (!object.columns[*it].not_null) {
      absl::StrAppend(&nulls, nulls.empty() ? "" : " OR ", column, " IS NULL");
    }
  }
  if (!nulls.empty()) {
    absl::StrAppend(&key, ", CASE WHEN ", nulls, " THEN ctid END");
  }
  return absl::StrCat("(SELECT DISTINCT ON (", key, ") * FROM ", rows,
                      " ORDER BY ", key, ", ctid DESC) AS u");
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
  const bool copies = object.kind != catalog::RemoteKind::View &&
                      !given.empty() && !transaction.Source().UsesText();
  if (!copies) {
    columns.binary = false;
    return std::make_unique<InsertSink>(context, transaction, object.path,
                                        std::move(target),
                                        std::move(on_conflict), columns);
  }
  if (on_conflict.empty()) {
    return std::make_unique<CopySink>(context, transaction,
                                      CopyPlan{
                                        .object = object,
                                        .given = given,
                                        .target = std::move(target),
                                        .columns = std::move(columns),
                                      });
  }
  const auto rows = TemporaryName();
  return std::make_unique<CopySink>(
    context, transaction,
    CopyPlan{
      .object = object,
      .given = given,
      .before = TemporaryTable(rows, {}, OwnOf(object), given),
      .target = rows,
      .after = absl::StrCat(
        "INSERT INTO ", target, " SELECT ",
        Joined(given, [](std::string& out,
                         size_t i) { absl::StrAppend(&out, "c", i); }),
        " FROM ", LastOfEachKey(rows, object, given, *request.on_conflict),
        on_conflict),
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
      .object = object,
      .given = given,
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
