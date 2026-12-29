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

#include "iresearch/postgres/postgres_reader.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <exception>
#include <iresearch/common/constants.hpp>
#include <iresearch/common/message_buffer.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/pg/binary_copy_decoder.hpp>
#include <iresearch/pg/copy_batch_builder.hpp>
#include <iresearch/pg/copy_binary.hpp>
#include <iresearch/pg/deserialize.hpp>
#include <iresearch/pg/input_error.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/tracked.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/postgres/postgres_types.hpp"

namespace sdb::remote {
namespace {

constexpr size_t kBatchBytes = 256 << 10;
constexpr size_t kPooledChunks = 4;

bool IsPadded(const PostgresType& type) {
  return type.read == PostgresType::Read::Trimmed ||
         absl::c_any_of(type.children, IsPadded);
}

void TrimPadding(duckdb::Vector& vector, const PostgresType& type,
                 duckdb::idx_t begin, duckdb::idx_t end) {
  switch (vector.GetType().id()) {
    case duckdb::LogicalTypeId::VARCHAR: {
      if (type.read != PostgresType::Read::Trimmed) {
        return;
      }
      auto* strings =
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vector);
      const auto& validity = duckdb::FlatVector::Validity(vector);
      for (auto i = begin; i != end; ++i) {
        if (!validity.RowIsValid(i)) {
          continue;
        }
        const auto text = strings[i].AsView();
        const auto size = text.find_last_not_of(' ') + 1;
        if (size != text.size()) {
          strings[i] = duckdb::string_t{text.substr(0, size)};
        }
      }
      return;
    }
    case duckdb::LogicalTypeId::LIST: {
      const auto& validity = duckdb::FlatVector::Validity(vector);
      while (begin != end && !validity.RowIsValid(begin)) {
        ++begin;
      }
      if (begin != end) {
        const auto* lists =
          duckdb::FlatVector::GetData<duckdb::list_entry_t>(vector);
        TrimPadding(duckdb::ListVector::GetChildMutable(vector),
                    type.children.front(), lists[begin].offset,
                    duckdb::ListVector::GetListSize(vector));
      }
      return;
    }
    case duckdb::LogicalTypeId::STRUCT: {
      auto& fields = duckdb::StructVector::GetEntries(vector);
      for (size_t i = 0; i != fields.size(); ++i) {
        if (IsPadded(type.children[i])) {
          TrimPadding(fields[i], type.children[i], begin, end);
        }
      }
      return;
    }
    default:
      return;
  }
}

struct ReadColumns {
  void Add(duckdb::LogicalType type, const PostgresType* remote) {
    if (remote && IsPadded(*remote)) {
      padded.push_back({.column = types.size(), .type = remote});
    }
    types.push_back(std::move(type));
  }

  void Trim(duckdb::DataChunk& rows, size_t first, duckdb::idx_t begin,
            duckdb::idx_t end) const {
    for (const auto& [column, type] : padded) {
      TrimPadding(rows.data[first + column], *type, begin, end);
    }
  }

  struct Padded {
    size_t column;
    const PostgresType* type;
  };

  std::vector<duckdb::LogicalType> types;
  std::vector<Padded> padded;
};

const PostgresOwn& OwnOf(const catalog::RemoteObject& object) noexcept {
  return static_cast<const PostgresOwn&>(*object.own);
}

ReadColumns ColumnsOf(const SqlRead& read) {
  ReadColumns columns;
  columns.types.reserve(read.columns.size());
  if (read.object.columns.empty()) {
    return columns;
  }
  const auto& own = OwnOf(read.object);
  for (const auto column : read.columns) {
    if (!duckdb::IsVirtualColumn(column)) {
      columns.Add(read.object.columns[column].type, &own.types[column]);
    } else {
      columns.Add(
        column == duckdb::COLUMN_IDENTIFIER_EMPTY ? duckdb::LogicalType::BOOLEAN
        : column == duckdb::COLUMN_IDENTIFIER_TABLE_OID ? irs::pg::OID()
                                                        : irs::pg::TID(),
        nullptr);
    }
  }
  return columns;
}

std::vector<duckdb::column_t> Positions(size_t count) {
  std::vector<duckdb::column_t> positions(count);
  absl::c_iota(positions, duckdb::column_t{0});
  return positions;
}

void CheckColumns(const SqlRead& read, const irs::pg::Result& result) {
  if (result.Columns() != read.columns.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("the columns of the statement have changed"),
                    ERR_HINT("Run it again."));
  }
  for (size_t i = 0; i != read.columns.size(); ++i) {
    CheckColumn(read.object, read.columns[i], result.GetField(i));
  }
}

class CopyCursor final : public SqlCursor {
 public:
  CopyCursor(PostgresConnection& connection, const SqlRead& read)
    : _connection{connection},
      _read{read},
      _columns{ColumnsOf(read)},
      _decoder{read.context, _columns.types, Positions(_columns.types.size())},
      _chunks{kPooledChunks} {
    _decoder.Context().numeric_nan_as_null =
      duckdb::Settings::Get<duckdb::PgNumericNanAsNullSetting>(read.context);
    const auto& wire = connection.Wire();
    if (wire.Parameter("client_encoding") == "UTF8" &&
        wire.Parameter("server_encoding") != "SQL_ASCII") {
      _decoder.TrustText();
    }
  }

  ~CopyCursor() final { Detach(); }

  void Start(std::string_view sql) final {
    Detach();
    _decoder.Stop();
    _batch.reset();
    _retained = {};
    _header.clear();
    _extension = 0;
    _ended = false;
    _builder.emplace(irs::pg::CopyBatchFormat::Binary, kBatchBytes);
    _builder->ExpectFields(_columns.types.size());
    _sql = absl::StrCat("COPY (", sql, ") TO STDOUT (FORMAT \"binary\")");
    const auto described = _connection.CopyOut(_sql, sql);
    CheckColumns(_read, described);
    auto& wire = _connection.Wire();
    wire.UsePool(&_chunks);
    wire.RetainConsumed(&_retained);
    _attached = true;
  }

  bool Next(duckdb::DataChunk& out) final {
    duckdb::idx_t rows = 0;
    while (rows != STANDARD_VECTOR_SIZE) {
      if (!_decoder.Active() || _decoder.Exhausted()) {
        if (_decoder.Active()) {
          _decoder.Stop();
          _batch.reset();
          _chunks.Give(std::move(_retained));
        }
        if (!NextBatch(STANDARD_VECTOR_SIZE - rows)) {
          break;
        }
        _decoder.Start(*_batch);
      }
      const auto begin = rows;
      rows = _decoder.Parse(out, rows);
      out.SetChildCardinality(rows);
      if (_decoder.Failed()) {
        std::rethrow_exception(_decoder.Error().error);
      }
      _columns.Trim(out, 0, begin, rows);
    }
    return rows != 0;
  }

 private:
  void Detach() noexcept {
    if (std::exchange(_attached, false)) {
      auto& wire = _connection.Wire();
      wire.RetainConsumed(nullptr);
      wire.UsePool(nullptr);
    }
  }

  std::string_view SkipHeader(std::string_view piece) {
    constexpr auto kSize = irs::pg::kPgCopyHeader.size();
    if (_header.size() < kSize) {
      const auto take = std::min(piece.size(), kSize - _header.size());
      _header.append(piece.substr(0, take));
      piece.remove_prefix(take);
      if (_header.size() < kSize) {
        return {};
      }
      _extension = irs::pg::BinaryCopyHeaderExtension(_header);
    }
    const auto skip = std::min(piece.size(), _extension);
    _extension -= skip;
    return piece.substr(skip);
  }

  bool SkippedHeader() const noexcept {
    return _header.size() == irs::pg::kPgCopyHeader.size() && _extension == 0;
  }

  bool NextBatch(duckdb::idx_t rows_left) {
    auto& wire = _connection.Wire();
    while (!_ended && !_builder->Ready()) {
      if (SkippedHeader() && wire.TakeCopyRows([&](std::string_view row) {
            _builder->Feed(row, true);
            return !_builder->Ready();
          }) != 0) {
        continue;
      }
      std::string_view piece;
      auto status = wire.NextCopyPiece(piece, irs::pg::kNoWait);
      if (status == irs::pg::CopyStatus::Pending) {
        if (_builder->HasRows()) {
          break;
        }
        const duckdb::TaskScheduler::BlockingScope blocking;
        status = wire.NextCopyPiece(piece, irs::pg::kForever, rows_left);
      }
      if (status == irs::pg::CopyStatus::Data) {
        _builder->Feed(SkipHeader(piece), true);
        continue;
      }
      if (status != irs::pg::CopyStatus::Done) {
        _connection.Throw(_sql);
      }
      if (!SkippedHeader()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                        ERR_MSG("server \"", _connection.Server().header.name,
                                "\" sent an incomplete binary COPY header"));
      }
      _builder->Finish();
      _ended = true;
      Detach();
    }
    _batch = _builder->Take();
    return static_cast<bool>(_batch);
  }

  PostgresConnection& _connection;
  const SqlRead& _read;
  const ReadColumns _columns;
  irs::pg::BinaryCopyDecoder _decoder;
  std::optional<irs::pg::CopyBatchBuilder> _builder;
  std::unique_ptr<irs::pg::CopyBatch> _batch;
  duckdb::message::ChunkPool _chunks;
  duckdb::message::Chain _retained;
  std::string _sql;
  std::string _header;
  size_t _extension = 0;
  bool _attached = false;
  bool _ended = false;
};

class SharedCursor final : public SqlCursor, public ConnectionUser {
 public:
  SharedCursor(PostgresTransaction& transaction, const SqlRead& read) noexcept
    : _transaction{transaction}, _read{read} {}

  ~SharedCursor() final {
    absl::MutexLock lock{&_transaction.Mutex()};
    _transaction.Leave(*this);
    _copy.reset();
  }

  void Start(std::string_view sql) final {
    const duckdb::TaskScheduler::BlockingScope blocking;
    absl::MutexLock lock{&_transaction.Mutex()};
    auto& connection = _transaction.Use(_read.context, this);
    _rest.reset();
    if (!_copy) {
      _copy.emplace(connection, _read);
    }
    _copy->Start(sql);
  }

  bool Next(duckdb::DataChunk& out) final {
    {
      absl::MutexLock lock{&_transaction.Mutex()};
      if (!_rest) {
        if (_copy && _copy->Next(out)) {
          return true;
        }
        _transaction.Leave(*this);
        return false;
      }
    }
    return _rest->Scan(_scan, out);
  }

  void LetGo() final {
    const auto types = TypesOf(_read);
    _rest =
      std::make_unique<duckdb::ColumnDataCollection>(_read.context, types);
    duckdb::DataChunk rows;
    rows.Initialize(_read.context, types);
    duckdb::ColumnDataAppendState append;
    _rest->InitializeAppend(append);
    while (_copy->Next(rows)) {
      _rest->Append(append, rows);
      rows.Reset();
    }
    _rest->InitializeScan(_scan);
  }

  void Abandon() noexcept final { _copy.reset(); }

 private:
  PostgresTransaction& _transaction;
  const SqlRead& _read;
  std::optional<CopyCursor> _copy;
  std::unique_ptr<duckdb::ColumnDataCollection> _rest;
  duckdb::ColumnDataScanState _scan;
};

class ApartCursor final : public SqlCursor {
 public:
  ApartCursor(PostgresPool::Lease connection, const SqlRead& read)
    : _connection{std::move(connection)}, _copy{*_connection, read} {}

  void Start(std::string_view sql) final { _copy.Start(sql); }
  bool Next(duckdb::DataChunk& out) final { return _copy.Next(out); }

 private:
  PostgresPool::Lease _connection;
  CopyCursor _copy;
};

class ResultDecoder {
 public:
  ResultDecoder(duckdb::ClientContext& context, ReadColumns columns,
                irs::pg::VarFormat format)
    : _columns{std::move(columns)},
      _fields(STANDARD_VECTOR_SIZE),
      _failed(STANDARD_VECTOR_SIZE / 64),
      _format{format} {
    _decoders.reserve(_columns.types.size());
    for (const auto& type : _columns.types) {
      _decoders.push_back(
        irs::pg::GetDeserialization<irs::pg::ColumnSink>(type, format));
    }
    irs::pg::FillDeserializeContext(context, _context);
    _context.numeric_nan_as_null =
      duckdb::Settings::Get<duckdb::PgNumericNanAsNullSetting>(context);
  }

  template<typename RowOf>
  void Decode(const irs::pg::Result& result, size_t first, duckdb::idx_t count,
              RowOf&& row_of, duckdb::DataChunk& out) {
    for (size_t i = 0; i != _decoders.size(); ++i) {
      for (duckdb::idx_t at = 0; at != count; ++at) {
        const auto row = row_of(at);
        _fields[at] = result.IsNull(row, first + i)
                        ? std::string_view{}
                        : result.Value(row, first + i);
      }
      Decode(i, count, out.data[first + i]);
    }
    _columns.Trim(out, first, 0, count);
  }

 private:
  void Decode(size_t column, duckdb::idx_t count, duckdb::Vector& out) {
    const auto failed = irs::pg::DecodeFields(
      _decoders[column], _context, {_fields.data(), count}, out, 0, _failed);
    if (failed == count) {
      return;
    }
    if (_context.column_error) {
      std::rethrow_exception(_context.column_error);
    }
    if (_format == irs::pg::VarFormat::Text) {
      std::rethrow_exception(irs::pg::InputError(*_context.client,
                                                 out.GetType(), _fields[failed],
                                                 _context.column_failure));
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("incorrect binary data format"));
  }

  const ReadColumns _columns;
  std::vector<irs::pg::DeserializationFunction<irs::pg::ColumnSink>> _decoders;
  irs::pg::DeserializeContext _context;
  std::vector<std::string_view> _fields;
  std::vector<uint64_t> _failed;
  const irs::pg::VarFormat _format;
};

class ResultCursor final : public SqlCursor {
 public:
  ResultCursor(PostgresTransaction* transaction, PostgresPool::Lease connection,
               bool text, const SqlRead& read)
    : _transaction{transaction},
      _connection{std::move(connection)},
      _read{read},
      _text{(read.query && read.query->plain) ||
            (!HasParameters() && (text || read.object.columns.empty()))} {
    if (!read.object.columns.empty()) {
      _decoder.emplace(
        read.context, ColumnsOf(read),
        _text ? irs::pg::VarFormat::Text : irs::pg::VarFormat::Binary);
    }
  }

  void Start(std::string_view sql) final {
    if (_connection) {
      _result = Run(*_connection, sql);
    } else {
      const duckdb::TaskScheduler::BlockingScope blocking;
      absl::MutexLock lock{&_transaction->Mutex()};
      auto& connection = _transaction->Use(_read.context, nullptr);
      if (_read.query && _read.query->plain) {
        _transaction->ChangesAnything();
      }
      _result = Run(connection, sql);
    }
    _row = 0;
    _counted = false;
    if (_decoder) {
      CheckColumns(_read, _result);
    }
  }

  bool Next(duckdb::DataChunk& out) final {
    if (!_decoder) {
      if (std::exchange(_counted, true)) {
        return false;
      }
      SetRowCount(_read, static_cast<uint64_t>(_result.AffectedRows()), out);
      return true;
    }
    const auto count =
      std::min<duckdb::idx_t>(STANDARD_VECTOR_SIZE, _result.Rows() - _row);
    if (count == 0) {
      return false;
    }
    _decoder->Decode(
      _result, 0, count, [&](duckdb::idx_t at) { return _row + at; }, out);
    out.SetChildCardinality(count);
    _row += count;
    return true;
  }

 private:
  bool HasParameters() const noexcept {
    return _read.query && !_read.query->parameters.empty();
  }

  irs::pg::Result Run(PostgresConnection& connection, std::string_view sql) {
    if (HasParameters()) {
      const PostgresParameters parameters{_read.context,
                                          OwnOf(_read.object).parameter_types,
                                          _read.query->parameters};
      return connection.Run(sql, parameters.Bind(), !_text);
    }
    return _text ? connection.Run(sql) : connection.Run(sql, {}, true);
  }

  PostgresTransaction* _transaction;
  PostgresPool::Lease _connection;
  const SqlRead& _read;
  std::optional<ResultDecoder> _decoder;
  irs::pg::Result _result;
  size_t _row = 0;
  const bool _text;
  bool _counted = false;
};

class KeyRows final : public catalog::RemoteRows {
 public:
  KeyRows(duckdb::ClientContext& context, ReadColumns columns, size_t keys,
          irs::pg::Result result)
    : _decoder{context, std::move(columns), irs::pg::VarFormat::Binary},
      _result{std::move(result)} {
    std::vector<bool> seen(keys);
    _found.reserve(std::min(keys, _result.Rows()));
    for (size_t row = 0; row != _result.Rows(); ++row) {
      const auto key = absl::big_endian::Load64(_result.Value(row, 0).data());
      if (key < keys && !seen[key]) {
        seen[key] = true;
        _found.push_back({.key = static_cast<int64_t>(key), .row = row});
      }
    }
  }

  bool Next(duckdb::DataChunk& out) final {
    const auto count =
      std::min<duckdb::idx_t>(STANDARD_VECTOR_SIZE, _found.size() - _at);
    if (count == 0) {
      return false;
    }
    const auto* found = _found.data() + _at;
    auto* keys = duckdb::FlatVector::GetDataMutable<int64_t>(out.data.front());
    for (duckdb::idx_t i = 0; i != count; ++i) {
      keys[i] = found[i].key;
    }
    _decoder.Decode(
      _result, 1, count, [&](duckdb::idx_t at) { return found[at].row; }, out);
    out.SetChildCardinality(count);
    _at += count;
    return true;
  }

 private:
  struct Found {
    int64_t key;
    size_t row;
  };

  ResultDecoder _decoder;
  irs::pg::Result _result;
  irs::TrackedVector<Found> _found;
  size_t _at = 0;
};

bool ReadsByCopy(bool text, const SqlRead& read) noexcept {
  return !text && !read.object.columns.empty() &&
         (!read.query ||
          (!read.query->plain && read.query->parameters.empty()));
}

}  // namespace

std::unique_ptr<SqlCursor> ReadInTransaction(PostgresTransaction& transaction,
                                             const SqlRead& read) {
  const bool text = transaction.Source().UsesText();
  if (ReadsByCopy(text, read)) {
    return std::make_unique<SharedCursor>(transaction, read);
  }
  return std::make_unique<ResultCursor>(&transaction, PostgresPool::Lease{},
                                        text, read);
}

std::unique_ptr<SqlCursor> ReadApart(PostgresPool::Lease connection, bool text,
                                     const SqlRead& read) {
  if (ReadsByCopy(text, read)) {
    return std::make_unique<ApartCursor>(std::move(connection), read);
  }
  return std::make_unique<ResultCursor>(nullptr, std::move(connection), text,
                                        read);
}

std::unique_ptr<catalog::RemoteRows> FetchedRows(
  duckdb::ClientContext& context, const catalog::RemoteObject& object,
  std::span<const uint32_t> columns, size_t keys, irs::pg::Result result) {
  ReadColumns read;
  read.types.reserve(columns.size());
  for (size_t i = 0; i != columns.size(); ++i) {
    CheckColumn(object, columns[i], result.GetField(i + 1));
    read.Add(object.columns[columns[i]].type, &OwnOf(object).types[columns[i]]);
  }
  return std::make_unique<KeyRows>(context, std::move(read), keys,
                                   std::move(result));
}

}  // namespace sdb::remote
