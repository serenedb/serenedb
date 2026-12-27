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

#include "iresearch/postgres/postgres_connection.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>

#include <iresearch/common/message_buffer.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/database_connector/query_log.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "iresearch/postgres/postgres_types.hpp"

namespace sdb::remote {
namespace {

constexpr auto kResetLimit = std::chrono::seconds{5};
struct Array {
  explicit Array(const duckdb::LogicalType& type) : element{&type} {
    for (; element->id() == duckdb::LogicalTypeId::LIST &&
           irs::pg::IsArrayDimension(*element);
         ++dimensions) {
      element = &duckdb::ListType::GetChildType(*element);
    }
  }

  const duckdb::LogicalType* element;
  uint32_t dimensions = 0;
};

bool KeepsDigits(const duckdb::LogicalType& parameter,
                 const duckdb::LogicalType& value) {
  const auto& element = *Array{value}.element;
  return irs::pg::Type2Oid(*Array{parameter}.element) == irs::pg::kNumeric &&
         (element.IsNumeric() ||
          element.id() == duckdb::LogicalTypeId::VARCHAR);
}

duckdb::Vector ArrayOf(duckdb::Vector& values, duckdb::idx_t count) {
  values.Flatten();
  duckdb::Vector array{duckdb::LogicalType::LIST(values.GetType()), 1};
  duckdb::ListVector::GetChildMutable(array).Reference(values);
  duckdb::ListVector::SetListSize(array, count);
  *duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(array) = {
    0,
    count,
  };
  return array;
}

duckdb::Vector RowIds(duckdb::Vector& ids, duckdb::idx_t count) {
  if (ids.GetType().id() != duckdb::LogicalTypeId::STRUCT) {
    duckdb::Vector row_ids{irs::pg::TID(), nullptr};
    row_ids.Reinterpret(ids);
    return row_ids;
  }
  ids.Flatten();
  auto& parts = duckdb::StructVector::GetEntries(ids);
  for (auto& part : parts) {
    part.Flatten();
  }
  const auto* pages = duckdb::FlatVector::GetData<uint32_t>(parts[0]);
  const auto* tuples = duckdb::FlatVector::GetData<uint16_t>(parts[1]);
  duckdb::Vector row_ids{irs::pg::TID(), count};
  auto* packed = duckdb::FlatVector::GetDataMutable<int64_t>(row_ids);
  for (duckdb::idx_t i = 0; i != count; ++i) {
    packed[i] = int64_t{pages[i]} << 16 | tuples[i];
  }
  duckdb::FlatVector::SetValidity(row_ids, duckdb::FlatVector::Validity(ids));
  return row_ids;
}

duckdb::Vector Keys(duckdb::ClientContext& context, duckdb::Vector& keys,
                    duckdb::idx_t count) {
  if (!KeyIsSentAsText(keys.GetType())) {
    return ArrayOf(keys, count);
  }
  auto serialization = RemoteText(&context);
  duckdb::DataChunk rows;
  rows.InitializeEmpty({keys.GetType()});
  rows.data.front().Reference(keys);
  rows.SetChildCardinality(count);
  duckdb::DataChunk text;
  text.Initialize(context, {duckdb::LogicalType::VARCHAR}, count);
  irs::pg::RenderText(serialization, rows, text);
  return ArrayOf(text.data.front(), count);
}

std::string_view SentBefore(std::string_view sql,
                            std::string_view sent) noexcept {
  return sent.substr(0, sent.size() - sql.size());
}

}  // namespace

PostgresConnection::PostgresConnection(duckdb::ClientContext& context,
                                       const catalog::Object& server,
                                       const irs::pg::ConnInfo& info,
                                       std::string_view token) {
  Enter(context, server);
  irs::pg::StartupOptions options;
  options.oauth_token = token;
  const duckdb::TaskScheduler::BlockingScope blocking;
  if (!_wire.Connect(info, options)) {
    context.InterruptCheck();
    catalog::ThrowCannotConnect(server, _wire.Error().errmsg);
  }
}

void PostgresConnection::Enter(duckdb::ClientContext& context,
                               const catalog::Object& server) noexcept {
  _context = &context;
  _server = &server;
  _wire.WatchInterrupts(&context);
}

bool PostgresConnection::Reset() noexcept {
  _wire.WatchInterrupts(nullptr);
  _context = nullptr;
  _server = nullptr;
  _before.clear();
  if (!_wire.IsOpen()) {
    return false;
  }
  const duckdb::TaskScheduler::BlockingScope blocking;
  _wire.SetDeadline(irs::network::Clock::now() + kResetLimit);
  const bool copying = _wire.InCopy();
  if (copying && _copies_out) {
    _wire.Cancel();
  }
  const auto status = _wire.TransactionStatus();
  if ((copying || status == 'T' || status == 'E') &&
      !_wire.Execute("ROLLBACK", nullptr)) {
    return false;
  }
  irs::pg::Result result;
  const bool reset = _wire.Execute("DISCARD ALL", &result) && !result.HasRows();
  _wire.SetDeadline(irs::pg::kForever);
  return reset;
}

template<typename Statement>
void PostgresConnection::Do(std::string_view sql, Statement&& statement) {
  std::string joined;
  auto sent = sql;
  if (!_before.empty()) {
    joined = absl::StrCat(_before, ";\n", sql);
    _before.clear();
    sent = joined;
  }
  const auto start = absl::Now();
  const duckdb::TaskScheduler::BlockingScope blocking;
  const bool done = statement(sent);
  LogQuery<PostgresQueryLog>(*_context, sent, start);
  if (!done) {
    Throw(sql);
  }
}

template<typename Statement>
irs::pg::Result PostgresConnection::DoAlone(std::string_view sql,
                                            Statement&& statement) {
  if (!_before.empty()) {
    Run(std::exchange(_before, {}));
  }
  irs::pg::Result result;
  Do(sql, [&](std::string_view sent) { return statement(sent, result); });
  return result;
}

irs::pg::Result PostgresConnection::Run(std::string_view sql) {
  irs::pg::Result result;
  Do(sql, [&](std::string_view sent) { return _wire.Execute(sent, &result); });
  return result;
}

irs::pg::Result PostgresConnection::Run(std::string_view sql,
                                        const irs::pg::Parameters& parameters,
                                        bool binary) {
  return DoAlone(sql, [&](std::string_view sent, irs::pg::Result& result) {
    return _wire.Execute(sent, parameters, binary ? 1 : 0, result);
  });
}

std::vector<irs::pg::Result> PostgresConnection::RunAll(std::string_view sql) {
  std::vector<irs::pg::Result> results;
  Do(sql, [&](std::string_view sent) { return _wire.Execute(sent, results); });
  return results;
}

irs::pg::Result PostgresConnection::Describe(std::string_view sql) {
  return DoAlone(sql, [&](std::string_view sent, irs::pg::Result& result) {
    return _wire.Describe(sent, result);
  });
}

irs::pg::Result PostgresConnection::CopyOut(std::string_view sql,
                                            std::string_view select) {
  irs::pg::Result described;
  _copies_out = true;
  Do(sql, [&](std::string_view sent) {
    return _wire.StartCopyOut(sql, {
                                     .before = SentBefore(sql, sent),
                                     .select = select,
                                     .described = &described,
                                   });
  });
  return described;
}

irs::pg::Result PostgresConnection::CopyIn(std::string_view sql,
                                           std::string_view select) {
  irs::pg::Result described;
  _copies_out = false;
  Do(sql, [&](std::string_view sent) {
    return _wire.StartCopyIn(sql, {
                                    .before = SentBefore(sql, sent),
                                    .select = select,
                                    .described = &described,
                                  });
  });
  return described;
}

uint64_t PostgresConnection::EndCopyIn(std::string_view sql) {
  const duckdb::TaskScheduler::BlockingScope blocking;
  irs::pg::Result result;
  if (!_wire.EndCopyIn(&result)) {
    Throw(sql);
  }
  return static_cast<uint64_t>(result.AffectedRows());
}

catalog::CommitResult PostgresConnection::Commit(bool wrote) {
  if (!_before.empty() || (!wrote && _wire.InCopy())) {
    return catalog::CommitResult::Done;
  }
  constexpr std::string_view kCommit = "COMMIT";
  const auto start = absl::Now();
  const duckdb::TaskScheduler::BlockingScope blocking;
  irs::pg::Result result;
  const bool done = _wire.Execute(kCommit, &result);
  LogQuery<PostgresQueryLog>(*_context, kCommit, start);
  if (done) {
    if (result.CommandTag() == "ROLLBACK") {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_TRANSACTION_ROLLBACK),
                      ERR_MSG("server \"", _server->header.name,
                              "\" rolled back the transaction"),
                      ERR_DETAIL("A statement of the transaction failed "
                                 "there."));
    }
    return catalog::CommitResult::Done;
  }
  if (_wire.IsOpen()) {
    Throw(kCommit);
  }
  return wrote ? catalog::CommitResult::Unknown : catalog::CommitResult::Done;
}

void PostgresConnection::Throw(std::string_view sql) const {
  _context->InterruptCheck();
  if (!_wire.IsOpen()) {
    catalog::ThrowConnectionLost(*_server, _wire.ErrorText());
  }
  auto error = _wire.Error();
  error.cursorpos = -1;
  absl::StrAppend(&error.context, error.context.empty() ? "" : "\n",
                  "remote SQL command: ", sql);
  THROW_SQL_ERROR_FROM_DATA(std::move(error));
}

PostgresParameters::PostgresParameters(duckdb::ClientContext& context,
                                       std::span<const uint32_t> types,
                                       std::span<const duckdb::Value> values)
  : _types{types.begin(), types.end()} {
  if (types.empty()) {
    return;
  }
  std::vector<duckdb::LogicalType> sent;
  std::vector<irs::pg::VarFormat> formats;
  std::vector<irs::pg::RemoteType> remote;
  sent.reserve(types.size());
  formats.reserve(types.size());
  remote.reserve(types.size());
  for (size_t i = 0; i != types.size(); ++i) {
    const auto& value = values[i].type();
    PostgresType type;
    auto parameter = FromPostgres(
      {.oid = types[i], .dimensions = Array{value}.dimensions}, type,
      [](std::string_view, std::string_view) { return nullptr; });
    if (KeepsDigits(parameter, value)) {
      parameter = value;
      type = {.read = PostgresType::Read::AsText};
    }
    formats.push_back(WritesAsText(parameter, type)
                        ? irs::pg::VarFormat::Text
                        : irs::pg::VarFormat::Binary);
    sent.push_back(std::move(parameter));
    remote.push_back(WireType(type));
  }
  duckdb::DataChunk row;
  row.Initialize(context, sent, 1);
  for (size_t i = 0; i != values.size(); ++i) {
    row.data[i].SetValue(0, values[i].DefaultCastAs(sent[i]));
  }
  row.SetChildCardinality(1);
  Serialize(context, row, formats, remote);
}

PostgresParameters::PostgresParameters(duckdb::ClientContext& context,
                                       duckdb::DataChunk& keys, bool row_ids) {
  const auto count = keys.size();
  std::vector<duckdb::Vector> arrays;
  std::vector<duckdb::LogicalType> types;
  arrays.reserve(keys.ColumnCount());
  types.reserve(keys.ColumnCount());
  _types.reserve(keys.ColumnCount());
  for (auto& column : keys.data) {
    if (row_ids) {
      auto ids = RowIds(column, count);
      arrays.push_back(ArrayOf(ids, count));
    } else {
      arrays.push_back(Keys(context, column, count));
    }
    types.push_back(arrays.back().GetType());
    _types.push_back(static_cast<uint32_t>(irs::pg::Type2Oid(types.back())));
  }
  duckdb::DataChunk row;
  row.InitializeEmpty(types);
  for (size_t i = 0; i != arrays.size(); ++i) {
    row.data[i].Reference(arrays[i]);
  }
  row.SetChildCardinality(1);
  const std::vector formats(types.size(), irs::pg::VarFormat::Binary);
  Serialize(context, row, formats, {});
}

void PostgresParameters::Serialize(
  duckdb::ClientContext& context, duckdb::DataChunk& row,
  std::span<const irs::pg::VarFormat> formats,
  std::span<const irs::pg::RemoteType> remote) {
  auto serialization = RemoteText(&context);
  irs::pg::ChunkSerializer serializer{row.GetTypes(), formats, serialization,
                                      remote};
  duckdb::message::Buffer out{1 << 10, 1 << 20};
  serializer.Write(out, serialization, row, 0, 1, {});
  for (const auto piece : out.Written()) {
    _data.append(reinterpret_cast<const char*>(piece.data()), piece.size());
  }
  _values.reserve(formats.size());
  _formats.reserve(formats.size());
  const char* at = _data.data();
  for (const auto format : formats) {
    const auto size = static_cast<int32_t>(absl::big_endian::Load32(at));
    at += sizeof(int32_t);
    _formats.push_back(format == irs::pg::VarFormat::Binary ? 1 : 0);
    if (size < 0) {
      _values.emplace_back();
      continue;
    }
    _values.emplace_back(at, static_cast<size_t>(size));
    at += size;
  }
}

}  // namespace sdb::remote
