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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>

#include <iresearch/common/message_buffer.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/database_connector/query_log.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <utility>

#include "catalog/source.h"
#include "iresearch/postgres/postgres_types.hpp"

namespace sdb::remote {
namespace {

duckdb::Vector ArrayOf(duckdb::Vector& values, duckdb::idx_t count,
                       const duckdb::LogicalType& type) {
  values.Flatten();
  duckdb::Vector array{duckdb::LogicalType::LIST(type), 1};
  duckdb::ListVector::GetChildMutable(array).Reinterpret(values);
  duckdb::ListVector::SetListSize(array, count);
  *duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(array) = {
    0,
    count,
  };
  return array;
}

duckdb::Vector PackedRowIds(duckdb::Vector& row_ids, duckdb::idx_t count) {
  row_ids.Flatten();
  auto& parts = duckdb::StructVector::GetEntries(row_ids);
  for (auto& part : parts) {
    part.Flatten();
  }
  const auto* blocks = duckdb::FlatVector::GetData<uint32_t>(parts[0]);
  const auto* offsets = duckdb::FlatVector::GetData<uint16_t>(parts[1]);
  duckdb::Vector packed{duckdb::LogicalType::BIGINT, count};
  auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(packed);
  for (duckdb::idx_t i = 0; i != count; ++i) {
    data[i] = int64_t{blocks[i]} << 16 | offsets[i];
  }
  duckdb::FlatVector::SetValidity(packed,
                                  duckdb::FlatVector::Validity(row_ids));
  return packed;
}

}  // namespace

PostgresConnection::PostgresConnection(const catalog::Object& server,
                                       const irs::pg::ConnInfo& info,
                                       const std::string& token) {
  irs::pg::StartupOptions options;
  options.oauth_token = token;
  const duckdb::TaskScheduler::BlockingScope blocking;
  if (!_wire.Connect(info, options)) {
    catalog::ThrowCannotConnect(server, _wire.Error().errmsg);
  }
}

bool PostgresConnection::Reset() noexcept {
  if (!_wire.IsOpen()) {
    return false;
  }
  const duckdb::TaskScheduler::BlockingScope blocking;
  if (const auto status = _wire.TransactionStatus();
      (status == 'T' || status == 'E') && !_wire.Execute("ROLLBACK", nullptr)) {
    return false;
  }
  return _wire.Execute("DISCARD ALL", nullptr);
}

template<typename Statement>
void PostgresConnection::Do(duckdb::ClientContext& context,
                            const catalog::Object& server, std::string_view sql,
                            Statement&& statement) {
  const auto start = absl::Now();
  const duckdb::TaskScheduler::BlockingScope blocking;
  _wire.WatchInterrupts(&context);
  const absl::Cleanup watched = [&] { _wire.WatchInterrupts(nullptr); };
  const bool done = statement();
  DUCKDB_LOG(context, PostgresQueryLog, sql, start);
  if (!done) {
    Throw(context, server, sql);
  }
}

irs::pg::Result PostgresConnection::Run(duckdb::ClientContext& context,
                                        const catalog::Object& server,
                                        std::string_view sql) {
  irs::pg::Result result;
  Do(context, server, sql, [&] { return _wire.Execute(sql, &result); });
  return result;
}

irs::pg::Result PostgresConnection::Run(duckdb::ClientContext& context,
                                        const catalog::Object& server,
                                        std::string_view sql,
                                        const irs::pg::Parameters& parameters,
                                        int16_t result_format) {
  irs::pg::Result result;
  Do(context, server, sql, [&] {
    return _wire.Execute(sql, parameters, result_format, result);
  });
  return result;
}

irs::pg::Result PostgresConnection::Describe(duckdb::ClientContext& context,
                                             const catalog::Object& server,
                                             std::string_view sql) {
  irs::pg::Result result;
  Do(context, server, sql, [&] { return _wire.Describe(sql, result); });
  return result;
}

void PostgresConnection::CopyOut(duckdb::ClientContext& context,
                                 const catalog::Object& server,
                                 std::string_view sql) {
  Do(context, server, sql, [&] { return _wire.StartCopyOut(sql); });
}

void PostgresConnection::CopyIn(duckdb::ClientContext& context,
                                const catalog::Object& server,
                                std::string_view sql) {
  Do(context, server, sql, [&] { return _wire.StartCopyIn(sql); });
}

void PostgresConnection::Throw(duckdb::ClientContext& context,
                               const catalog::Object& server,
                               std::string_view sql) const {
  context.InterruptCheck();
  if (!_wire.IsOpen()) {
    catalog::ThrowConnectionLost(server, _wire.ErrorText());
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
  if (types.size() != values.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("the statement needs ", types.size(),
                            " parameters, but ", values.size(), " are given"));
  }
  if (types.empty()) {
    return;
  }
  std::vector<duckdb::LogicalType> sent;
  std::vector<irs::pg::VarFormat> formats;
  std::vector<irs::pg::RemoteType> remote;
  sent.reserve(types.size());
  formats.reserve(types.size());
  remote.reserve(types.size());
  for (const auto oid : types) {
    PostgresType type;
    sent.push_back(
      FromPostgres({.oid = oid}, type,
                   [](std::string_view, std::string_view) { return nullptr; }));
    const bool text = WritesAsText(sent.back(), type);
    formats.push_back(text ? irs::pg::VarFormat::Text
                           : irs::pg::VarFormat::Binary);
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
  std::vector<duckdb::LogicalType> types;
  duckdb::DataChunk row;
  if (row_ids) {
    auto& ids = keys.data.front();
    const auto type = irs::pg::TID();
    types.push_back(duckdb::LogicalType::LIST(type));
    row.InitializeEmpty(types);
    if (ids.GetType().id() == duckdb::LogicalTypeId::STRUCT) {
      auto packed = PackedRowIds(ids, count);
      row.data.front().Reference(ArrayOf(packed, count, type));
    } else {
      row.data.front().Reference(ArrayOf(ids, count, type));
    }
  } else {
    types.reserve(keys.ColumnCount());
    for (const auto& key : keys.data) {
      types.push_back(duckdb::LogicalType::LIST(key.GetType()));
    }
    row.InitializeEmpty(types);
    for (duckdb::idx_t i = 0; i != keys.ColumnCount(); ++i) {
      row.data[i].Reference(
        ArrayOf(keys.data[i], count, keys.data[i].GetType()));
    }
  }
  row.SetChildCardinality(1);
  _types.reserve(types.size());
  for (const auto& type : types) {
    _types.push_back(irs::pg::Type2Oid(type));
  }
  const std::vector formats(types.size(), irs::pg::VarFormat::Binary);
  Serialize(context, row, formats, {});
}

void PostgresParameters::Serialize(
  duckdb::ClientContext& context, duckdb::DataChunk& row,
  std::span<const irs::pg::VarFormat> formats,
  std::span<const irs::pg::RemoteType> remote) {
  irs::pg::SerializationContext serialization;
  irs::pg::FillContext(context, serialization);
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
