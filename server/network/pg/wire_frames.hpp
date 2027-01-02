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

#pragma once

#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/values/serialize.hpp"
#include "server/network/pg/command_tag.hpp"
#include "server/planner/column_origin.hpp"

namespace sdb::network::pg {

inline irs::pg::VarFormat FormatFor(std::span<const irs::pg::VarFormat> formats,
                                    size_t column) {
  if (formats.empty()) {
    return irs::pg::VarFormat::Text;
  }
  if (column < formats.size()) {
    return formats[column];
  }
  SDB_ASSERT(formats.size() == 1);
  return formats.front();
}

void WriteParameterStatus(message::Buffer& out, std::string_view name,
                          std::string_view value);

enum class RowEncoding : uint8_t {
  DataRow,
  CopyBinary,
  CopyText,
};

// Normal SELECT result: one pg 'D' DataRow message per row. Serializes rows
// [begin, end) -- the sub-range serves Execute max_rows paging; a full chunk is
// [0, chunk.size()).
void WriteDataChunk(message::Buffer& out, const duckdb::DataChunk& chunk,
                    irs::pg::ChunkSerializer& serializer,
                    irs::pg::SerializationContext& context, duckdb::idx_t begin,
                    duckdb::idx_t end);

template<RowEncoding Encoding>
void WriteCopyChunk(message::Buffer& out, const duckdb::DataChunk& chunk,
                    irs::pg::ChunkSerializer& serializer,
                    irs::pg::SerializationContext& context, bool binary_header);

void WriteCopyBinaryHeader(message::Buffer& out, message::Chain& first);

// CopyOutResponse for a COPY TO STDOUT: overall format 0 (text) or 1 (binary),
// the column count, and one per-column format code (each equal to the overall
// format, as PG does). Sent by the session before the first CopyData.
void WriteCopyOutResponse(message::Buffer& out, bool binary, size_t columns);

void WriteCopyHeader(message::Buffer& out,
                     std::span<const duckdb::Identifier> names,
                     irs::pg::SerializationContext& context,
                     const duckdb::CopyFormatOptions& options);

// The int16 -1 PGCOPY trailer as its own CopyData frame (end of the rows).
void WriteCopyBinaryFooter(message::Buffer& out, bool binary_header);

void WriteRowDescription(message::Buffer& out,
                         std::span<const duckdb::LogicalType> types,
                         std::span<const duckdb::Identifier> names,
                         std::span<const sdb::pg::ColumnOrigin> origins,
                         std::span<const irs::pg::VarFormat> formats);

// CommandComplete: writes the PG verb and, for row-returning/affecting tags,
// the count -- "INSERT 0 N" / "UPDATE N" / "SELECT N" / "COPY N" / ... --
// directly into `out` with no intermediate tag string. `rows` is the
// affected/returned count (ignored for tags without a row count, e.g. DDL /
// BEGIN / SET).
void WriteCommandComplete(message::Buffer& out, const sdb::pg::CommandTag& tag,
                          uint64_t rows);

void WriteParameterDescription(message::Buffer& out,
                               std::span<const uint64_t> oids);

void WriteFatalResponse(message::Buffer& out,
                        const irs::pg::SqlErrorData& error);

void WriteErrorResponse(message::Buffer& out,
                        const irs::pg::SqlErrorData& error);

void WriteNoticeResponse(message::Buffer& out,
                         const irs::pg::SqlErrorData& notice);

void WriteReadyForQuery(message::Buffer& out, char txn_status);

void WriteBackendKeyData(message::Buffer& out, uint32_t pid,
                         std::span<const uint8_t> secret);

// NegotiateProtocolVersion ('v'): tells a client that requested a newer minor
// version (or sent unrecognized _pq_ protocol options) the full protocol
// version we support (the whole int, e.g. 196608 for 3.0 -- libpq rejects a
// bare minor) and which of its options we ignored, instead of dropping it.
void WriteNegotiateProtocolVersion(
  message::Buffer& out, int32_t protocol_version,
  std::span<const std::string> unrecognized_options);

// CopyInResponse for a COPY FROM STDIN: overall format 0 (text) or 1 (binary),
// the column count, and one per-column format code (each equal to the overall
// format, as PG does). Sent by the session before it reads CopyData.
void WriteCopyInResponse(message::Buffer& out, bool binary, size_t columns);

void CheckCopyColumns(size_t columns);

// An AuthenticationRequest ('R' + Int32 code + payload), e.g. code 3
// (CleartextPassword), 10 (SASL), 11 (SASLContinue), 12 (SASLFinal).
void WriteAuthRequest(message::Buffer& out, int32_t code,
                      std::string_view payload);

}  // namespace sdb::network::pg
