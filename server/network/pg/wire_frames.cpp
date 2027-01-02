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

#include "server/network/pg/wire_frames.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <utility>
#include <vector>

#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/bits/swar.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/formats/binary/header.hpp"
#include "server/formats/csv/copy.hpp"
#include "server/network/pg/command_tag.hpp"
#include "server/network/pg/protocol.hpp"
#include "server/network/pg/wire.hpp"
#include "server/parser/sql_utils.hpp"

namespace sdb::network::pg {
namespace {

using irs::pg::kFrameHeader;
using irs::pg::kFrameTag;
using irs::pg::kInt16;
using irs::pg::kInt32;
using irs::pg::kNull;
using irs::pg::WriteFrame;

constexpr std::string_view kEscapedNul{"\\x00"};

constexpr size_t kMaxShortMessage = 30000;
constexpr size_t kMaxCopyColumns =
  (kMaxShortMessage - kInt32 - 1 - kInt16) / kInt16;

bool HasNul(std::string_view value) {
  const auto* data = value.data();
  const auto size = value.size();
  if (size > 2 * sizeof(uint64_t)) {
    return value.contains('\0');
  }
  if (size >= sizeof(uint64_t)) {
    return (duckdb::SwarWord::MaybeZeroBytes(
              absl::little_endian::Load64(data)) |
            duckdb::SwarWord::MaybeZeroBytes(absl::little_endian::Load64(
              data + size - sizeof(uint64_t)))) != 0;
  }
  if (size >= sizeof(uint32_t)) {
    const uint64_t head = absl::little_endian::Load32(data);
    const uint64_t tail =
      absl::little_endian::Load32(data + size - sizeof(uint32_t));
    return duckdb::SwarWord::MaybeZeroBytes(head | tail << 32) != 0;
  }
  return size != 0 && !(data[0] && data[size / 2] && data[size - 1]);
}

void WriteEscaped(message::Writer& w, std::string_view value) {
  w.Write(kEscapedNul.size() * value.size(), [&](uint8_t* begin) {
    auto* out = begin;
    for (auto nul = value.find('\0'); nul != std::string_view::npos;
         nul = value.find('\0')) {
      out = absl::c_copy(value.substr(0, nul), out);
      out = absl::c_copy(kEscapedNul, out);
      value.remove_prefix(nul + 1);
    }
    return static_cast<size_t>(absl::c_copy(value, out) - begin);
  });
}

IRS_FORCE_INLINE void WriteCString(message::Writer& w, std::string_view value) {
  if (HasNul(value)) [[unlikely]] {
    WriteEscaped(w, value);
  } else {
    w.Write(value);
  }
  w.Write(kNull);
}

template<typename... T>
IRS_FORCE_INLINE void WriteBigEndian(message::Writer& w, T... values) {
  auto* data = w.Alloc((sizeof(T) + ...));
  ((absl::big_endian::Store(data, values), data += sizeof(T)), ...);
}

void WriteNoticeField(message::Writer& w, char tag, std::string_view value) {
  w.Write({&tag, 1});
  WriteCString(w, value);
}

void WriteCopyResponse(message::Buffer& out, char type, bool binary,
                       size_t columns) {
  CheckCopyColumns(columns);
  message::Writer w{out};
  const auto code = static_cast<int16_t>(binary ? 1 : 0);
  const auto formats_bytes = columns * kInt16;
  auto* data = w.Alloc(kFrameHeader + 1 + kInt16 + formats_bytes);
  data[0] = type;
  absl::big_endian::Store32(
    data + kFrameTag,
    static_cast<int32_t>(kInt32 + 1 + kInt16 + formats_bytes));
  data[kFrameHeader] = binary ? 1 : 0;  // overall format
  absl::big_endian::Store16(data + kFrameHeader + 1,
                            static_cast<int16_t>(columns));  // column count
  for (size_t i = 0; i < columns; ++i) {
    absl::big_endian::Store16(data + kFrameHeader + 1 + kInt16 + i * kInt16,
                              code);
  }
  w.Commit(false);
}

}  // namespace

void CheckCopyColumns(size_t columns) {
  irs::pg::CheckColumnCount(columns, kMaxCopyColumns);
}

void WriteDataChunk(message::Buffer& out, const duckdb::DataChunk& chunk,
                    irs::pg::ChunkSerializer& serializer,
                    irs::pg::SerializationContext& context, duckdb::idx_t begin,
                    duckdb::idx_t end) {
  irs::pg::CheckColumnCount(chunk.ColumnCount());
  serializer.Write(out, context, chunk, begin, end,
                   {.tag = PQ_MSG_DATA_ROW, .field_count = true});
}

template<RowEncoding Encoding>
void WriteCopyChunk(message::Buffer& out, const duckdb::DataChunk& chunk,
                    irs::pg::ChunkSerializer& serializer,
                    irs::pg::SerializationContext& context,
                    bool binary_header) {
  irs::pg::CheckColumnCount(chunk.ColumnCount());
  if constexpr (Encoding == RowEncoding::CopyBinary) {
    serializer.Write(
      out, context, chunk, 0, chunk.size(),
      {
        .tag = PQ_MSG_COPY_DATA,
        .field_count = true,
        .first = binary_header ? irs::pg::kPgCopyHeader : std::string_view{},
      });
  } else {
    static_assert(Encoding == RowEncoding::CopyText,
                  "WriteCopyChunk is for the COPY encodings only");
    serializer.Write(out, context, chunk, 0, chunk.size(),
                     {
                       .tag = PQ_MSG_COPY_DATA,
                       .delimited = true,
                       .after = context.copy_newline,
                     });
  }
}

template void WriteCopyChunk<RowEncoding::CopyBinary>(
  message::Buffer&, const duckdb::DataChunk&, irs::pg::ChunkSerializer&,
  irs::pg::SerializationContext&, bool);
template void WriteCopyChunk<RowEncoding::CopyText>(
  message::Buffer&, const duckdb::DataChunk&, irs::pg::ChunkSerializer&,
  irs::pg::SerializationContext&, bool);

void WriteCopyOutResponse(message::Buffer& out, bool binary, size_t columns) {
  WriteCopyResponse(out, PQ_MSG_COPY_OUT_RESPONSE, binary, columns);
}

void WriteCopyBinaryHeader(message::Buffer& out, message::Chain& first) {
  auto* chunk = first.head;
  while (chunk->Size() == 0) {
    chunk = chunk->Next();
  }
  auto& head = *chunk;
  const auto* frame = head.WritableData() + head.GetBegin();
  SDB_ASSERT(head.Size() >= kFrameHeader && frame[0] == PQ_MSG_COPY_DATA);
  message::Writer w{out};
  auto* prefix = w.Alloc(kFrameHeader);
  prefix[0] = PQ_MSG_COPY_DATA;
  absl::big_endian::Store32(prefix + kFrameTag,
                            absl::big_endian::Load32(frame + kFrameTag) +
                              irs::pg::kPgCopyHeader.size());
  w.Write(irs::pg::kPgCopyHeader);
  w.Commit(false);
  head.SetBegin(head.GetBegin() + kFrameHeader);
  first.bytes -= kFrameHeader;
}

void WriteCopyHeader(message::Buffer& out,
                     std::span<const duckdb::Identifier> names,
                     irs::pg::SerializationContext& context,
                     const duckdb::CopyFormatOptions& options) {
  WriteFrame(out, PQ_MSG_COPY_DATA, [&](message::Writer& w) {
    auto* const writer = std::exchange(context.writer, &w);
    sdb::connector::SerializeCopyHeader(context, options, names);
    context.writer = writer;
  });
}

void WriteCopyBinaryFooter(message::Buffer& out, bool binary_header) {
  WriteFrame(out, PQ_MSG_COPY_DATA, [&](message::Writer& w) {
    if (binary_header) {
      w.Write(irs::pg::kPgCopyHeader);
    }
    absl::big_endian::Store16(w.Alloc(kInt16), irs::pg::kPgCopyTrailer);
  });
}

void WriteParameterStatus(message::Buffer& out, std::string_view name,
                          std::string_view value) {
  WriteFrame(out, PQ_MSG_PARAMETER_STATUS, [&](message::Writer& w) {
    WriteCString(w, name);
    WriteCString(w, value);
  });
}

void WriteRowDescription(message::Buffer& out,
                         std::span<const duckdb::LogicalType> types,
                         std::span<const duckdb::Identifier> names,
                         std::span<const sdb::pg::ColumnOrigin> origins,
                         std::span<const irs::pg::VarFormat> formats) {
  irs::pg::CheckColumnCount(types.size());
  const auto num_fields = static_cast<uint16_t>(types.size());
  WriteFrame(out, PQ_MSG_ROW_DESCRIPTION, [&](message::Writer& w) {
    absl::big_endian::Store16(w.Alloc(kInt16), num_fields);
    for (uint16_t i = 0; i < num_fields; ++i) {
      WriteCString(w, names[i].GetIdentifierName());
      const auto type_info = irs::pg::Logical2Pg(types[i]);
      const auto origin =
        origins.empty() ? sdb::pg::ColumnOrigin{} : origins[i];
      WriteBigEndian(w, origin.relation, origin.column,
                     irs::pg::WireOid(type_info.oid), type_info.typlen,
                     type_info.typmod,
                     std::to_underlying(FormatFor(formats, i)));
    }
  });
}

void WriteCommandComplete(message::Buffer& out, const sdb::pg::CommandTag& tag,
                          uint64_t rows) {
  WriteFrame(out, PQ_MSG_COMMAND_COMPLETE, [&](message::Writer& w) {
    w.Write(tag.tag);
    if (tag.rowcount) {
      // PG appends the affected/returned count straight into the frame:
      // " 0 <n>" for INSERT (the legacy oid field, always 0), " <n>" for the
      // rest.
      w.Write(irs::pg::kIntStrMaxLen + 3, [&](auto* data) {
        char* buf = reinterpret_cast<char*>(data);
        char* ptr = buf;
        *ptr++ = ' ';
        if (tag.effective_type == duckdb::StatementType::INSERT_STATEMENT) {
          *ptr++ = '0';
          *ptr++ = ' ';
        }
        ptr = duckdb::NumberText::WriteUnsigned(rows, ptr);
        return static_cast<size_t>(ptr - buf);
      });
    }
    w.Write(kNull);
  });
}

void WriteDiagnostic(message::Buffer& out, char type, std::string_view severity,
                     const irs::pg::SqlErrorData& data) {
  char sql_state[irs::pg::kSqlStateSize];
  irs::pg::UnpackSqlState(sql_state, data.errcode);
  WriteFrame(out, type, [&](message::Writer& w) {
    WriteNoticeField(w, 'S', severity);
    WriteNoticeField(w, 'V', severity);
    WriteNoticeField(w, 'C', {sql_state, irs::pg::kSqlStateSize});
    WriteNoticeField(w, 'M', data.errmsg);
    const auto write_given = [&](char tag, std::string_view value) {
      if (!value.empty()) {
        WriteNoticeField(w, tag, value);
      }
    };
    write_given('D', data.errdetail);
    write_given('H', data.errhint);
    write_given('W', data.context);
    write_given('s', data.schema);
    write_given('t', data.table);
    write_given('c', data.column);
    write_given('d', data.datatype);
    write_given('n', data.constraint);
    if (data.cursorpos > 0) {
      WriteNoticeField(w, 'P', absl::StrCat(data.cursorpos));
    }
    w.Write(kNull);
  });
}

void WriteErrorResponse(message::Buffer& out,
                        const irs::pg::SqlErrorData& error) {
  WriteDiagnostic(out, PQ_MSG_ERROR_RESPONSE, "ERROR", error);
}

void WriteFatalResponse(message::Buffer& out,
                        const irs::pg::SqlErrorData& error) {
  WriteDiagnostic(out, PQ_MSG_ERROR_RESPONSE, "FATAL", error);
}

void WriteNoticeResponse(message::Buffer& out,
                         const irs::pg::SqlErrorData& notice) {
  WriteDiagnostic(out, PQ_MSG_NOTICE_RESPONSE,
                  irs::pg::IsWarning(notice) ? "WARNING" : "NOTICE", notice);
}

void WriteParameterDescription(message::Buffer& out,
                               std::span<const uint64_t> oids) {
  irs::pg::CheckParameterCount(oids.size());
  message::Writer w{out};
  const auto count = static_cast<uint16_t>(oids.size());
  auto* prefix = w.Alloc(kFrameHeader + kInt16);
  prefix[0] = PQ_MSG_PARAMETER_DESCRIPTION;
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(kInt32 + kInt16 + kInt32 * count));
  absl::big_endian::Store16(prefix + kFrameHeader, count);
  for (const auto oid : oids) {
    absl::big_endian::Store32(w.Alloc(kInt32), irs::pg::WireOid(oid));
  }
  w.Commit(false);
}

void WriteAuthRequest(message::Buffer& out, int32_t code,
                      std::string_view payload) {
  message::Writer w{out};
  auto* prefix = w.Alloc(kFrameHeader + kInt32);
  prefix[0] = PQ_MSG_AUTHENTICATION_REQUEST;
  // length excludes the type byte: 4 (length) + 4 (code) + payload.
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(kInt32 + kInt32 + payload.size()));
  absl::big_endian::Store32(prefix + kFrameHeader, code);
  w.Write(payload);
  w.Commit(false);
}

void WriteCopyInResponse(message::Buffer& out, bool binary, size_t columns) {
  WriteCopyResponse(out, PQ_MSG_COPY_IN_RESPONSE, binary, columns);
}

void WriteReadyForQuery(message::Buffer& out, char txn_status) {
  message::Writer w{out};
  auto* data = w.Alloc(kFrameHeader + 1);
  data[0] = PQ_MSG_READY_FOR_QUERY;
  absl::big_endian::Store32(data + kFrameTag, kInt32 + 1);
  data[kFrameHeader] = static_cast<uint8_t>(txn_status);
  w.Commit(false);
}

void WriteBackendKeyData(message::Buffer& out, uint32_t pid,
                         std::span<const uint8_t> secret) {
  WriteFrame(out, PQ_MSG_BACKEND_KEY_DATA, [&](message::Writer& w) {
    WriteBigEndian(w, pid);
    w.Write({reinterpret_cast<const char*>(secret.data()), secret.size()});
  });
}

void WriteNegotiateProtocolVersion(
  message::Buffer& out, int32_t protocol_version,
  std::span<const std::string> unrecognized_options) {
  WriteFrame(out, PQ_MSG_NEGOTIATE_PROTOCOL_VERSION, [&](message::Writer& w) {
    WriteBigEndian(w, protocol_version,
                   static_cast<int32_t>(unrecognized_options.size()));
    for (const auto& option : unrecognized_options) {
      WriteCString(w, option);
    }
  });
}

}  // namespace sdb::network::pg
