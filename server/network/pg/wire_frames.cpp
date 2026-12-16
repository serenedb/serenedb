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

#include "network/pg/wire_frames.h"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <iresearch/common/number_text.hpp>
#include <iresearch/common/swar.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/shared.hpp>
#include <utility>
#include <vector>

#include "connector/duckdb_pg_text_copy.h"
#include "pg/command_tag.h"
#include "pg/copy_binary.h"
#include "pg/protocol.h"
#include "pg/sql_utils.h"
#include "pg/types/mapping.h"

namespace sdb::network::pg {
namespace {

constexpr std::string_view kNull{"\0", 1};
constexpr std::string_view kEscapedNul{"\\x00"};

// Backend frame layout: [type:1][length:int32][body]. The int32 length counts
// itself plus the body but never the type tag, so a length backpatch is
// uncommitted-size - frame-start - kFrameTag.
constexpr size_t kFrameTag = 1;  // leading message-type byte
constexpr size_t kInt16 = 2;     // a big-endian int16 wire field
constexpr size_t kInt32 = 4;     // a big-endian int32 wire field
constexpr size_t kFrameHeader = kFrameTag + kInt32;  // type byte + length

constexpr size_t kMaxShortMessage = 30000;
constexpr size_t kMaxCopyColumns =
  (kMaxShortMessage - kInt32 - 1 - kInt16) / kInt16;

bool HasNul(std::string_view value) {
  const auto* data = value.data();
  const auto size = value.size();
  if (size > 2 * sizeof(uint64_t)) {
    return value.find('\0') != std::string_view::npos;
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
  sdb::pg::CheckColumnCount(columns, kMaxCopyColumns);
}

void WriteDataChunk(message::Buffer& out, const duckdb::DataChunk& chunk,
                    sdb::pg::ChunkSerializer& serializer,
                    sdb::pg::SerializationContext& context, duckdb::idx_t begin,
                    duckdb::idx_t end) {
  sdb::pg::CheckColumnCount(chunk.ColumnCount());
  serializer.Write(out, context, chunk, begin, end,
                   {.tag = PQ_MSG_DATA_ROW, .field_count = true});
}

template<RowEncoding Encoding>
void WriteCopyChunk(message::Buffer& out, const duckdb::DataChunk& chunk,
                    sdb::pg::ChunkSerializer& serializer,
                    sdb::pg::SerializationContext& context,
                    bool binary_header) {
  sdb::pg::CheckColumnCount(chunk.ColumnCount());
  if constexpr (Encoding == RowEncoding::CopyBinary) {
    serializer.Write(
      out, context, chunk, 0, chunk.size(),
      {
        .tag = PQ_MSG_COPY_DATA,
        .field_count = true,
        .first = binary_header ? sdb::pg::kPgCopyHeader : std::string_view{},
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
  message::Buffer&, const duckdb::DataChunk&, sdb::pg::ChunkSerializer&,
  sdb::pg::SerializationContext&, bool);
template void WriteCopyChunk<RowEncoding::CopyText>(
  message::Buffer&, const duckdb::DataChunk&, sdb::pg::ChunkSerializer&,
  sdb::pg::SerializationContext&, bool);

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
                              sdb::pg::kPgCopyHeader.size());
  w.Write(sdb::pg::kPgCopyHeader);
  w.Commit(false);
  head.SetBegin(head.GetBegin() + kFrameHeader);
  first.bytes -= kFrameHeader;
}

void WriteCopyHeader(message::Buffer& out,
                     std::span<const duckdb::Identifier> names,
                     sdb::pg::SerializationContext& context,
                     const duckdb::CopyFormatOptions& options) {
  message::Writer w{out};
  const auto start = w.Written();
  auto* prefix = w.Alloc(kFrameHeader);
  auto* const writer = std::exchange(context.writer, &w);
  sdb::connector::SerializeCopyHeader(context, options, names);
  context.writer = writer;
  prefix[0] = PQ_MSG_COPY_DATA;
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(w.Written() - start - kFrameTag));
  w.Commit(false);
}

void WriteCopyBinaryFooter(message::Buffer& out, bool binary_header) {
  message::Writer w{out};
  const auto start = w.Written();
  auto* prefix = w.Alloc(kFrameHeader);
  if (binary_header) {
    w.Write(sdb::pg::kPgCopyHeader);
  }
  absl::big_endian::Store16(w.Alloc(kInt16), sdb::pg::kPgCopyTrailer);
  prefix[0] = PQ_MSG_COPY_DATA;
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(w.Written() - start - kFrameTag));
  w.Commit(false);
}

void WriteCopyDone(message::Buffer& out) {
  message::Writer w{out};
  auto* data = w.Alloc(kFrameHeader);
  data[0] = PQ_MSG_COPY_DONE;
  absl::big_endian::Store32(data + kFrameTag, kInt32);
  w.Commit(false);
}

namespace {

template<typename Body>
void WriteFrame(message::Buffer& out, char type, Body&& body) {
  message::Writer w{out};
  const auto start = w.Written();
  auto* prefix = w.Alloc(kFrameHeader);
  std::forward<Body>(body)(w);
  prefix[0] = static_cast<uint8_t>(type);
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(w.Written() - start - kFrameTag));
  w.Commit(false);
}

template<typename Body>
void WriteUntypedFrame(message::Buffer& out, Body&& body) {
  message::Writer w{out};
  const auto start = w.Written();
  auto* prefix = w.Alloc(kInt32);
  std::forward<Body>(body)(w);
  absl::big_endian::Store32(prefix, static_cast<int32_t>(w.Written() - start));
  w.Commit(false);
}

}  // namespace

void WriteSslRequest(message::Buffer& out) {
  WriteUntypedFrame(out, [](message::Writer& w) {
    absl::big_endian::Store32(w.Alloc(kInt32), NEGOTIATE_SSL_CODE);
  });
}

void WriteStartupMessage(
  message::Buffer& out,
  std::span<const std::pair<std::string_view, std::string_view>> parameters) {
  WriteUntypedFrame(out, [&](message::Writer& w) {
    absl::big_endian::Store32(w.Alloc(kInt32), PG_PROTOCOL_LATEST);
    for (const auto& [name, value] : parameters) {
      w.Write(name);
      w.Write(kNull);
      w.Write(value);
      w.Write(kNull);
    }
    w.Write(kNull);
  });
}

void WriteQuery(message::Buffer& out, std::string_view query) {
  WriteFrame(out, PQ_MSG_QUERY, [&](message::Writer& w) {
    w.Write(query);
    w.Write(kNull);
  });
}

void WritePasswordMessage(message::Buffer& out, std::string_view password) {
  WriteFrame(out, PQ_MSG_PASSWORD_MESSAGE, [&](message::Writer& w) {
    w.Write(password);
    w.Write(kNull);
  });
}

void WriteSaslInitialResponse(message::Buffer& out, std::string_view mechanism,
                              std::string_view data) {
  WriteFrame(out, PQ_MSG_SASL_INITIAL_RESPONSE, [&](message::Writer& w) {
    w.Write(mechanism);
    w.Write(kNull);
    absl::big_endian::Store32(w.Alloc(kInt32),
                              static_cast<int32_t>(data.size()));
    w.Write(data);
  });
}

void WriteSaslResponse(message::Buffer& out, std::string_view data) {
  WriteFrame(out, PQ_MSG_SASL_RESPONSE,
             [&](message::Writer& w) { w.Write(data); });
}

void WriteCopyData(message::Buffer& out, std::string_view data) {
  WriteFrame(out, PQ_MSG_COPY_DATA, [&](message::Writer& w) { w.Write(data); });
}

void WriteParameterStatus(message::Buffer& out, std::string_view name,
                          std::string_view value) {
  message::Writer w{out};
  const auto start = w.Written();
  auto* prefix = w.Alloc(kFrameHeader);
  WriteCString(w, name);
  WriteCString(w, value);
  prefix[0] = PQ_MSG_PARAMETER_STATUS;
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(w.Written() - start - kFrameTag));
  w.Commit(false);
}

void WriteRowDescription(message::Buffer& out, duckdb::ClientContext& context,
                         std::span<const duckdb::LogicalType> types,
                         std::span<const duckdb::Identifier> names,
                         std::span<const sdb::pg::VarFormat> formats) {
  sdb::pg::CheckColumnCount(types.size());
  message::Writer w{out};
  const auto num_fields = static_cast<uint16_t>(types.size());
  const auto start = w.Written();
  auto* prefix = w.Alloc(kFrameHeader + kInt16);
  const auto default_format =
    formats.empty() ? sdb::pg::VarFormat::Text : formats[0];
  for (uint16_t i = 0; i < num_fields; ++i) {
    WriteCString(w, names[i].GetIdentifierName());
    const auto type_info = sdb::pg::Logical2Pg(types[i]);
    const auto format = i < formats.size() ? formats[i] : default_format;
    WriteBigEndian(w, uint32_t{0}, int16_t{0}, sdb::pg::WireOid(type_info.oid),
                   type_info.typlen, type_info.typmod,
                   std::to_underlying(format));
  }
  prefix[0] = PQ_MSG_ROW_DESCRIPTION;
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(w.Written() - start - kFrameTag));
  absl::big_endian::Store16(prefix + kFrameHeader, num_fields);
  w.Commit(false);
}

void WriteCommandComplete(message::Buffer& out, const sdb::pg::CommandTag& tag,
                          uint64_t rows) {
  message::Writer w{out};
  const auto start = w.Written();
  auto* prefix = w.Alloc(kFrameHeader);
  w.Write(tag.tag);
  if (tag.rowcount) {
    // PG appends the affected/returned count straight into the frame: " 0 <n>"
    // for INSERT (the legacy oid field, always 0), " <n>" for the rest.
    w.Write(sdb::pg::kIntStrMaxLen + 3, [&](auto* data) {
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
  prefix[0] = PQ_MSG_COMMAND_COMPLETE;
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(w.Written() - start - kFrameTag));
  w.Commit(false);
}

namespace {

size_t ErrorPosition(std::string_view query, uint32_t offset) {
  if (query.empty()) {
    return size_t{offset} + 1;
  }
  query = query.substr(0, offset);
  return absl::c_count_if(
           query,
           [](char c) { return (static_cast<uint8_t>(c) & 0xC0) != 0x80; }) +
         1;
}

std::string_view FileName(std::string_view path) {
  const auto slash = path.rfind('/');
  return slash == std::string_view::npos ? path : path.substr(slash + 1);
}

std::string RoutineName(std::string_view function) {
  static constexpr std::string_view kAnonymous = "(anonymous namespace)::";
  std::string name;
  for (size_t start = 0;;) {
    const auto anonymous = function.find(kAnonymous, start);
    if (anonymous == std::string_view::npos) {
      name.append(function.substr(start));
      break;
    }
    name.append(function.substr(start, anonymous - start));
    start = anonymous + kAnonymous.size();
  }
  static constexpr std::string_view kOperator = "::operator";
  int depth = 0;
  size_t begin = 0;
  size_t end = name.size();
  for (size_t i = 0; i < name.size() && end == name.size(); ++i) {
    if (depth == 0 && std::string_view{name}.substr(i).starts_with(kOperator)) {
      i += kOperator.size();
      if (std::string_view{name}.substr(i).starts_with("()")) {
        i += 2;
      }
      i = std::min(name.find('(', i), name.size());
      end = i;
    } else if (name[i] == '<') {
      ++depth;
    } else if (name[i] == '>') {
      --depth;
    } else if (name[i] == '(' && depth == 0) {
      end = i;
    } else if (name[i] == ' ' && depth == 0) {
      begin = i + 1;
    }
  }
  return name.substr(begin, end - begin);
}

}  // namespace

void WriteDiagnostic(message::Buffer& out, char type, std::string_view severity,
                     const irs::pg::SqlErrorData& data,
                     std::string_view query = {}) {
  message::Writer w{out};
  char sql_state[sdb::pg::kSqlStateSize];
  sdb::pg::UnpackSqlState(sql_state, data.errcode);
  const auto start = w.Written();
  auto* prefix = w.Alloc(kFrameHeader);
  WriteNoticeField(w, 'S', severity);
  WriteNoticeField(w, 'V', severity);
  WriteNoticeField(w, 'C', {sql_state, sdb::pg::kSqlStateSize});
  WriteNoticeField(w, 'M', data.errmsg);
  if (!data.errdetail.empty()) {
    WriteNoticeField(w, 'D', data.errdetail);
  }
  if (!data.errhint.empty()) {
    WriteNoticeField(w, 'H', data.errhint);
  }
  if (!data.context.empty()) {
    WriteNoticeField(w, 'W', data.context);
  }
  if (data.location.IsValid()) {
    WriteNoticeField(w, 'P',
                     absl::StrCat(ErrorPosition(query, data.location.offset)));
  }
  for (const auto& [tag, name] :
       {std::pair{'s', &data.schema_name}, std::pair{'t', &data.table_name},
        std::pair{'c', &data.column_name}, std::pair{'d', &data.datatype_name},
        std::pair{'n', &data.constraint_name}}) {
    if (!name->empty()) {
      WriteNoticeField(w, tag, *name);
    }
  }
  if (data.source.line() != 0) {
    WriteNoticeField(w, 'F', FileName(data.source.file_name()));
    WriteNoticeField(w, 'L', absl::StrCat(data.source.line()));
    WriteNoticeField(w, 'R', RoutineName(data.source.function_name()));
  }
  w.Write(kNull);
  prefix[0] = static_cast<uint8_t>(type);
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(w.Written() - start - kFrameTag));
  w.Commit(false);
}

irs::pg::SqlErrorData ParseErrorResponse(std::string_view body) {
  irs::pg::SqlErrorData error;
  error.errcode = ERRCODE_INTERNAL_ERROR;
  while (body.size() > 1) {
    const char field = body.front();
    body.remove_prefix(1);
    const auto end = body.find('\0');
    const auto value = body.substr(0, end);
    body.remove_prefix(end == std::string_view::npos ? body.size() : end + 1);
    switch (field) {
      case 'C':
        if (value.size() == 5) {
          error.errcode =
            MAKE_SQLSTATE(value[0], value[1], value[2], value[3], value[4]);
        }
        break;
      case 'M':
        error.errmsg = value;
        break;
      case 'D':
        error.errdetail = value;
        break;
      case 'H':
        error.errhint = value;
        break;
      case 'W':
        error.context = value;
        break;
      default:
        break;
    }
  }
  return error;
}

void WriteErrorResponse(message::Buffer& out,
                        const irs::pg::SqlErrorData& error,
                        std::string_view query) {
  WriteDiagnostic(out, PQ_MSG_ERROR_RESPONSE, "ERROR", error, query);
}

void WriteFatalResponse(message::Buffer& out,
                        const irs::pg::SqlErrorData& error) {
  WriteDiagnostic(out, PQ_MSG_ERROR_RESPONSE, "FATAL", error);
}

namespace {

std::string_view NoticeSeverity(irs::pg::NoticeLevel level) {
  switch (level) {
    case irs::pg::NoticeLevel::Notice:
      return "NOTICE";
    case irs::pg::NoticeLevel::Warning:
      return "WARNING";
    case irs::pg::NoticeLevel::Info:
      return "INFO";
  }
  SDB_UNREACHABLE();
}

}  // namespace

void WriteNoticeResponse(message::Buffer& out,
                         const irs::pg::SqlErrorData& notice,
                         irs::pg::NoticeLevel level) {
  WriteDiagnostic(out, PQ_MSG_NOTICE_RESPONSE, NoticeSeverity(level), notice);
}

void WriteEmptyFrame(message::Buffer& out, char type) {
  message::Writer w{out};
  auto* data = w.Alloc(kFrameHeader);
  data[0] = static_cast<uint8_t>(type);
  absl::big_endian::Store32(data + kFrameTag, kInt32);
  w.Commit(false);
}

void WriteParameterDescription(message::Buffer& out,
                               std::span<const uint64_t> oids) {
  sdb::pg::CheckParameterCount(oids.size());
  message::Writer w{out};
  const auto count = static_cast<uint16_t>(oids.size());
  auto* prefix = w.Alloc(kFrameHeader + kInt16);
  prefix[0] = PQ_MSG_PARAMETER_DESCRIPTION;
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(kInt32 + kInt16 + kInt32 * count));
  absl::big_endian::Store16(prefix + kFrameHeader, count);
  for (const auto oid : oids) {
    absl::big_endian::Store32(w.Alloc(kInt32), sdb::pg::WireOid(oid));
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

void WriteNegotiateProtocolVersion(
  message::Buffer& out, int32_t protocol_version,
  std::span<const std::string> unrecognized_options) {
  message::Writer w{out};
  const auto start = w.Written();
  auto* prefix = w.Alloc(kFrameHeader + kInt32);
  absl::big_endian::Store32(prefix + kFrameHeader, protocol_version);
  absl::big_endian::Store32(w.Alloc(kInt32),
                            static_cast<int32_t>(unrecognized_options.size()));
  for (const auto& option : unrecognized_options) {
    WriteCString(w, option);
  }
  prefix[0] = PQ_MSG_NEGOTIATE_PROTOCOL_VERSION;
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(w.Written() - start - kFrameTag));
  w.Commit(false);
}

}  // namespace sdb::network::pg
