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

#include <absl/base/internal/endian.h>
#include <absl/strings/str_format.h>

#include <array>
#include <iresearch/common/text_parse.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/pg/types/cast.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/pg/types/tid.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <optional>

namespace irs::pg {
namespace {

constexpr int kOffsetBits = 16;

template<typename T>
std::optional<size_t> NumberEnd(std::string_view text, T& value) {
  const auto parsed =
    duckdb::TextParse::IntegerPrefix(text.data(), text.size(), value);
  if (parsed.Ok()) {
    return parsed.position;
  }
  if (parsed.failure == duckdb::TextFailure::SYNTAX) {
    value = 0;
    return 0;
  }
  return std::nullopt;
}

bool TidToText(duckdb::Vector& source, duckdb::Vector& result,
               duckdb::idx_t count, duckdb::CastParameters&) {
  auto& heap = duckdb::StringVector::GetStringHeap(result);
  duckdb::UnaryExecutor::Execute<int64_t, duckdb::string_t>(
    source, result, count, [&](int64_t tid) {
      char buffer[kTidBufferSize];
      return heap.AddString(buffer, WriteTid(tid, buffer));
    });
  return true;
}

}  // namespace

std::optional<irs::pg::SqlErrorData> TryParseTid(std::string_view text,
                                                 int64_t& tid) {
  const auto error = [&] {
    return SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("invalid input syntax for type tid: \"", text, "\""));
  };
  std::array<size_t, 2> coords{};
  size_t found = 0;
  for (size_t i = 0;
       i != text.size() && found != coords.size() && text[i] != ')'; ++i) {
    if (text[i] == ',' || (text[i] == '(' && found == 0)) {
      coords[found++] = i + 1;
    }
  }
  if (found != coords.size()) {
    return error();
  }
  int64_t block = 0;
  const auto block_text = text.substr(coords[0]);
  const auto block_end = NumberEnd(block_text, block);
  if (!block_end || *block_end == block_text.size() ||
      block_text[*block_end] != ',' ||
      block < std::numeric_limits<int32_t>::min() ||
      block > std::numeric_limits<uint32_t>::max()) {
    return error();
  }
  uint16_t offset = 0;
  const auto offset_text = text.substr(coords[1]);
  const auto offset_end = NumberEnd(offset_text, offset);
  if (!offset_end || *offset_end == offset_text.size() ||
      offset_text[*offset_end] != ')') {
    return error();
  }
  tid = (static_cast<int64_t>(static_cast<uint32_t>(block)) << kOffsetBits) |
        static_cast<int64_t>(offset);
  return std::nullopt;
}

size_t WriteTid(int64_t tid, char* buffer) {
  return static_cast<size_t>(absl::SNPrintF(
    buffer, kTidBufferSize, "(%u,%u)",
    static_cast<uint32_t>(tid >> kOffsetBits),
    static_cast<uint32_t>(tid & std::numeric_limits<uint16_t>::max())));
}

std::optional<int64_t> TidRecv(std::string_view bytes,
                               std::optional<SqlErrorData>& error) {
  if (bytes.size() < kTidBytes) {
    error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                           ERR_MSG("insufficient data left in message"));
    return std::nullopt;
  }
  if (bytes.size() != kTidBytes) {
    return std::nullopt;
  }
  const auto block = absl::big_endian::Load32(bytes.data());
  const auto offset = absl::big_endian::Load16(bytes.data() + sizeof(block));
  return (static_cast<int64_t>(block) << kOffsetBits) | offset;
}

void TidSend(int64_t tid, uint8_t* buffer) {
  absl::big_endian::Store32(buffer, static_cast<uint32_t>(tid >> kOffsetBits));
  absl::big_endian::Store16(
    buffer + sizeof(uint32_t),
    static_cast<uint16_t>(tid & std::numeric_limits<uint16_t>::max()));
}

void RegisterTid(duckdb::CastFunctionSet& casts) {
  ReplaceTextInput(casts, TID(), TextInputCast<int64_t, TryParseTid>);
  casts.RegisterCastFunction(TID(), duckdb::LogicalType::VARCHAR, TidToText);
}

}  // namespace irs::pg
