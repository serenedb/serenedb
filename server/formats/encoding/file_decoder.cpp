////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/encoding/file_decoder.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {
namespace {

constexpr idx_t LONGEST_SEQUENCE = 4;

}  // namespace

CSVEncoder::CSVEncoder(ClientContext& context_p, std::string_view name,
                       idx_t buffer_size)
  : encoding_name(name), context(context_p) {
  const auto* const found = FindNamedEncoding(name);
  if (!found) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("The CSV Reader does not support the encoding: \"", name,
              "\"\nThe currently supported encodings are: \n",
              absl::StrJoin(kNamedEncodings, "",
                            [](std::string* out, const NamedEncoding& each) {
                              absl::StrAppend(out, "*  ", each.name, "\n");
                            })));
  }
  encoding = found->encoding;
  if (encoding) {
    input_capacity = std::max(buffer_size - buffer_size % 2, LONGEST_SEQUENCE);
    input = irs::MakeTrackedArrayForOverwrite<char>(input_capacity);
  }
}

void CSVEncoder::Reset() {
  last_buffer = false;
  rest_size = 0;
  input_size = 0;
  input_pos = 0;
}

void CSVEncoder::Decode(char* output, idx_t& written, idx_t output_size) {
  const auto room = output_size - written;
  const auto result =
    DecodeToUtf8(*encoding, input.get() + input_pos, input_size - input_pos,
                 output + written, room);
  input_pos += result.read;
  written += result.written;
  switch (result.status) {
    case Utf8DecodeStatus::DONE:
      return;
    case Utf8DecodeStatus::INCOMPLETE:
      if (!last_buffer || written == output_size) {
        return;
      }
      break;
    case Utf8DecodeStatus::FULL: {
      const auto fit = room - result.written;
      if (fit == 0) {
        return;
      }
      char utf8[LONGEST_SEQUENCE];
      const auto next =
        DecodeToUtf8(*encoding, input.get() + input_pos, input_size - input_pos,
                     utf8, sizeof(utf8));
      D_ASSERT(next.written > fit);
      memcpy(output + written, utf8, fit);
      memcpy(rest, utf8 + fit, next.written - fit);
      rest_size = static_cast<uint8_t>(next.written - fit);
      written = output_size;
      input_pos += next.read;
      return;
    }
    case Utf8DecodeStatus::INVALID:
      break;
  }
  const bool utf32 =
    encoding == TextEncoding::UTF32_LE || encoding == TextEncoding::UTF32_BE;
  const char* reason = result.status != Utf8DecodeStatus::INVALID
                         ? "incomplete character at the end of the input"
                       : utf32 ? "invalid UTF-32 code point"
                               : "invalid UTF-16 code unit";
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                  ERR_MSG(utf32 ? "File is not utf-32 encoded"
                                : "File is not utf-16 encoded"),
                  ERR_DETAIL(reason));
}

idx_t CSVEncoder::Encode(FileHandle& file_handle_input, char* output,
                         idx_t output_size) {
  idx_t written = rest_size;
  memcpy(output, rest, rest_size);
  rest_size = 0;
  if (input_pos != input_size) {
    Decode(output, written, output_size);
  }
  while (written < output_size) {
    const auto start = written;
    const auto carried = input_size - input_pos;
    memmove(input.get(), input.get() + input_pos, carried);
    const auto read = static_cast<idx_t>(file_handle_input.Read(
      context, input.get() + carried, input_capacity - carried));
    input_pos = 0;
    input_size = carried + read;
    last_buffer = read == 0;
    Decode(output, written, output_size);
    if (written == start && last_buffer) {
      break;
    }
  }
  return written;
}

}  // namespace duckdb
