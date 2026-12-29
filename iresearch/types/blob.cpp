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

#include "iresearch/types/blob.hpp"

#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "simdutf.h"

namespace duckdb {

bool IsRegularCharacter(data_t c) {
  return c >= 32 && c <= 126 && c != '\\' && c != '\'' && c != '"';
}

idx_t Blob::GetStringSize(string_t blob) {
  auto data = const_data_ptr_cast(blob.GetData());
  auto len = blob.GetSize();
  idx_t str_len = 0;
  for (idx_t i = 0; i < len; i++) {
    if (IsRegularCharacter(data[i])) {
      // ascii characters are rendered as-is
      str_len++;
    } else {
      // non-ascii characters are rendered as hexadecimal (e.g. \x00)
      str_len += 4;
    }
  }
  return str_len;
}

void Blob::ToString(string_t blob, char* output) {
  auto data = const_data_ptr_cast(blob.GetData());
  auto len = blob.GetSize();
  idx_t str_idx = 0;
  for (idx_t i = 0; i < len; i++) {
    if (IsRegularCharacter(data[i])) {
      // ascii characters are rendered as-is
      output[str_idx++] = UnsafeNumericCast<char>(data[i]);
    } else {
      // non-ascii characters are rendered as hexadecimal (e.g. \x00)
      output[str_idx++] = '\\';
      output[str_idx++] = 'x';
      absl::BytesToHexStringInternal<true>(data + i, output + str_idx, 1);
      str_idx += 2;
    }
  }
  D_ASSERT(str_idx == GetStringSize(blob));
}

std::string Blob::ToString(string_t blob) {
  auto str_len = GetStringSize(blob);
  auto buffer = std::make_unique_for_overwrite<char[]>(str_len);
  Blob::ToString(blob, buffer.get());
  return std::string(buffer.get(), str_len);
}

void Blob::ToHex(std::string_view blob, char* output) {
  *output++ = '\\';
  *output++ = 'x';
  absl::BytesToHexStringInternal(
    reinterpret_cast<const unsigned char*>(blob.data()), output, blob.size());
}

static std::string BlobTextError(string_t str, const TextParsed& parsed) {
  switch (parsed.failure) {
    case TextFailure::UNTERMINATED:
      return absl::StrCat(
        "Invalid hex escape code encountered in string -> blob conversion of "
        "string \"",
        str.AsView(), "\": unterminated escape code at end of blob");
    case TextFailure::ESCAPE:
      return absl::StrCat(
        "Invalid hex escape code encountered in string -> blob conversion of "
        "string \"",
        str.AsView(),
        "\": ", std::string_view(str.GetData() + parsed.position, 4));
    default:
      return absl::StrCat(
        "Invalid byte encountered in STRING -> BLOB conversion of string \"",
        str.AsView(),
        "\". All non-ascii characters must be escaped with hex codes (e.g. "
        "\\xAA)");
  }
}

bool Blob::TryGetBlobSize(string_t str, idx_t& str_len,
                          CastParameters& parameters) {
  str_len = 0;
  const auto parsed = TextParse::BlobSize<TextForm::DuckDB>(
    str.GetData(), str.GetSize(), str_len);
  if (parsed.Ok()) {
    return true;
  }
  HandleCastError::AssignError(BlobTextError(str, parsed), parameters,
                               ERRCODE_INVALID_TEXT_REPRESENTATION);
  return false;
}

idx_t Blob::GetBlobSize(string_t str, CastParameters& parameters) {
  idx_t str_len;
  auto result = Blob::TryGetBlobSize(str, str_len, parameters);
  if (!result) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Blob::TryGetBlobSize failed but no exception was thrown!?"));
  }
  return str_len;
}

void Blob::ToBlob(string_t str, data_ptr_t output) {
  idx_t written = 0;
  const auto parsed = TextParse::Blob<TextForm::DuckDB>(
    str.GetData(), str.GetSize(), char_ptr_cast(output), written);
  if (!parsed.Ok()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG(BlobTextError(str, parsed)));
  }
}

bool Blob::TryToBlob(string_t str, data_ptr_t output, idx_t& size,
                     CastParameters& parameters) {
  size = 0;
  const auto parsed = TextParse::Blob<TextForm::DuckDB>(
    str.GetData(), str.GetSize(), char_ptr_cast(output), size);
  if (parsed.Ok()) {
    return true;
  }
  HandleCastError::AssignError(BlobTextError(str, parsed), parameters,
                               ERRCODE_INVALID_TEXT_REPRESENTATION);
  return false;
}

std::string Blob::ToBlob(string_t str) {
  CastParameters parameters;
  return Blob::ToBlob(str, parameters);
}

std::string Blob::ToBlob(string_t str, CastParameters& parameters) {
  std::string result;
  result.resize_and_overwrite(GetBlobSize(str, parameters),
                              [](char*, size_t n) { return n; });
  Blob::ToBlob(str, data_ptr_cast(result.data()));
  return result;
}

std::string Blob::ToBase64(string_t blob) {
  std::string result;
  result.resize_and_overwrite(Blob::ToBase64Size(blob),
                              [&](char* data, size_t size) {
                                Blob::ToBase64(blob, data);
                                return size;
                              });
  return result;
}

idx_t Blob::ToBase64Size(string_t blob) {
  // every 4 characters in base64 encode 3 bytes, plus (potential) padding at
  // the end
  auto input_size = blob.GetSize();
  return ((input_size + 2) / 3) * 4;
}

void Blob::ToBase64(string_t blob, char* output) {
  simdutf::binary_to_base64(blob.GetData(), blob.GetSize(), output,
                            simdutf::base64_default);
}

static bool TryFromBase64(string_t str, char* output, size_t& output_size) {
  const auto capacity = output_size;
  auto result = simdutf::base64_to_binary_safe(
    str.GetData(), str.GetSize(), output, output_size, simdutf::base64_default,
    simdutf::last_chunk_handling_options::strict);
  if (result.error == simdutf::error_code::BASE64_EXTRA_BITS) {
    output_size = capacity;
    result = simdutf::base64_to_binary_safe(
      str.GetData(), str.GetSize(), output, output_size,
      simdutf::base64_default, simdutf::last_chunk_handling_options::loose);
  }
  return result.error == simdutf::error_code::SUCCESS;
}

std::string Blob::FromBase64(string_t blob) {
  std::string result;
  bool success = false;
  result.resize_and_overwrite(FromBase64Size(blob),
                              [&](char* data, size_t size) {
                                success = TryFromBase64(blob, data, size);
                                return success ? size : 0;
                              });
  if (!success) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("Could not decode string \"", blob.AsView(), "\" as base64"));
  }
  return result;
}

idx_t Blob::FromBase64Size(string_t str) {
  return simdutf::maximal_binary_length_from_base64(str.GetData(),
                                                    str.GetSize());
}

idx_t Blob::FromBase64(string_t str, data_ptr_t output, idx_t output_size) {
  size_t decoded_size = output_size;
  if (!TryFromBase64(str, char_ptr_cast(output), decoded_size)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("Could not decode string \"", str.AsView(), "\" as base64"));
  }
  return decoded_size;
}

}  // namespace duckdb
