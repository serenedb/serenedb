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

#include "connector/functions/string.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <fast_float/fast_float.h>
#include <re2/re2.h>
#include <simdutf.h>
#include <util/utf.h>
#include <zlib.h>

#include <algorithm>
#include <array>
#include <bit>
#include <iresearch/common/string_util.hpp>
#include <iresearch/common/text_parse.hpp>
#include <iresearch/common/types/bit.hpp>
#include <iresearch/common/types/blob.hpp>
#include <iresearch/common/vector_operations/binary_executor.hpp>
#include <iresearch/common/vector_operations/generic_executor.hpp>
#include <iresearch/common/vector_operations/variadic_executor.hpp>
#include <iresearch/execution/expression_executor_state.hpp>
#include <iresearch/formats/copy_fields.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/scalar/regexp.hpp>
#include <iresearch/function/scalar/string_common.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/parser/keyword_helper.hpp>
#include <iresearch/pg/encoding.hpp>
#include <iresearch/pg/serialize.hpp>
#include <iresearch/pg/types/bytea.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/utils/crypto_hash.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/utf8_utils.hpp>
#include <limits>
#include <optional>

#include "connector/common.hpp"
#include "iresearch/utils/utf8_utils.hpp"
#include "pg/catalog/oids.hpp"
#include "pg/sql_utils.hpp"

namespace sdb::connector {
namespace {

template<int DigitBits>
uint64_t EightDigits(uint64_t bits) {
  constexpr auto kDigits = [](int count, uint64_t copies) {
    return ((uint64_t{1} << count * DigitBits) - 1) * copies;
  };
  bits &= kDigits(8, 1);
  bits = (bits | bits << (32 - 4 * DigitBits)) & kDigits(4, 0x0000000100000001);
  bits = (bits | bits << (16 - 2 * DigitBits)) & kDigits(2, 0x0001000100010001);
  bits = (bits | bits << (8 - DigitBits)) & kDigits(1, 0x0101010101010101);
  return bits | 0x3030303030303030;
}

template<typename T, int DigitBits>
void ToDigitsFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                      duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<T, duckdb::string_t>(
    args.data[0], result, args.size(), [&](T value) -> duckdb::string_t {
      uint64_t bits = static_cast<std::make_unsigned_t<T>>(value);
      const auto size =
        std::max((std::bit_width(bits) + DigitBits - 1) / DigitBits, 1);
      std::array<char, 64> digits;
      auto* const end = digits.data() + digits.size();
      auto* out = end;
      do {
        out -= sizeof(uint64_t);
        absl::big_endian::Store64(out, EightDigits<DigitBits>(bits));
        bits >>= 8 * DigitBits;
      } while (bits != 0);
      return duckdb::StringVector::AddString(result, end - size, size);
    });
}

// get_byte(bytea, offset) -> integer -- ported from PgGetByte
void BlobPositionFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                          duckdb::Vector& result) {
  duckdb::BinaryExecutor::Execute<duckdb::string_t, duckdb::string_t, int64_t>(
    args.data[0], args.data[1], result, args.size(),
    [](const duckdb::string_t& data,
       const duckdb::string_t& search) -> int64_t {
      const auto location = duckdb::FindStrInStr(data, search);
      return location == duckdb::DConstants::INVALID_INDEX
               ? 0
               : static_cast<int64_t>(location) + 1;
    });
}

void BitPositionFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                         duckdb::Vector& result) {
  duckdb::BinaryExecutor::Execute<duckdb::string_t, duckdb::string_t, int64_t>(
    args.data[0], args.data[1], result, args.size(),
    [](const duckdb::string_t& data, const duckdb::string_t& search) {
      return static_cast<int64_t>(duckdb::Bit::BitPosition(search, data));
    });
}

void GetByteFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                     duckdb::Vector& result) {
  duckdb::BinaryExecutor::Execute<duckdb::string_t, int32_t, int32_t>(
    args.data[0], args.data[1], result, args.size(),
    [](const duckdb::string_t& data, int32_t offset) -> int32_t {
      if (offset < 0 || offset >= static_cast<int32_t>(data.GetSize())) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
                        ERR_MSG("index ", offset, " out of valid range, 0..",
                                static_cast<int32_t>(data.GetSize()) - 1));
      }
      return static_cast<uint8_t>(data.GetData()[offset]);
    });
}

// set_byte(bytea, offset, value) -> bytea -- ported from PgSetByte
void SetByteFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                     duckdb::Vector& result) {
  duckdb::TernaryExecutor::Execute<duckdb::string_t, int32_t, int32_t,
                                   duckdb::string_t>(
    args.data[0], args.data[1], args.data[2], result,
    [&](const duckdb::string_t& data, int32_t offset,
        int32_t value) -> duckdb::string_t {
      if (offset < 0 || offset >= static_cast<int32_t>(data.GetSize())) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
                        ERR_MSG("index ", offset, " out of valid range, 0..",
                                static_cast<int32_t>(data.GetSize()) - 1));
      }
      auto target = duckdb::StringVector::EmptyString(result, data.GetSize());
      auto out = target.GetDataWriteable();
      memcpy(out, data.GetData(), data.GetSize());
      out[offset] = static_cast<char>(value & 0xff);
      target.Finalize();
      return target;
    });
}

// get_bit(bytea, offset) -> integer -- ported from PgGetBit
void GetBitFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  duckdb::BinaryExecutor::Execute<duckdb::string_t, int64_t, int32_t>(
    args.data[0], args.data[1], result, args.size(),
    [](const duckdb::string_t& data, int64_t bit_offset) -> int32_t {
      if (bit_offset < 0 ||
          bit_offset >= static_cast<int64_t>(data.GetSize()) * 8) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
          ERR_MSG("index ", bit_offset, " out of valid range, 0..",
                  static_cast<int64_t>(data.GetSize()) * 8 - 1));
      }
      int64_t byte_idx = bit_offset / 8;
      int bit_idx = static_cast<int>(bit_offset % 8);
      return (static_cast<uint8_t>(data.GetData()[byte_idx]) >> bit_idx) & 1;
    });
}

// set_bit(bytea, offset, value) -> bytea -- ported from PgSetBit
void SetBitFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  duckdb::TernaryExecutor::Execute<duckdb::string_t, int64_t, int32_t,
                                   duckdb::string_t>(
    args.data[0], args.data[1], args.data[2], result,
    [&](const duckdb::string_t& data, int64_t bit_offset,
        int32_t value) -> duckdb::string_t {
      if (bit_offset < 0 ||
          bit_offset >= static_cast<int64_t>(data.GetSize()) * 8) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
          ERR_MSG("index ", bit_offset, " out of valid range, 0..",
                  static_cast<int64_t>(data.GetSize()) * 8 - 1));
      }
      if (value != 0 && value != 1) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("new bit must be 0 or 1"));
      }
      int64_t byte_idx = bit_offset / 8;
      int bit_idx = static_cast<int>(bit_offset % 8);
      auto target = duckdb::StringVector::EmptyString(result, data.GetSize());
      auto out = target.GetDataWriteable();
      memcpy(out, data.GetData(), data.GetSize());
      auto& byte = out[byte_idx];
      if (value) {
        byte |= (1 << bit_idx);
      } else {
        byte &= ~(1 << bit_idx);
      }
      target.Finalize();
      return target;
    });
}

struct LastEncoding {
  std::string name;
  int32_t encoding = -1;
};

int32_t Encoding(LastEncoding& last, const duckdb::string_t& name,
                 std::string_view role) {
  if (last.encoding < 0 || name.AsView() != last.name) {
    last.name = name.AsView();
    last.encoding = irs::pg::EncodingId(last.name);
    if (last.encoding < 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid ", role, " encoding name \"", last.name, "\""));
    }
  }
  return last.encoding;
}

[[noreturn]] void ThrowNoConversion(int32_t from, int32_t to) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                  ERR_MSG("default conversion function for encoding \"",
                          irs::pg::EncodingName(from), "\" to \"",
                          irs::pg::EncodingName(to), "\" does not exist"));
}

std::string ByteSequence(std::string_view bytes, size_t length) {
  std::string sequence;
  for (size_t i = 0; i != std::min({length, bytes.size(), size_t{8}}); ++i) {
    absl::StrAppendFormat(&sequence, "%s0x%02x", i == 0 ? "" : " ",
                          static_cast<unsigned char>(bytes[i]));
  }
  return sequence;
}

void CheckEncoding(int32_t encoding, std::string_view bytes) {
  if (encoding == pg::kUtf8Encoding) {
    if (!simdutf::validate_utf8_text(bytes.data(), bytes.size())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                      ERR_MSG(duckdb::CopyInvalidUtf8(bytes)));
    }
    return;
  }
  if (const auto end = bytes.find('\0'); end != std::string_view::npos) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                    ERR_MSG("invalid byte sequence for encoding \"",
                            irs::pg::EncodingName(encoding),
                            "\": ", ByteSequence(bytes.substr(end), 1)));
  }
}

void ConvertFromFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                         duckdb::Vector& result) {
  LastEncoding last;
  duckdb::BinaryExecutor::Execute<duckdb::string_t, duckdb::string_t,
                                  duckdb::string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](const duckdb::string_t& data,
        const duckdb::string_t& name) -> duckdb::string_t {
      const auto encoding = Encoding(last, name, "source");
      const auto bytes = data.AsView();
      switch (encoding) {
        case pg::kSqlAsciiEncoding:
          CheckEncoding(encoding, bytes);
          [[fallthrough]];
        case pg::kUtf8Encoding:
          CheckEncoding(pg::kUtf8Encoding, bytes);
          return duckdb::StringVector::CopyString(result, data);
        case pg::kLatin1Encoding: {
          CheckEncoding(encoding, bytes);
          auto text = duckdb::StringVector::EmptyString(
            result,
            simdutf::utf8_length_from_latin1(bytes.data(), bytes.size()));
          const auto written = simdutf::convert_latin1_to_utf8(
            bytes.data(), bytes.size(), text.GetDataWriteable());
          SDB_ASSERT(written == text.GetSize());
          text.Finalize();
          return text;
        }
        default:
          ThrowNoConversion(encoding, pg::kUtf8Encoding);
      }
    });
}

void ConvertToFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                       duckdb::Vector& result) {
  LastEncoding last;
  duckdb::BinaryExecutor::Execute<duckdb::string_t, duckdb::string_t,
                                  duckdb::string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](const duckdb::string_t& data,
        const duckdb::string_t& name) -> duckdb::string_t {
      const auto encoding = Encoding(last, name, "destination");
      switch (encoding) {
        case pg::kSqlAsciiEncoding:
        case pg::kUtf8Encoding:
          return duckdb::StringVector::CopyBlob(result, data);
        case pg::kLatin1Encoding: {
          const auto text = data.AsView();
          auto bytes = duckdb::StringVector::EmptyString(
            result, simdutf::latin1_length_from_utf8(text.data(), text.size()));
          if (const auto converted =
                simdutf::convert_utf8_to_latin1_with_errors(
                  text.data(), text.size(), bytes.GetDataWriteable());
              converted.error != simdutf::error_code::SUCCESS) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_UNTRANSLATABLE_CHARACTER),
              ERR_MSG(
                "character with byte sequence ",
                ByteSequence(text.substr(converted.count),
                             irs::utf8_utils::ClassifyLead(
                               static_cast<uint8_t>(text[converted.count]))
                               .claimed),
                " in encoding \"UTF8\" has no equivalent in encoding "
                "\"LATIN1\""));
          }
          bytes.Finalize();
          return bytes;
        }
        default:
          ThrowNoConversion(pg::kUtf8Encoding, encoding);
      }
    });
}

// pg_client_encoding() -> name -- ported from PgClientEncoding
void PgClientEncodingFunction(duckdb::DataChunk&, duckdb::ExpressionState&,
                              duckdb::Vector& result) {
  result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  duckdb::ConstantVector::GetData<duckdb::string_t>(result)[0] =
    duckdb::StringVector::AddString(result, "UTF8");
}

// quote_ident(text) -> text -- ported from QuoteIdentFunction
void QuoteIdentFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                        duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    args.data[0], result, args.size(),
    [&](const duckdb::string_t& input) -> duckdb::string_t {
      const auto str = input.AsView();
      if (!pg::RequiresQuotes(str)) {
        return input;
      }
      return duckdb::StringVector::AddString(
        result, duckdb::KeywordHelper::WriteQuotedAndEscaped(str, '"'));
    });
  duckdb::StringVector::AddHeapReference(result, args.data[0]);
}

// octet_length(text) -> int: byte length (DuckDB has it for BLOB/BIT, not
// VARCHAR)
void OctetLengthFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                         duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<duckdb::string_t, int64_t>(
    args.data[0], result, args.size(),
    [](const duckdb::string_t& input) -> int64_t {
      return static_cast<int64_t>(input.GetSize());
    });
}

std::unique_ptr<duckdb::FunctionData> EncodeBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto format = input.TryGetConstant(1);
  if (!format || (!format->IsNull() &&
                  !absl::c_linear_search(
                    std::array<std::string_view, 3>{"hex", "base64", "escape"},
                    duckdb::StringValue::Get(*format)))) {
    input.GetBoundFunction().SetFallible();
  }
  return nullptr;
}

// PG encode(bytea, format) -> text
void EncodeFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  duckdb::BinaryExecutor::Execute<duckdb::string_t, duckdb::string_t,
                                  duckdb::string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](const duckdb::string_t& data,
        const duckdb::string_t& fmt) -> duckdb::string_t {
      auto format = fmt.AsView();
      auto input = data.AsView();
      if (absl::EqualsIgnoreCase(format, "hex")) {
        auto target =
          duckdb::StringVector::EmptyString(result, input.size() * 2);
        absl::BytesToHexStringInternal(
          reinterpret_cast<const unsigned char*>(input.data()),
          target.GetDataWriteable(), input.size());
        target.Finalize();
        return target;
      }
      if (absl::EqualsIgnoreCase(format, "base64")) {
        constexpr size_t kLineBytes = 57;
        const auto lines = input.size() / kLineBytes;
        auto target = duckdb::StringVector::EmptyString(
          result, duckdb::Blob::ToBase64Size(data) + lines);
        auto* out = target.GetDataWriteable();
        for (size_t line = 0; line < lines; ++line) {
          const duckdb::string_t bytes{input.substr(0, kLineBytes)};
          duckdb::Blob::ToBase64(bytes, out);
          out += duckdb::Blob::ToBase64Size(bytes);
          *out++ = '\n';
          input.remove_prefix(kLineBytes);
        }
        duckdb::Blob::ToBase64(duckdb::string_t{input}, out);
        target.Finalize();
        return target;
      }
      if (absl::EqualsIgnoreCase(format, "escape")) {
        auto target = duckdb::StringVector::EmptyString(
          result,
          irs::pg::ByteaOutEscapeLength(input, irs::pg::ByteaEscape::Encode));
        irs::pg::ByteaOutEscape(target.GetDataWriteable(), input,
                                irs::pg::ByteaEscape::Encode);
        target.Finalize();
        return target;
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("unrecognized encoding: \"", format, "\""));
    });
}

// PG decode(text, format) -> bytea
void DecodeFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  duckdb::BinaryExecutor::Execute<duckdb::string_t, duckdb::string_t,
                                  duckdb::string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](const duckdb::string_t& data,
        const duckdb::string_t& fmt) -> duckdb::string_t {
      auto format = fmt.AsView();
      auto input = data.AsView();
      const auto read = [&](size_t capacity, auto&& parse) {
        auto target = duckdb::StringVector::EmptyString(result, capacity);
        duckdb::idx_t size = 0;
        const duckdb::TextParsed parsed =
          parse(target.GetDataWriteable(), size);
        if (!parsed.Ok()) {
          THROW_SQL_ERROR_FROM_DATA(irs::pg::ByteaInputError(input, parsed));
        }
        target.SetSizeAndFinalize(static_cast<uint32_t>(size), capacity);
        return target;
      };
      if (absl::EqualsIgnoreCase(format, "hex")) {
        return read(input.size() / 2, [&](char* out, duckdb::idx_t& size) {
          return duckdb::TextParse::HexBlob(input.data(), 0, input.size(), out,
                                            size);
        });
      }
      if (absl::EqualsIgnoreCase(format, "escape")) {
        return read(input.size(), [&](char* out, duckdb::idx_t& size) {
          return duckdb::TextParse::EscapeBlob(input.data(), input.size(), out,
                                               size);
        });
      }
      if (absl::EqualsIgnoreCase(format, "base64")) {
        auto blob = duckdb::Blob::FromBase64(data);
        return duckdb::StringVector::AddStringOrBlob(result, blob);
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("unrecognized encoding: \"", format, "\""));
    });
}

struct FormatPiece {
  std::string_view literal;
  char type = 0;
  bool left_align = false;
  int width = 0;
  duckdb::idx_t argument = 0;
  duckdb::idx_t width_argument = 0;
};

int32_t ParseFormatNumber(std::string_view digits) {
  int32_t value = 0;
  if (fast_float::from_chars(digits.data(), digits.data() + digits.size(),
                             value)
        .ec != std::errc{}) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("number is out of range"));
  }
  return value;
}

duckdb::idx_t ParseFormatPosition(std::string_view digits) {
  const auto position = ParseFormatNumber(digits);
  if (position == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("format specifies argument 0, but arguments are "
                            "numbered from 1"));
  }
  return static_cast<duckdb::idx_t>(position);
}

[[noreturn]] void ThrowUnterminatedFormat() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("unterminated format() type specifier"),
                  ERR_HINT("For a single \"%\" use \"%%\"."));
}

std::vector<FormatPiece> ParseFormat(std::string_view fmt,
                                     duckdb::idx_t arguments) {
  std::vector<FormatPiece> pieces;
  duckdb::idx_t next_arg = 1;
  size_t literal_start = 0;
  for (size_t i = 0; i < fmt.size();) {
    if (fmt[i] != '%') {
      ++i;
      continue;
    }
    FormatPiece piece{.literal = fmt.substr(literal_start, i - literal_start)};
    ++i;
    if (i >= fmt.size()) {
      ThrowUnterminatedFormat();
    }
    if (fmt[i] == '%') {
      piece.type = '%';
      ++i;
    } else {
      const auto skip_digits = [&] {
        const auto start = i;
        while (i < fmt.size() && fmt[i] >= '0' && fmt[i] <= '9') {
          ++i;
        }
        return fmt.substr(start, i - start);
      };
      const size_t start = i;
      duckdb::idx_t position = 0;
      if (const auto digits = skip_digits();
          !digits.empty() && i < fmt.size() && fmt[i] == '$') {
        position = ParseFormatPosition(digits);
        ++i;
      } else {
        i = start;
      }
      while (i < fmt.size() && fmt[i] == '-') {
        piece.left_align = true;
        ++i;
      }
      bool width_from_argument = false;
      duckdb::idx_t width_position = 0;
      if (i < fmt.size() && fmt[i] == '*') {
        width_from_argument = true;
        ++i;
        if (const auto digits = skip_digits(); !digits.empty()) {
          if (i >= fmt.size()) {
            ThrowUnterminatedFormat();
          }
          if (fmt[i] != '$') {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
              ERR_MSG("width argument position must be ended by \"$\""));
          }
          width_position = ParseFormatPosition(digits);
          ++i;
        }
      } else if (const auto digits = skip_digits(); !digits.empty()) {
        piece.width = ParseFormatNumber(digits);
      }
      if (i >= fmt.size()) {
        ThrowUnterminatedFormat();
      }
      piece.type = fmt[i++];
      if (piece.type != 's' && piece.type != 'I' && piece.type != 'L') {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("unrecognized format() type specifier \"",
                  fmt.substr(i - 1, irs::utf8_utils::ClassifyLead(
                                      static_cast<uint8_t>(piece.type))
                                      .claimed),
                  "\""),
          ERR_HINT("For a single \"%\" use \"%%\"."));
      }
      if (width_from_argument) {
        if (width_position) {
          next_arg = width_position;
        }
        piece.width_argument = next_arg++;
      }
      if (position) {
        next_arg = position;
      }
      piece.argument = next_arg++;
      if (piece.width_argument >= arguments || piece.argument >= arguments) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("too few arguments for format()"));
      }
    }
    pieces.push_back(piece);
    literal_start = i;
  }
  pieces.push_back(FormatPiece{.literal = fmt.substr(literal_start)});
  return pieces;
}

struct FormatBindData final : duckdb::FunctionData {
  FormatBindData(std::string format_p, duckdb::idx_t arguments_p)
    : format{std::move(format_p)},
      arguments{arguments_p},
      pieces{ParseFormat(format, arguments)} {}

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    return std::make_unique<FormatBindData>(format, arguments);
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    const auto& rhs = irs::utils::downCast<FormatBindData>(other);
    return format == rhs.format && arguments == rhs.arguments;
  }

  std::string format;
  duckdb::idx_t arguments;
  std::vector<FormatPiece> pieces;
};

// PG format() accepts varargs of any type and stringifies each one via its
// standard text output. Coerce non-VARCHAR varargs to VARCHAR at bind time so
// the executor body can read every input as `string_t` unconditionally.
std::unique_ptr<duckdb::FunctionData> PgFormatBind(
  duckdb::BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  auto& context = input.GetClientContext();
  for (auto& arg : arguments) {
    if (arg->GetReturnType().id() != duckdb::LogicalTypeId::VARCHAR) {
      arg = duckdb::BoundCastExpression::AddCastToType(
        context, std::move(arg), duckdb::LogicalType::VARCHAR);
    }
  }
  const auto format = input.TryGetConstant(0);
  if (format && format->IsNull()) {
    return nullptr;
  }
  std::unique_ptr<FormatBindData> data;
  if (format) {
    try {
      data =
        std::make_unique<FormatBindData>(format->ToString(), arguments.size());
    } catch (const irs::SqlException&) {
    }
  }
  if (!data || absl::c_any_of(data->pieces, [](const FormatPiece& piece) {
        return piece.type == 'I' || piece.width_argument;
      })) {
    input.GetBoundFunction().SetFallible();
  }
  return data;
}

// PG format(text, ...) -- implements %s, %I, %L, %%, positional %n$s, width
void PgFormatFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                      duckdb::Vector& result) {
  auto count = args.size();
  auto ncols = args.ColumnCount();
  const auto& bind_info =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr)
      .BindInfo();
  const auto* constant =
    bind_info ? &irs::utils::downCast<FormatBindData>(*bind_info).pieces
              : nullptr;

  // Flatten all vectors
  std::vector<duckdb::UnifiedVectorFormat> vdata(ncols);
  for (duckdb::idx_t c = 0; c < ncols; c++) {
    args.data[c].ToUnifiedFormat(vdata[c]);
  }

  auto result_data =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& result_validity = duckdb::FlatVector::ValidityMutable(result);

  std::vector<FormatPiece> parsed;
  std::string out;
  for (duckdb::idx_t row = 0; row < count; row++) {
    // Get format string
    auto fmt_idx = vdata[0].sel->get_index(row);
    if (!vdata[0].validity.RowIsValid(fmt_idx)) {
      result_validity.SetInvalid(row);
      continue;
    }
    const std::vector<FormatPiece>* pieces = constant;
    if (!pieces) {
      const auto& fmt_str =
        duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(
          vdata[0])[fmt_idx];
      parsed = ParseFormat(fmt_str.AsView(), ncols);
      pieces = &parsed;
    }

    // Helper to get arg as string
    auto get_arg = [&](duckdb::idx_t arg_idx) -> std::optional<std::string> {
      auto idx = vdata[arg_idx].sel->get_index(row);
      if (!vdata[arg_idx].validity.RowIsValid(idx)) {
        return std::nullopt;
      }
      auto val = duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(
        vdata[arg_idx])[idx];
      return std::string{val.GetData(), val.GetSize()};
    };

    // Helper: quote literal
    auto quote_literal =
      [](const std::optional<std::string>& s) -> std::string {
      if (!s) {
        return "NULL";
      }
      return pg::QuoteLiteral(*s);
    };

    out.clear();
    for (const auto& piece : *pieces) {
      out += piece.literal;
      auto width = piece.width;
      auto left_align = piece.left_align;
      if (piece.width_argument) {
        const auto value = get_arg(piece.width_argument);
        width = value ? pg::ParseInt4(*value) : 0;
        if (width < 0) {
          if (width == std::numeric_limits<int32_t>::min()) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                            ERR_MSG("number is out of range"));
          }
          width = -width;
          left_align = true;
        }
      }
      std::string formatted;
      switch (piece.type) {
        case 0:
          continue;
        case '%':
          out += '%';
          continue;
        case 's':
          formatted = get_arg(piece.argument).value_or("");
          break;
        case 'I': {
          auto val = get_arg(piece.argument);
          if (!val) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
              ERR_MSG("null values cannot be formatted as an SQL identifier"));
          }
          formatted = pg::QuoteIdentifier(*val);
        } break;
        default:
          formatted = quote_literal(get_arg(piece.argument));
          break;
      }

      if (width > 0) {
        if (const auto chars =
              simdutf::count_utf8(formatted.data(), formatted.size());
            chars < static_cast<size_t>(width)) {
          const auto pad = width - chars;
          if (left_align) {
            formatted.append(pad, ' ');
          } else {
            formatted.insert(0, pad, ' ');
          }
        }
      }

      out += formatted;
    }

    result_data[row] = duckdb::StringVector::AddString(result, out);
  }
}

// PG quote_literal: wraps in single quotes, doubles embedded quotes.
// Uses E'...' prefix when backslashes are present (PG escape string syntax).
void QuoteLiteralFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                          duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    args.data[0], result, args.size(), [&](const duckdb::string_t& input) {
      return duckdb::StringVector::AddString(result,
                                             pg::QuoteLiteral(input.AsView()));
    });
}

// PG quote_nullable: like quote_literal but returns 'NULL' for NULL input
void QuoteNullableFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                           duckdb::Vector& result) {
  const auto count = args.size();
  auto inputs = args.data[0].Values<duckdb::string_t>();
  auto out = duckdb::FlatVector::Writer<duckdb::string_t>(result, count);

  for (duckdb::idx_t i = 0; i < count; i++) {
    auto input = inputs[i];
    if (!input.IsValid()) {
      out.WriteValue(duckdb::string_t{"NULL", 4});
      continue;
    }
    const auto& value = input.GetValue();
    const auto quoted = pg::QuoteLiteral(value.AsView());
    out.WriteValue(duckdb::string_t::Safe(quoted));
  }
}

std::unique_ptr<duckdb::FunctionData> BindTextForm(
  duckdb::BindScalarFunctionInput& input) {
  input.GetBoundFunction().GetArguments()[0] = duckdb::LogicalType::VARCHAR;
  return nullptr;
}

bool ValidLikeEscape(std::string_view escape) {
  return escape.empty() ||
         irs::utf8_utils::LengthFromChar8<1>(
           static_cast<irs::byte_type>(escape.front())) == escape.size();
}

std::unique_ptr<duckdb::FunctionData> LikeEscapeBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto escape = input.TryGetConstant(1);
  if (!escape || (!escape->IsNull() &&
                  !ValidLikeEscape(duckdb::StringValue::Get(*escape)))) {
    input.GetBoundFunction().SetFallible();
  }
  return nullptr;
}

void LikeEscapeFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                        duckdb::Vector& result) {
  duckdb::BinaryExecutor::Execute<duckdb::string_t, duckdb::string_t,
                                  duckdb::string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](const duckdb::string_t& pattern,
        const duckdb::string_t& escape) -> duckdb::string_t {
      const auto escape_text = escape.AsView();
      if (!ValidLikeEscape(escape_text)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE),
          ERR_MSG("invalid escape string"),
          ERR_HINT("Escape string must be empty or one character."));
      }
      return duckdb::StringVector::AddString(
        result, LikeEscapePattern(pattern.AsView(), escape_text));
    });
}

bool MatchesSingleBytes(std::string_view pattern) {
  for (size_t i = 0; i + 1 < pattern.size(); ++i) {
    if (pattern[i] == '\\') {
      if (pattern[i + 1] == 'C') {
        return true;
      }
      ++i;
    }
  }
  return false;
}

std::unique_ptr<duckdb::FunctionData> RegexpBind(
  duckdb::BindScalarFunctionInput& input) {
  re2::RE2::Options options{re2::RE2::Quiet};
  options.set_thread_safe(false);
  options.set_valid_utf8(true);
  const auto& types = input.GetBoundFunction().GetArguments();
  for (duckdb::idx_t i = 2; i != types.size(); ++i) {
    if (types[i] != duckdb::LogicalType::VARCHAR) {
      continue;
    }
    if (const auto flags = input.GetConstant(i); !flags.IsNull()) {
      duckdb::regexp_util::ParseRegexOptions(flags, options);
    }
  }
  const auto constant = input.TryGetConstant(1);
  std::string pattern;
  const bool compiled =
    duckdb::regexp_util::TryParseConstantPattern(constant, pattern) &&
    re2::RE2{pattern, options}.ok();
  bool fallible =
    compiled ? MatchesSingleBytes(pattern) : !constant || !constant->IsNull();
  for (duckdb::idx_t i = 2; i != types.size(); ++i) {
    if (types[i] == duckdb::LogicalType::VARCHAR) {
      continue;
    }
    const auto position = input.TryGetConstant(i);
    fallible |=
      !position || (!position->IsNull() && position->GetValue<int64_t>() < 1);
  }
  if (fallible) {
    input.GetBoundFunction().SetFallible();
  }
  return std::make_unique<duckdb::RegexpExtractBindData>(
    options, std::move(pattern), compiled, 0);
}

using duckdb::regexp_util::CheckAtLeast;
using duckdb::regexp_util::SearchStart;

constexpr int64_t kEveryMatch = std::numeric_limits<int64_t>::max();

template<typename T, int64_t kDefaultN, typename Answer>
void SearchRows(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                duckdb::Vector& result, const Answer& answer) {
  using Text = duckdb::string_t;
  duckdb::RegexRowPattern patterns{state};
  const auto check = [](int64_t start, int64_t n) {
    CheckAtLeast("start", start, 1);
    CheckAtLeast("n", n, 1);
  };
  const auto search = [&](const auto& next_match, re2::StringPiece input,
                          int64_t start, int64_t n) {
    duckdb::idx_t position = start == 1 ? 0 : SearchStart(input, start);
    re2::StringPiece match;
    int64_t found = 0;
    while (found != n && next_match(input, position, match)) {
      if (++found % duckdb::regexp_util::MATCHES_PER_INTERRUPT_CHECK == 0) {
        state.InterruptCheck();
      }
    }
    return answer(input, match, found, n);
  };
  const auto columns = args.ColumnCount();
  const auto is_constant = [](const duckdb::Vector& argument) {
    return argument.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR &&
           !duckdb::ConstantVector::IsNull(argument);
  };
  if (std::all_of(args.data.begin() + 1, args.data.end(), is_constant) &&
      duckdb::VectorOperations::HasNotNull(args.data[0])) {
    const auto constant = [&]<typename V>(duckdb::idx_t column, V missing) {
      return column < columns
               ? *duckdb::ConstantVector::GetData<V>(args.data[column])
               : missing;
    };
    const auto start = constant(2, int64_t{1});
    const auto n = constant(3, kDefaultN);
    check(start, n);
    patterns.WithNextMatch(constant(1, Text{}), [&](const auto& next_match) {
      if (start == 1 && n == 1) {
        duckdb::UnaryExecutor::Execute<Text, T>(
          args.data[0], result, [&](const Text& text) {
            const auto input = text.AsView();
            duckdb::idx_t position = 0;
            re2::StringPiece match;
            const int64_t found = next_match(input, position, match);
            return answer(input, match, found, 1);
          });
        return;
      }
      duckdb::UnaryExecutor::Execute<Text, T>(
        args.data[0], result, [&](const Text& text) {
          return search(next_match, text.AsView(), start, n);
        });
    });
    return;
  }
  const auto search_row = [&](const Text& text, const Text& pattern,
                              int64_t start = 1, int64_t n = kDefaultN) {
    check(start, n);
    return patterns.WithNextMatch(pattern, [&](const auto& next_match) {
      return search(next_match, text.AsView(), start, n);
    });
  };
  if (columns == 2) {
    duckdb::VariadicExecutor::Execute<T, Text, Text>(args, result, search_row);
  } else if (columns == 3) {
    duckdb::VariadicExecutor::Execute<T, Text, Text, int64_t>(args, result,
                                                              search_row);
  } else {
    duckdb::VariadicExecutor::Execute<T, Text, Text, int64_t, int64_t>(
      args, result, search_row);
  }
}

struct SearchColumns {
  size_t n = 0;
  size_t endoption = 0;
  size_t subexpr = 0;
};

class NumberColumn {
 public:
  NumberColumn(const duckdb::DataChunk& args, size_t column, int64_t missing)
    : _missing{missing} {
    if (column != 0 && column < args.ColumnCount()) {
      _values.emplace(args.data[column].Values<int64_t>());
    }
  }

  bool IsValid(duckdb::idx_t row) const {
    return !_values || (*_values)[row].IsValid();
  }

  int64_t operator[](duckdb::idx_t row) const {
    return _values ? (*_values)[row].GetValue() : _missing;
  }

 private:
  std::optional<duckdb::VectorIterator<int64_t>> _values;
  int64_t _missing;
};

template<typename T, typename Answer>
void SearchGroups(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                  duckdb::Vector& result, SearchColumns columns,
                  int64_t default_n, const Answer& answer) {
  const auto count = args.size();
  const auto texts = args.data[0].Values<duckdb::string_t>();
  const auto patterns = args.data[1].Values<duckdb::string_t>();
  const NumberColumn starts{args, 2, 1};
  const NumberColumn ns{args, columns.n, default_n};
  const NumberColumn endoptions{args, columns.endoption, 0};
  const NumberColumn subexprs{args, columns.subexpr, 0};
  duckdb::RegexRowPattern row_pattern{state};
  std::vector<re2::StringPiece> groups;
  auto rows = duckdb::FlatVector::Writer<T>(result, count);

  for (duckdb::idx_t row = 0; row < count; row++) {
    const auto text = texts[row];
    const auto pattern = patterns[row];
    if (!text.IsValid() || !pattern.IsValid() || !starts.IsValid(row) ||
        !ns.IsValid(row) || !endoptions.IsValid(row) ||
        !subexprs.IsValid(row)) {
      rows.WriteNull();
      continue;
    }
    const auto n = ns[row];
    const auto endoption = endoptions[row];
    const auto subexpr = subexprs[row];
    CheckAtLeast("start", starts[row], 1);
    CheckAtLeast("n", n, 1);
    CheckAtLeast("endoption", endoption, 0);
    CheckAtLeast("subexpr", subexpr, 0);
    if (endoption > 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid value for parameter \"endoption\": ", endoption));
    }

    auto& re = row_pattern.Get(pattern.GetValue());
    const int64_t captures = re.NumberOfCapturingGroups();
    const auto group = captures == 0 ? 0 : std::min(subexpr, captures);
    groups.resize(group + 1);
    const re2::StringPiece input = text.GetValue().AsView();
    duckdb::idx_t position = SearchStart(input, starts[row]);
    int64_t found = 0;
    while (found != n &&
           duckdb::regexp_util::NextMatch(re, input, position, groups.data(),
                                          static_cast<int>(groups.size()))) {
      if (++found % duckdb::regexp_util::MATCHES_PER_INTERRUPT_CHECK == 0) {
        state.InterruptCheck();
      }
    }
    const bool is_there =
      found == n && subexpr <= std::max<int64_t>(captures, 1);
    const auto value =
      answer(input, is_there ? groups[group] : re2::StringPiece{}, found,
             endoption == 1);
    if constexpr (requires { value.has_value(); }) {
      if (!value) {
        rows.WriteNull();
        continue;
      }
      rows.WriteStringRef(*value);
    } else {
      rows.WriteValue(value);
    }
  }
}

int64_t PositionOf(re2::StringPiece input, const char* found) {
  return duckdb::Utf8CharacterCount(input.data(), found - input.data()) + 1;
}

void RegexpCountFunction(duckdb::DataChunk& args,
                         duckdb::ExpressionState& state,
                         duckdb::Vector& result) {
  if (args.ColumnCount() > 3) {
    SearchGroups<int64_t>(args, state, result, {}, kEveryMatch,
                          [](re2::StringPiece, re2::StringPiece, int64_t found,
                             bool) { return found; });
    return;
  }
  SearchRows<int64_t, kEveryMatch>(
    args, state, result,
    [](re2::StringPiece, re2::StringPiece, int64_t found, int64_t) {
      return found;
    });
}

void RegexpInstrFunction(duckdb::DataChunk& args,
                         duckdb::ExpressionState& state,
                         duckdb::Vector& result) {
  if (args.ColumnCount() > 4) {
    SearchGroups<int64_t>(
      args, state, result, {.n = 3, .endoption = 4, .subexpr = 6}, 1,
      [](re2::StringPiece input, re2::StringPiece part, int64_t,
         bool behind) -> int64_t {
        return part.data()
                 ? PositionOf(input, part.data() + (behind ? part.size() : 0))
                 : 0;
      });
    return;
  }
  SearchRows<int64_t, 1>(args, state, result,
                         [](re2::StringPiece input, re2::StringPiece match,
                            int64_t found, int64_t n) -> int64_t {
                           return found == n ? PositionOf(input, match.data())
                                             : 0;
                         });
}

bool IsCharBoundary(const char* it, const char* end) {
  return it == end || !irs::utf8_utils::IsContinuation(*it);
}

void VerifyWholeCharacters(re2::StringPiece part, re2::StringPiece input) {
  const auto* end = input.data() + input.size();
  if (IsCharBoundary(part.data(), end) &&
      IsCharBoundary(part.data() + part.size(), end)) [[likely]] {
    return;
  }
  duckdb::regexp_util::VerifyUTF8Result(part.data(), part.size());
}

IRS_NO_INLINE duckdb::string_t WholeCharacters(re2::StringPiece part,
                                               re2::StringPiece input) {
  VerifyWholeCharacters(part, input);
  return duckdb::string_t{part.data(), static_cast<uint32_t>(part.size())};
}

void RegexpSubstrFunction(duckdb::DataChunk& args,
                          duckdb::ExpressionState& state,
                          duckdb::Vector& result) {
  if (args.ColumnCount() > 4) {
    duckdb::StringVector::AddHeapReference(result, args.data[0]);
    SearchGroups<duckdb::string_t>(
      args, state, result, {.n = 3, .subexpr = 5}, 1,
      [](re2::StringPiece input, re2::StringPiece part, int64_t,
         bool) -> std::optional<duckdb::string_t> {
        if (!part.data()) {
          return std::nullopt;
        }
        return WholeCharacters(part, input);
      });
    return;
  }
  SearchRows<duckdb::string_t, 1>(
    args, state, result,
    [](re2::StringPiece input, re2::StringPiece match, int64_t found,
       int64_t n) -> std::optional<duckdb::string_t> {
      if (found != n) {
        return std::nullopt;
      }
      return WholeCharacters(match, input);
    });
  const auto count = args.size();
  if (result.GetVectorType() == duckdb::VectorType::FLAT_VECTOR &&
      duckdb::FlatVector::Validity(result).CountValid(count) == 0) {
    duckdb::ConstantVector::SetNull(result, duckdb::count_t{count});
    return;
  }
  duckdb::StringVector::AddHeapReference(result, args.data[0]);
}

void RegexpMatchFunction(duckdb::DataChunk& args,
                         duckdb::ExpressionState& state,
                         duckdb::Vector& result) {
  const auto count = args.size();
  if (args.ColumnCount() > 2 && duckdb::ConstantVector::IsNull(args.data[2])) {
    duckdb::ConstantVector::SetNull(result, duckdb::count_t{count});
    return;
  }
  const auto texts = args.data[0].Values<duckdb::string_t>();
  const auto patterns = args.data[1].Values<duckdb::string_t>();
  auto rows =
    duckdb::FlatVector::Writer<duckdb::VectorListType<duckdb::string_t>>(result,
                                                                         count);
  duckdb::StringVector::AddHeapReference(
    duckdb::ListVector::GetChildMutable(result), args.data[0]);
  duckdb::RegexRowPattern row_pattern{state};
  std::vector<re2::StringPiece> groups;

  for (duckdb::idx_t row = 0; row < count; row++) {
    const auto text = texts[row];
    const auto pattern = patterns[row];
    if (!text.IsValid() || !pattern.IsValid()) {
      rows.WriteNull();
      continue;
    }
    auto& re = row_pattern.Get(pattern.GetValue());
    const re2::StringPiece input = text.GetValue().AsView();
    const size_t captures = re.NumberOfCapturingGroups();
    groups.resize(captures + 1);
    if (!re.Match(input, 0, input.size(), re2::RE2::UNANCHORED, groups.data(),
                  static_cast<int>(groups.size()))) {
      rows.WriteNull();
      continue;
    }
    const auto* group = groups.data() + (captures != 0);
    for (auto& child : rows.WriteList(std::max<size_t>(captures, 1))) {
      if (group->data()) {
        VerifyWholeCharacters(*group, input);
        child.WriteStringRef(duckdb::string_t{
          group->data(), static_cast<uint32_t>(group->size())});
      } else {
        child.WriteNull();
      }
      ++group;
    }
  }
}

template<bool kLeft, bool kRight>
std::string_view TrimBytes(std::string_view bytes, std::string_view set) {
  if (set.empty()) {
    return bytes;
  }
  if constexpr (kLeft) {
    bytes.remove_prefix(std::min(bytes.find_first_not_of(set), bytes.size()));
  }
  if constexpr (kRight) {
    bytes = bytes.substr(0, bytes.find_last_not_of(set) + 1);
  }
  return bytes;
}

template<bool kLeft, bool kRight>
void ByteaTrimFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                       duckdb::Vector& result) {
  duckdb::BinaryExecutor::Execute<duckdb::string_t, duckdb::string_t,
                                  duckdb::string_t>(
    args.data[0], args.data[1], result, args.size(),
    [](const duckdb::string_t& data, const duckdb::string_t& set) {
      return duckdb::string_t{
        TrimBytes<kLeft, kRight>(data.AsView(), set.AsView())};
    });
  duckdb::StringVector::AddHeapReference(result, args.data[0]);
}

struct Slice {
  size_t offset = 0;
  size_t size = 0;
};

Slice SliceOf(size_t size, int64_t start) {
  const auto offset = static_cast<size_t>(std::max<int64_t>(start, 1) - 1);
  return offset < size ? Slice{offset, size - offset} : Slice{};
}

Slice SliceOf(size_t size, int64_t start, int64_t length) {
  if (length < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SUBSTRING_ERROR),
                    ERR_MSG("negative substring length not allowed"));
  }
  int64_t end = 0;
  if (__builtin_add_overflow(start, length, &end)) {
    return SliceOf(size, start);
  }
  if (end < 1) {
    return {};
  }
  const auto from = std::max<int64_t>(start, 1);
  const auto offset = static_cast<size_t>(from - 1);
  return offset < size
           ? Slice{offset,
                   std::min(size - offset, static_cast<size_t>(end - from))}
           : Slice{};
}

struct Bytes {
  static size_t Size(const duckdb::string_t& data) { return data.GetSize(); }

  static duckdb::string_t Take(duckdb::Vector&, const duckdb::string_t& data,
                               Slice slice) {
    return duckdb::string_t{data.AsView().substr(slice.offset, slice.size)};
  }

  static void Replace(auto& writer, const duckdb::string_t& data, Slice head,
                      const duckdb::string_t& replacement, Slice tail) {
    const auto bytes = data.AsView();
    auto& out =
      writer.WriteEmptyString(head.size + replacement.GetSize() + tail.size);
    auto* ptr = out.GetDataWriteable();
    ptr = absl::c_copy(bytes.substr(head.offset, head.size), ptr);
    ptr = absl::c_copy(replacement.AsView(), ptr);
    absl::c_copy(bytes.substr(tail.offset, tail.size), ptr);
    out.Finalize();
  }
};

struct Bits {
  static size_t Size(const duckdb::string_t& data) {
    return duckdb::Bit::BitLength(data);
  }

  static duckdb::string_t Take(duckdb::Vector& result,
                               const duckdb::string_t& data, Slice slice) {
    auto out = duckdb::StringVector::EmptyString(
      result, duckdb::Bit::ComputeBitstringLen(slice.size));
    duckdb::Bit::SetEmptyBitString(out, slice.size);
    duckdb::Bit::CopyBits(data, slice.offset, slice.size, out, 0);
    return out;
  }

  static void Replace(auto& writer, const duckdb::string_t& data, Slice head,
                      const duckdb::string_t& replacement, Slice tail) {
    const auto middle = Size(replacement);
    const auto size = head.size + middle + tail.size;
    auto& out = writer.WriteEmptyString(duckdb::Bit::ComputeBitstringLen(size));
    duckdb::Bit::SetEmptyBitString(out, size);
    duckdb::Bit::CopyBits(data, head.offset, head.size, out, 0);
    duckdb::Bit::CopyBits(replacement, 0, middle, out, head.size);
    duckdb::Bit::CopyBits(data, tail.offset, tail.size, out,
                          head.size + middle);
  }
};

std::unique_ptr<duckdb::FunctionData> SliceBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto length = input.TryGetConstant(2);
  if (!length || (!length->IsNull() && length->GetValue<int64_t>() < 0)) {
    input.GetBoundFunction().SetFallible();
  }
  return nullptr;
}

template<typename Units>
void SliceFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                   duckdb::Vector& result) {
  if (args.ColumnCount() == 2) {
    duckdb::BinaryExecutor::Execute<duckdb::string_t, int64_t,
                                    duckdb::string_t>(
      args.data[0], args.data[1], result, args.size(),
      [&](const duckdb::string_t& data, int64_t start) {
        return Units::Take(result, data, SliceOf(Units::Size(data), start));
      });
  } else {
    duckdb::TernaryExecutor::Execute<duckdb::string_t, int64_t, int64_t,
                                     duckdb::string_t>(
      args.data[0], args.data[1], args.data[2], result,
      [&](const duckdb::string_t& data, int64_t start, int64_t length) {
        return Units::Take(result, data,
                           SliceOf(Units::Size(data), start, length));
      });
  }
  duckdb::StringVector::AddHeapReference(result, args.data[0]);
}

template<typename Units>
void OverlaySliceFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                          duckdb::Vector& result) {
  const auto datas = args.data[0].Values<duckdb::string_t>();
  const auto placings = args.data[1].Values<duckdb::string_t>();
  const auto starts = args.data[2].Values<int64_t>();
  std::optional<duckdb::VectorIterator<int64_t>> lengths;
  if (args.ColumnCount() == 4) {
    lengths = args.data[3].Values<int64_t>();
  }
  auto writer =
    duckdb::FlatVector::Writer<duckdb::string_t>(result, args.size());
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto data = datas[row];
    const auto placing = placings[row];
    const auto start = starts[row];
    if (!data.IsValid() || !placing.IsValid() || !start.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto& replacement = placing.GetValue();
    auto length = static_cast<int64_t>(Units::Size(replacement));
    if (lengths) {
      const auto entry = (*lengths)[row];
      if (!entry.IsValid()) {
        writer.WriteNull();
        continue;
      }
      length = entry.GetValue();
    }
    if (start.GetValue() <= 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SUBSTRING_ERROR),
                      ERR_MSG("negative substring length not allowed"));
    }
    int64_t after = 0;
    if (__builtin_add_overflow(start.GetValue(), length, &after)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("integer out of range"));
    }
    const auto size = Units::Size(data.GetValue());
    Units::Replace(writer, data.GetValue(),
                   SliceOf(size, 1, start.GetValue() - 1), replacement,
                   SliceOf(size, after));
  }
}

void ByteaBitLengthFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                            duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<duckdb::string_t, int64_t>(
    args.data[0], result, args.size(), [](const duckdb::string_t& data) {
      return static_cast<int64_t>(data.GetSize()) * 8;
    });
}

void ByteaReverseFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                          duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    args.data[0], result, args.size(), [&](const duckdb::string_t& data) {
      auto target = duckdb::StringVector::EmptyString(result, data.GetSize());
      absl::c_reverse_copy(data.AsView(), target.GetDataWriteable());
      target.Finalize();
      return target;
    });
}

void Crc32Function(duckdb::DataChunk& args, duckdb::ExpressionState&,
                   duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<duckdb::string_t, int64_t>(
    args.data[0], result, args.size(), [](const duckdb::string_t& data) {
      return static_cast<int64_t>(crc32_z(
        0, reinterpret_cast<const Bytef*>(data.GetData()), data.GetSize()));
    });
}

void Crc32cFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<duckdb::string_t, int64_t>(
    args.data[0], result, args.size(), [](const duckdb::string_t& data) {
      return static_cast<int64_t>(
        static_cast<uint32_t>(absl::ComputeCrc32c(data.AsView())));
    });
}

template<typename Hash>
void ShaFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                 duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    args.data[0], result, args.size(), [&](const duckdb::string_t& data) {
      Hash hash;
      hash.Update(data.AsView());
      auto digest =
        duckdb::StringVector::EmptyString(result, Hash::kDigestSize);
      hash.Finish(std::span<uint8_t, Hash::kDigestSize>{
        reinterpret_cast<uint8_t*>(digest.GetDataWriteable()),
        Hash::kDigestSize});
      digest.Finalize();
      return digest;
    });
}

bool IsIdentStart(unsigned char c) {
  return c == '_' || absl::ascii_isalpha(c) || c >= 0x80;
}

bool IsIdentContinuation(unsigned char c) {
  return absl::ascii_isdigit(c) || c == '$' || IsIdentStart(c);
}

[[noreturn]] void ThrowInvalidIdentifier(std::string_view text,
                                         std::string_view detail) {
  if (detail.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("string is not a valid identifier: \"", text, "\""));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("string is not a valid identifier: \"", text, "\""),
                  ERR_DETAIL(detail));
}

size_t ParseIdent(std::string_view text, bool strict,
                  std::vector<std::string>& parts) {
  size_t count = 0;
  const auto next_part = [&]() -> std::string& {
    if (count == parts.size()) {
      parts.emplace_back();
    }
    return parts[count++];
  };
  duckdb::idx_t pos = 0;
  const auto skip_spaces = [&] {
    while (pos < text.size() && absl::ascii_isspace(text[pos])) {
      ++pos;
    }
  };
  skip_spaces();
  bool after_dot = false;
  while (true) {
    const auto c = pos < text.size() ? text[pos] : '\0';
    if (c == '"') {
      auto& part = next_part();
      if (!duckdb::StringUtil::TryParseQuotedString(text, pos, part)) {
        ThrowInvalidIdentifier(text, "String has unclosed double quotes.");
      }
      if (part.empty()) {
        ThrowInvalidIdentifier(text, "Quoted identifier must not be empty.");
      }
    } else if (IsIdentStart(static_cast<unsigned char>(c))) {
      const auto start = pos;
      while (pos < text.size() &&
             IsIdentContinuation(static_cast<unsigned char>(text[pos]))) {
        ++pos;
      }
      next_part() = absl::AsciiStrToLower(text.substr(start, pos - start));
    } else if (c == '.') {
      ThrowInvalidIdentifier(text, "No valid identifier before \".\".");
    } else if (after_dot) {
      ThrowInvalidIdentifier(text, "No valid identifier after \".\".");
    } else {
      ThrowInvalidIdentifier(text, {});
    }
    skip_spaces();
    if (pos == text.size()) {
      break;
    }
    if (text[pos] != '.') {
      if (strict) {
        ThrowInvalidIdentifier(text, {});
      }
      break;
    }
    after_dot = true;
    ++pos;
    skip_spaces();
  }
  return count;
}

void ParseIdentFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                        duckdb::Vector& result) {
  const auto count = args.size();
  auto texts = args.data[0].Values<duckdb::string_t>();
  std::optional<duckdb::VectorIterator<bool>> stricts;
  if (args.ColumnCount() > 1) {
    stricts.emplace(args.data[1]);
  }
  auto rows =
    duckdb::FlatVector::Writer<duckdb::VectorListType<duckdb::string_t>>(result,
                                                                         count);
  std::vector<std::string> parts;
  for (duckdb::idx_t row = 0; row < count; ++row) {
    const auto text = texts[row];
    if (!text.IsValid() || (stricts && !(*stricts)[row].IsValid())) {
      rows.WriteNull();
      continue;
    }
    const auto size = ParseIdent(text.GetValue().AsView(),
                                 !stricts || (*stricts)[row].GetValue(), parts);
    size_t i = 0;
    for (auto& child : rows.WriteList(size)) {
      const auto& part = parts[i++];
      child.WriteValue(duckdb::string_t::Unsafe(part));
    }
  }
}

std::optional<uint32_t> UnicodeEscape(std::string_view escape,
                                      std::string_view tag, size_t digits) {
  if (!escape.starts_with(tag) || escape.size() < tag.size() + digits) {
    return std::nullopt;
  }
  const auto* begin = escape.data() + tag.size();
  uint32_t code = 0;
  const auto [end, error] =
    fast_float::from_chars(begin, begin + digits, code, 16);
  if (error != std::errc{} || end != begin + digits) {
    return std::nullopt;
  }
  return code;
}

[[noreturn]] void ThrowInvalidSurrogatePair() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("invalid Unicode surrogate pair"));
}

void Unistr(std::string_view text, std::string& out) {
  uint32_t pair_first = 0;
  const auto append = [&](uint32_t code) {
    if (code == 0 || code > 0x10FFFF) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid Unicode code point: ", absl::StrFormat("%04X", code)));
    }
    const bool second = code >= 0xDC00 && code <= 0xDFFF;
    if (pair_first) {
      if (!second) {
        ThrowInvalidSurrogatePair();
      }
      code = ((pair_first & 0x3FF) << 10) + 0x10000 + (code & 0x3FF);
      pair_first = 0;
    } else if (second) {
      ThrowInvalidSurrogatePair();
    }
    if (code >= 0xD800 && code <= 0xDBFF) {
      pair_first = code;
      return;
    }
    const re2::Rune rune = code;
    char bytes[re2::UTFmax];
    out.append(bytes, re2::runetochar(bytes, &rune));
  };
  for (size_t pos = 0; pos < text.size();) {
    if (text[pos] != '\\') {
      if (pair_first) {
        ThrowInvalidSurrogatePair();
      }
      out.push_back(text[pos++]);
      continue;
    }
    const auto escape = text.substr(pos + 1);
    if (escape.starts_with('\\')) {
      if (pair_first) {
        ThrowInvalidSurrogatePair();
      }
      out.push_back('\\');
      pos += 2;
    } else if (const auto code = UnicodeEscape(escape, "", 4)) {
      append(*code);
      pos += 5;
    } else if (const auto code = UnicodeEscape(escape, "u", 4)) {
      append(*code);
      pos += 6;
    } else if (const auto code = UnicodeEscape(escape, "+", 6)) {
      append(*code);
      pos += 8;
    } else if (const auto code = UnicodeEscape(escape, "U", 8)) {
      append(*code);
      pos += 10;
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("invalid Unicode escape"),
                      ERR_HINT("Unicode escapes must be \\XXXX, \\+XXXXXX, "
                               "\\uXXXX, or \\UXXXXXXXX."));
    }
  }
  if (pair_first) {
    ThrowInvalidSurrogatePair();
  }
}

void UnistrFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  std::string out;
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    args.data[0], result, args.size(), [&](const duckdb::string_t& text) {
      out.clear();
      Unistr(text.AsView(), out);
      return duckdb::StringVector::AddString(result, out);
    });
}

}  // namespace

std::string LikeEscapePattern(std::string_view pattern,
                              std::string_view escape) {
  if (escape == "\\") {
    return std::string{pattern};
  }
  std::string result;
  result.reserve(pattern.size());
  bool afterescape = false;
  for (size_t i = 0; i != pattern.size();) {
    if (!afterescape && !escape.empty() && pattern[i] == escape.front() &&
        pattern.substr(i).starts_with(escape)) {
      result += '\\';
      i += escape.size();
      afterescape = true;
      continue;
    }
    if (pattern[i] == '\\' && !afterescape) {
      result += '\\';
    }
    result += pattern[i++];
    afterescape = false;
  }
  return result;
}

bool LikePatternEndsWithEscape(std::string_view pattern) {
  const auto escapes_begin = pattern.find_last_not_of('\\') + 1;
  return (pattern.size() - escapes_begin) % 2 == 1;
}

void RegisterPgStringFunctions(duckdb::BuiltinFunctions& loader) {
  // format(text, ...) -> text
  {
    duckdb::ScalarFunction func{"format",
                                {duckdb::LogicalType::VARCHAR},
                                duckdb::LogicalType::VARCHAR,
                                PgFormatFunction,
                                PgFormatBind};
    func.GetSignature().AddArgs("args", duckdb::LogicalType::ANY);
    func.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
    loader.AddFunction(std::move(func));
  }

  // encode(bytea, text) -> text
  duckdb::ScalarFunction encode{
    "encode",
    {duckdb::LogicalType::BLOB, duckdb::LogicalType::VARCHAR},
    duckdb::LogicalType::VARCHAR,
    EncodeFunction,
    EncodeBind};
  loader.AddFunction(std::move(encode));

  // decode(text, text) -> bytea
  duckdb::ScalarFunction decode{
    "decode",
    {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR},
    duckdb::LogicalType::BLOB,
    DecodeFunction};
  decode.SetFallible();
  loader.AddFunction(std::move(decode));

  // octet_length(varchar) -> bigint
  loader.AddFunction(duckdb::ScalarFunction{"octet_length",
                                            {duckdb::LogicalType::VARCHAR},
                                            duckdb::LogicalType::BIGINT,
                                            OctetLengthFunction});

  for (const auto& [name, integer, bigint] :
       {std::tuple{"to_bin", ToDigitsFunction<int32_t, 1>,
                   ToDigitsFunction<int64_t, 1>},
        std::tuple{"to_oct", ToDigitsFunction<int32_t, 3>,
                   ToDigitsFunction<int64_t, 3>}}) {
    duckdb::ScalarFunctionSet set{name};
    set.AddFunction(duckdb::ScalarFunction{name,
                                           {duckdb::LogicalType::INTEGER},
                                           duckdb::LogicalType::VARCHAR,
                                           integer});
    set.AddFunction(duckdb::ScalarFunction{name,
                                           {duckdb::LogicalType::BIGINT},
                                           duckdb::LogicalType::VARCHAR,
                                           bigint});
    loader.AddFunction(std::move(set));
  }

  loader.AddFunction(duckdb::ScalarFunction{
    "position",
    {duckdb::LogicalType::BLOB, duckdb::LogicalType::BLOB},
    duckdb::LogicalType::BIGINT,
    BlobPositionFunction});
  loader.AddFunction(
    duckdb::ScalarFunction{"position",
                           {duckdb::LogicalType::BIT, duckdb::LogicalType::BIT},
                           duckdb::LogicalType::BIGINT,
                           BitPositionFunction});

  // get_byte(bytea, int) -> int
  duckdb::ScalarFunction get_byte{
    "get_byte",
    {duckdb::LogicalType::BLOB, duckdb::LogicalType::INTEGER},
    duckdb::LogicalType::INTEGER,
    GetByteFunction};
  get_byte.SetFallible();
  loader.AddFunction(std::move(get_byte));

  // set_byte(bytea, int, int) -> bytea
  duckdb::ScalarFunction set_byte{
    "set_byte",
    {duckdb::LogicalType::BLOB, duckdb::LogicalType::INTEGER,
     duckdb::LogicalType::INTEGER},
    duckdb::LogicalType::BLOB,
    SetByteFunction};
  set_byte.SetFallible();
  loader.AddFunction(std::move(set_byte));

  // get_bit(bytea, bigint) -> int
  duckdb::ScalarFunction get_bit{
    "get_bit",
    {duckdb::LogicalType::BLOB, duckdb::LogicalType::BIGINT},
    duckdb::LogicalType::INTEGER,
    GetBitFunction};
  get_bit.SetFallible();
  loader.AddFunction(std::move(get_bit));

  // set_bit(bytea, bigint, int) -> bytea
  duckdb::ScalarFunction set_bit{
    "set_bit",
    {duckdb::LogicalType::BLOB, duckdb::LogicalType::BIGINT,
     duckdb::LogicalType::INTEGER},
    duckdb::LogicalType::BLOB,
    SetBitFunction};
  set_bit.SetFallible();
  loader.AddFunction(std::move(set_bit));

  {
    duckdb::ScalarFunction convert_from{
      "convert_from",
      {duckdb::LogicalType::BLOB, duckdb::LogicalType::VARCHAR},
      duckdb::LogicalType::VARCHAR,
      ConvertFromFunction};
    convert_from.SetFallible();
    loader.AddFunction(convert_from);
    duckdb::ScalarFunction convert_to{
      "convert_to",
      {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR},
      duckdb::LogicalType::BLOB,
      ConvertToFunction};
    convert_to.SetFallible();
    loader.AddFunction(convert_to);
  }

  // pg_client_encoding() -> name
  {
    duckdb::ScalarFunction func{
      "pg_client_encoding", {}, irs::pg::NAME(), PgClientEncodingFunction};
    func.SetStability(duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY);
    loader.AddFunction(func);
  }

  // quote_ident(text) -> text
  loader.AddFunction(duckdb::ScalarFunction{"quote_ident",
                                            {duckdb::LogicalType::VARCHAR},
                                            duckdb::LogicalType::VARCHAR,
                                            QuoteIdentFunction});

  for (const auto& [name, function, special_null] :
       {std::tuple{"quote_literal", QuoteLiteralFunction, false},
        std::tuple{"quote_nullable", QuoteNullableFunction, true}}) {
    duckdb::ScalarFunctionSet set{name};
    for (const auto& argument :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::ANY}) {
      duckdb::ScalarFunction func{
        name, {argument}, duckdb::LogicalType::VARCHAR, function};
      if (argument == duckdb::LogicalTypeId::ANY) {
        func.SetBindCallback(BindTextForm);
      }
      if (special_null) {
        func.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
      }
      set.AddFunction(std::move(func));
    }
    loader.AddFunction(std::move(set));
  }

  // like_escape(pattern, escape) -> varchar
  loader.AddFunction(duckdb::ScalarFunction{
    "like_escape",
    {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR},
    duckdb::LogicalType::VARCHAR,
    LikeEscapeFunction,
    LikeEscapeBind});

  const duckdb::LogicalType varchar = duckdb::LogicalType::VARCHAR;
  const duckdb::LogicalType number = duckdb::LogicalType::BIGINT;
  using Parameters = std::vector<std::pair<const char*, duckdb::LogicalType>>;
  const auto overload = [](const char* name, const Parameters& parameters,
                           const duckdb::LogicalType& type,
                           duckdb::scalar_function_t function,
                           duckdb::bind_scalar_function_t bind = nullptr,
                           duckdb::init_local_state_t init = nullptr) {
    duckdb::ScalarFunction result{name, {},      type, std::move(function),
                                  bind, nullptr, init};
    for (const auto& [parameter, argument] : parameters) {
      result.GetSignature().AddParameter(parameter, argument);
    }
    return result;
  };

  struct Regexp {
    const char* name;
    duckdb::LogicalType type;
    duckdb::scalar_function_t function;
    Parameters further;
    duckdb::FunctionNullHandling nulls =
      duckdb::FunctionNullHandling::DEFAULT_NULL_HANDLING;
  };
  for (const auto& [name, type, function, further, nulls] :
       {Regexp{"regexp_match",
               duckdb::LogicalType::LIST(varchar),
               RegexpMatchFunction,
               {{"flags", varchar}},
               duckdb::FunctionNullHandling::SPECIAL_HANDLING},
        Regexp{"regexp_count",
               number,
               RegexpCountFunction,
               {{"start", number}, {"flags", varchar}}},
        Regexp{"regexp_instr",
               number,
               RegexpInstrFunction,
               {{"start", number},
                {"N", number},
                {"endoption", number},
                {"flags", varchar},
                {"subexpr", number}}},
        Regexp{"regexp_substr",
               varchar,
               RegexpSubstrFunction,
               {{"start", number},
                {"N", number},
                {"flags", varchar},
                {"subexpr", number}}}}) {
    duckdb::ScalarFunctionSet set{name};
    Parameters parameters{{"string", varchar}, {"pattern", varchar}};
    const auto add = [&] {
      auto function_overload =
        overload(name, parameters, type, function, RegexpBind,
                 duckdb::RegexInitLocalState);
      function_overload.SetNullHandling(nulls);
      set.AddFunction(std::move(function_overload));
    };
    add();
    for (const auto& parameter : further) {
      parameters.push_back(parameter);
      add();
    }
    loader.AddFunction(std::move(set));
  }

  // similar_to_escape -- lives in duckdb (src/function/scalar/string/like.cpp),
  // next to like_escape and to the parser rewrite that emits the call.

  const auto blob = duckdb::LogicalType::BLOB;
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto bigint = duckdb::LogicalType::BIGINT;
  loader.AddFunction(duckdb::ScalarFunction{
    "trim", {blob, blob}, blob, ByteaTrimFunction<true, true>});
  loader.AddFunction(duckdb::ScalarFunction{
    "ltrim", {blob, blob}, blob, ByteaTrimFunction<true, false>});
  loader.AddFunction(duckdb::ScalarFunction{
    "rtrim", {blob, blob}, blob, ByteaTrimFunction<false, true>});
  {
    auto btrim = loader.GetFunction("trim").functions;
    btrim.SetName("btrim");
    loader.AddFunction(std::move(btrim));
  }
  const auto bit = duckdb::LogicalType::BIT;
  for (const auto& [name, type, function] : {
         std::tuple{"substring", blob, SliceFunction<Bytes>},
         std::tuple{"substr", blob, SliceFunction<Bytes>},
         std::tuple{"substring", bit, SliceFunction<Bits>},
       }) {
    loader.AddFunction(
      duckdb::ScalarFunction{name, {type, bigint}, type, function});
    loader.AddFunction(duckdb::ScalarFunction{
      name, {type, bigint, bigint}, type, function, SliceBind});
  }
  for (const auto& [type, function] : {
         std::pair{blob, OverlaySliceFunction<Bytes>},
         std::pair{bit, OverlaySliceFunction<Bits>},
       }) {
    for (auto arguments : {
           std::vector<duckdb::LogicalType>{type, type, bigint},
           std::vector<duckdb::LogicalType>{type, type, bigint, bigint},
         }) {
      duckdb::ScalarFunction overlay{"overlay", std::move(arguments), type,
                                     function};
      overlay.SetFallible();
      loader.AddFunction(std::move(overlay));
    }
  }
  loader.AddFunction(duckdb::ScalarFunction{
    "bit_length", {blob}, bigint, ByteaBitLengthFunction});
  loader.AddFunction(
    duckdb::ScalarFunction{"reverse", {blob}, blob, ByteaReverseFunction});

  struct OperatorAlias {
    std::string_view name;
    std::string_view source;
  };
  for (const auto& [name, source] : {
         OperatorAlias{"like", "~~"},
         OperatorAlias{"notlike", "!~~"},
       }) {
    auto set = loader.GetFunction(source).functions;
    set.SetName(duckdb::Identifier{name});
    loader.AddFunction(std::move(set));
  }

  loader.AddFunction(duckdb::ScalarFunction{
    "crc32", {blob}, duckdb::LogicalType::BIGINT, Crc32Function});
  loader.AddFunction(duckdb::ScalarFunction{
    "crc32c", {blob}, duckdb::LogicalType::BIGINT, Crc32cFunction});
  loader.AddFunction(
    duckdb::ScalarFunction{"sha224", {blob}, blob, ShaFunction<irs::Sha224>});
  loader.AddFunction(
    duckdb::ScalarFunction{"sha384", {blob}, blob, ShaFunction<irs::Sha384>});
  loader.AddFunction(
    duckdb::ScalarFunction{"sha512", {blob}, blob, ShaFunction<irs::Sha512>});

  {
    duckdb::ScalarFunctionSet set{"parse_ident"};
    for (const auto& parameters :
         {Parameters{{"str", varchar}},
          Parameters{{"str", varchar},
                     {"strict", duckdb::LogicalType::BOOLEAN}}}) {
      auto func =
        overload("parse_ident", parameters, duckdb::LogicalType::LIST(varchar),
                 ParseIdentFunction);
      func.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
      set.AddFunction(std::move(func));
    }
    set.SetFallible();
    loader.AddFunction(set);
  }

  duckdb::ScalarFunction unistr{"unistr", {text}, text, UnistrFunction};
  unistr.SetFallible();
  loader.AddFunction(std::move(unistr));
}

}  // namespace sdb::connector
