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

#include "server/function/types/bytea.hpp"

#include <algorithm>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/formats/values/deserialize.hpp"
#include "server/formats/values/serialize.hpp"
#include "server/function/types/cast.hpp"

namespace irs::pg {
namespace {

irs::pg::SqlErrorData InvalidHexDigit(std::string_view text) {
  int length = 1;
  irs::utf8_utils::Utf8ToCodepoint(text.data(), length, text.size());
  return SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("invalid hexadecimal digit: \"",
            text.substr(0, static_cast<size_t>(std::max(length, 1))), "\""));
}

irs::pg::SqlErrorData InvalidByteaSyntax() {
  return SQL_ERROR_DATA(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG("invalid input syntax for type bytea"));
}

}  // namespace

irs::pg::SqlErrorData ByteaInputError(std::string_view input,
                                      const duckdb::TextParsed& parsed) {
  switch (parsed.failure) {
    case duckdb::TextFailure::HEX_DIGIT:
      return InvalidHexDigit(input.substr(parsed.position));
    case duckdb::TextFailure::ODD_DIGITS:
      return SQL_ERROR_DATA(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid hexadecimal data: odd number of digits"));
    default:
      return InvalidByteaSyntax();
  }
}

namespace {

std::optional<irs::pg::SqlErrorData> ByteaIn(std::string_view input,
                                             size_t escape,
                                             duckdb::Vector& result_vec,
                                             duckdb::string_t& bytes) {
  using PG = duckdb::TextForm::Postgres;
  const auto capacity =
    duckdb::TextParse::BlobCapacity<PG>(input.data(), input.size());
  auto target = duckdb::StringVector::EmptyString(result_vec, capacity);
  duckdb::idx_t written = 0;
  const auto parsed = duckdb::TextParse::PostgresBlob(
    input.data(), input.size(), escape, target.GetDataWriteable(), written);
  if (!parsed.Ok()) {
    return ByteaInputError(input, parsed);
  }
  target.SetSizeAndFinalize(static_cast<uint32_t>(written), capacity);
  bytes = target;
  return std::nullopt;
}

bool TextToBytea(duckdb::Vector& source, duckdb::Vector& result,
                 duckdb::idx_t count, duckdb::CastParameters& parameters) {
  bool converted = true;
  bool reads_source = false;
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    source, result, count,
    [&](const duckdb::string_t& input) -> std::optional<duckdb::string_t> {
      const auto text = input.AsView();
      const auto escape = text.find('\\');
      if (escape == std::string_view::npos) {
        reads_source |= !input.IsInlined();
        return input;
      }
      duckdb::string_t bytes;
      if (auto error = ByteaIn(text, escape, result, bytes)) {
        InputError(std::move(*error), parameters);
        converted = false;
        return std::nullopt;
      }
      return bytes;
    });
  if (reads_source) {
    duckdb::StringVector::AddHeapReference(result, source);
  }
  return converted;
}

struct ByteaOutCastData final : public duckdb::BoundCastData {
  bool use_escape;
  explicit ByteaOutCastData(bool use_escape) : use_escape(use_escape) {}
  std::unique_ptr<duckdb::BoundCastData> Copy() const final {
    return std::make_unique<ByteaOutCastData>(use_escape);
  }
};

bool ByteaToText(duckdb::Vector& source, duckdb::Vector& result,
                 duckdb::idx_t count, duckdb::CastParameters& parameters) {
  const auto use_escape =
    irs::utils::downCast<ByteaOutCastData>(*parameters.cast_data).use_escape;
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    source, result, count, [&](duckdb::string_t input) -> duckdb::string_t {
      auto value = input.AsView();
      if (use_escape) {
        const auto required_size = ByteaOutEscapeLength(value);
        auto target = duckdb::StringVector::EmptyString(result, required_size);
        ByteaOutEscape(target.GetDataWriteable(), value);
        target.Finalize();
        return target;
      }
      const auto required_size = 2 + 2 * value.size();
      auto target = duckdb::StringVector::EmptyString(result, required_size);
      ByteaOutHex(target.GetDataWriteable(), value);
      target.Finalize();
      return target;
    });
  return true;
}

duckdb::BoundCastInfo BindByteaToText(duckdb::BindCastInput& input,
                                      const duckdb::LogicalType&,
                                      const duckdb::LogicalType&) {
  const auto output =
    duckdb::Settings::Get<"bytea_output", ByteaOutput>(*input.context);
  return duckdb::BoundCastInfo(ByteaToText, std::make_unique<ByteaOutCastData>(
                                              output == ByteaOutput::Escape));
}

}  // namespace

void RegisterBytea(duckdb::CastFunctionSet& casts) {
  casts.RegisterCastFunction(
    duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB,
    duckdb::BoundCastInfo{TextToBytea, nullptr, InitInput});
  casts.RegisterCastFunction(duckdb::LogicalType::BLOB,
                             duckdb::LogicalType::VARCHAR, BindByteaToText);
}

}  // namespace irs::pg
