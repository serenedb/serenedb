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

#include "server/formats/values/postgres_decoder.hpp"

#include <absl/strings/ascii.h>

#include <cstddef>
#include <exception>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/mapping.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/values/deserialize.hpp"
#include "server/formats/values/input_error.hpp"

namespace irs::pg {
namespace {

duckdb::ErrorData DecodeError(const std::exception_ptr& error) {
  try {
    std::rethrow_exception(error);
  } catch (const std::exception& e) {
    const auto sql = irs::pg::ToSqlError(e);
    std::string sqlstate;
    sqlstate.resize_and_overwrite(irs::pg::kSqlStateSize,
                                  [&](char* out, size_t) {
                                    irs::pg::UnpackSqlState(out, sql.errcode);
                                    return irs::pg::kSqlStateSize;
                                  });
    return duckdb::ErrorData{
      duckdb::CopyError(sqlstate, sql.errmsg, {}, sql.errdetail, sql.errhint)};
  }
}

class PostgresDecoder final : public duckdb::ValueDecoder {
 public:
  PostgresDecoder(duckdb::ClientContext& context,
                  const duckdb::LogicalType& type)
    : _context{context},
      _type{type},
      _decode{
        pg::GetDeserialization<pg::ColumnSink>(type, pg::VarFormat::Text)},
      _dctx{.client = &context, .string_t_fields = true} {}

  bool Decode(duckdb::Vector& text, duckdb::Vector& out, duckdb::idx_t offset,
              duckdb::idx_t count, duckdb::ErrorData& error) final {
    duckdb::UnifiedVectorFormat format;
    text.ToUnifiedFormat(format);
    const auto* values =
      duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
    _fields.resize(count);
    for (duckdb::idx_t row = 0; row < count; ++row) {
      const auto index = format.sel->get_index(offset + row);
      _fields[row] = format.validity.RowIsValid(index) ? values[index].AsView()
                                                       : std::string_view{};
    }
    if (_type.id() == duckdb::LogicalTypeId::ARRAY &&
        TryCastArrays(text, out, offset)) {
      return true;
    }
    const auto failed = _decode(_dctx, _fields, out, offset);
    if (failed == count) {
      return true;
    }
    error = DecodeError(_dctx.column_error
                          ? _dctx.column_error
                          : pg::InputError(_context, _type, _fields[failed],
                                           _dctx.column_failure));
    return false;
  }

 private:
  bool TryCastArrays(duckdb::Vector& text, duckdb::Vector& out,
                     duckdb::idx_t offset) const {
    bool any = false;
    for (const auto field : _fields) {
      if (!field.data()) {
        continue;
      }
      if (!absl::StripLeadingAsciiWhitespace(field).starts_with('[')) {
        return false;
      }
      any = true;
    }
    if (!any) {
      return false;
    }
    const auto count = _fields.size();
    duckdb::Vector slice{text, offset, offset + count};
    duckdb::Vector result{_type, count};
    std::string message;
    if (!TryDecodeInput(
          [&] {
            return duckdb::VectorOperations::DefaultTryCast(
              slice, result, count, &message, true);
          },
          nullptr)) {
      return false;
    }
    duckdb::VectorOperations::Copy(result, out, count, 0, offset);
    return true;
  }

  duckdb::ClientContext& _context;
  duckdb::LogicalType _type;
  pg::DeserializationFunction<pg::ColumnSink> _decode;
  pg::DeserializeContext _dctx;
  std::vector<std::string_view> _fields;
};

}  // namespace

std::unique_ptr<duckdb::ValueDecoder> MakePostgresDecoder(
  duckdb::ClientContext& context, const duckdb::LogicalType& type) {
  return std::make_unique<PostgresDecoder>(context, type);
}

}  // namespace irs::pg
