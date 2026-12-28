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

#include <bit>
#include <cstdint>
#include <exception>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/mapping.hpp"
#include "iresearch/vector/flat.hpp"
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
        pg::GetDeserialization<pg::ColumnSink>(type, pg::VarFormat::Text)} {
    pg::FillDeserializeContext(context, _dctx);
    _dctx.string_t_fields = true;
  }

  bool Decode(duckdb::Vector& text, duckdb::Vector& out, duckdb::idx_t offset,
              duckdb::idx_t count, duckdb::ErrorData& error) final {
    duckdb::UnifiedVectorFormat format;
    text.ToUnifiedFormat(format);
    const auto* values =
      duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
    _fields.resize(count);
    for (duckdb::idx_t row = 0; row < count; ++row) {
      const auto index = format.sel->get_index(offset + row);
      _fields[row] =
        format.validity.RowIsValid(index)
          ? std::string_view{values[index].GetData(), values[index].GetSize()}
          : std::string_view{};
    }
    _failed.assign((count + 63) / 64, 0);
    _dctx.column_error = nullptr;
    _dctx.column_failure = {};
    if (_decode(_dctx, _fields, out, offset, _failed.data()) == 0) {
      return true;
    }
    bool first = true;
    for (size_t word = 0; word < _failed.size(); ++word) {
      for (auto bits = _failed[word]; bits != 0; bits &= bits - 1) {
        const auto row =
          word * 64 + static_cast<size_t>(std::countr_zero(bits));
        duckdb::FlatVector::SetNull(out, offset + row, true);
        if (std::exchange(first, false)) {
          error = DecodeError(_dctx.column_error
                                ? _dctx.column_error
                                : pg::InputError(_context, _type, _fields[row],
                                                 _dctx.column_failure));
        }
      }
    }
    return false;
  }

 private:
  duckdb::ClientContext& _context;
  duckdb::LogicalType _type;
  pg::DeserializationFunction<pg::ColumnSink> _decode;
  pg::DeserializeContext _dctx;
  std::vector<std::string_view> _fields;
  std::vector<uint64_t> _failed;
};

}  // namespace

std::unique_ptr<duckdb::ValueDecoder> MakePostgresDecoder(
  duckdb::ClientContext& context, const duckdb::LogicalType& type) {
  return std::make_unique<PostgresDecoder>(context, type);
}

}  // namespace irs::pg
