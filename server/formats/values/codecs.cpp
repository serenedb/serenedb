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

#include "server/formats/values/codecs.hpp"

#include <absl/strings/match.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "server/formats/values/postgres_decoder.hpp"

namespace duckdb {
namespace {

class CastDecoder final : public ValueDecoder {
 public:
  explicit CastDecoder(ClientContext& context_p) : context(context_p) {}

  bool Decode(Vector& text, Vector& out, idx_t offset, idx_t count,
              irs::pg::SqlErrorData& error) final {
    std::string message;
    Vector slice(text, offset, offset + count);
    Vector result(out.GetType(), count);
    const bool cast = VectorOperations::TryCast(context, slice, result, count,
                                                &message, false, true);
    result.Flatten();
    if (out.GetType().InternalType() == PhysicalType::VARCHAR) {
      const auto values = FlatVector::GetData<string_t>(result);
      const auto& validity = FlatVector::Validity(result);
      auto target = FlatVector::GetDataMutable<string_t>(out);
      for (idx_t row = 0; row < count; row++) {
        if (validity.RowIsValid(row)) {
          target[offset + row] = values[row];
        } else {
          FlatVector::SetNull(out, offset + row, true);
        }
      }
      StringVector::AddHeapReference(out, result);
    } else {
      VectorOperations::Copy(result, out, count, 0, offset);
    }
    if (cast) {
      return true;
    }
    error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                           ERR_MSG(message));
    return false;
  }

 private:
  ClientContext& context;
};

}  // namespace

ValueRendering ValueRenderingFromString(const std::string& name,
                                        const std::string& option) {
  if (absl::EqualsIgnoreCase(name, "duckdb")) {
    return ValueRendering::NATIVE;
  }
  if (absl::EqualsIgnoreCase(name, "postgres")) {
    return ValueRendering::POSTGRES;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG(option, " must be 'duckdb' or 'postgres', got '", name, "'"));
}

std::unique_ptr<ValueDecoder> MakeValueDecoder(ClientContext& context,
                                               const LogicalType& type,
                                               ValueRendering rendering) {
  if (rendering == ValueRendering::NATIVE) {
    return std::make_unique<CastDecoder>(context);
  }
  return irs::pg::MakePostgresDecoder(context, type);
}

}  // namespace duckdb
