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

#include <algorithm>
#include <optional>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/slice.hpp"

namespace duckdb {
namespace {

template<typename Units>
void OverlayFunction(DataChunk& args, ExpressionState&, Vector& result) {
  const auto datas = args.data[0].Values<string_t>();
  const auto placings = args.data[1].Values<string_t>();
  const auto starts = args.data[2].Values<int64_t>();
  std::optional<VectorIterator<int64_t>> lengths;
  if (args.ColumnCount() == 4) {
    lengths = args.data[3].Values<int64_t>();
  }
  auto writer = FlatVector::Writer<string_t>(result, args.size());
  for (idx_t row = 0; row < args.size(); ++row) {
    const auto data = datas[row];
    const auto placing = placings[row];
    const auto start = starts[row];
    if (!data.IsValid() || !placing.IsValid() || !start.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto& replacement = placing.GetValue();
    int64_t length = 0;
    if (lengths) {
      const auto entry = (*lengths)[row];
      if (!entry.IsValid()) {
        writer.WriteNull();
        continue;
      }
      length = entry.GetValue();
    } else {
      length = static_cast<int64_t>(Units::Size(replacement));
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
    const auto& text = data.GetValue();
    const auto from = Units::Advance(text, 0, start.GetValue() - 1);
    const auto to = length < 0
                      ? Units::Advance(text, 0, std::max<int64_t>(after, 1) - 1)
                      : Units::Advance(text, from, length);
    Units::Replace(writer, text, from, to, replacement);
  }
}

}  // namespace

ScalarFunctionSet OverlayFun::GetFunctions() {
  ScalarFunctionSet set("overlay");
  for (const auto& [type, function] : {
         std::pair{LogicalTypeId::VARCHAR, OverlayFunction<SliceCharacters>},
         std::pair{LogicalTypeId::BLOB, OverlayFunction<SliceBytes>},
         std::pair{LogicalTypeId::BIT, OverlayFunction<SliceBits>},
       }) {
    for (const bool has_count : {false, true}) {
      ScalarFunction overlay({}, type, function);
      overlay.GetSignature()
        .AddParameter("string", type)
        .AddParameter("replacement", type)
        .AddParameter("start", LogicalType::BIGINT);
      if (has_count) {
        overlay.GetSignature().AddParameter("count", LogicalType::BIGINT);
      }
      overlay.SetFallible();
      set.AddFunction(std::move(overlay));
    }
  }
  return set;
}

}  // namespace duckdb
