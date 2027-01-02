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

#pragma once

#include <optional>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/shape_input.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"

namespace duckdb {

template<std::optional<string_t> (ShapeInput::*Read)(const string_t&,
                                                     StringHeap&),
         GeometryType Wanted = GeometryType::INVALID>
void ShapeFrom(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeInput input{result.GetType()};
  if (args.ColumnCount() > 1) {
    input.TakeAnySrid();
  }
  auto& heap = StringVector::GetStringHeap(result);
  irs::geo::Evaluate<string_t, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const string_t& value) -> std::optional<string_t> {
      const auto shape = (input.*Read)(value, heap);
      if (!shape) {
        input.ThrowError();
      }
      const bool is_wanted = Wanted == GeometryType::INVALID ||
                             irs::geo::ShapeOf(*shape).type == Wanted;
      return is_wanted ? shape : std::nullopt;
    });
  StringVector::AddHeapReference(result, args.data[0]);
}

}  // namespace duckdb
