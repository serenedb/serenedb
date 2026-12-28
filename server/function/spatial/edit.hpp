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

#include <cstdint>
#include <utility>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"

namespace duckdb {

constexpr bool IsPointLike(GeometryType type) noexcept {
  return type == GeometryType::POINT || type == GeometryType::MULTIPOINT;
}

template<typename Edit>
class EditSink {
 public:
  EditSink(irs::geo::ShapeWriter& writer, Edit& edit) noexcept
    : _writer{writer}, _edit{edit} {}

  void Begin(GeometryShape shape, uint32_t parts) {
    _shape = shape;
    _ring = 0;
    _writer.Begin({shape.type, _edit.AxesOf(shape.vertex)}, parts);
  }

  void Part(const irs::geo::Vertices& vertices) {
    _writer.Part(_edit.Vertices(_shape, _ring++, vertices));
  }

  void End() noexcept {}

 private:
  irs::geo::ShapeWriter& _writer;
  Edit& _edit;
  GeometryShape _shape;
  uint32_t _ring = 0;
};

struct Editing {
  static VertexType AxesOf(VertexType axes) noexcept { return axes; }
};

template<typename... Arguments, typename MakeEdit>
void EditShapes(DataChunk& args, Vector& result, MakeEdit&& make_edit) {
  irs::geo::ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::Evaluate<string_t, irs::geo::GeometryRow, Arguments...>(
    ArgumentsOf(args), args.size(), result,
    [&](const irs::geo::GeometryRow& row, const Arguments&... arguments) {
      auto edit = make_edit(writer, arguments...);
      row.Read(EditSink{writer, edit});
      return writer.Finish();
    });
}

}  // namespace duckdb
