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

#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"

namespace duckdb {

struct Editing {
  static constexpr bool kOfEachVertex = false;

  static VertexType AxesOf(VertexType axes) noexcept { return axes; }
};

struct EditBuffers {
  irs::geo::Columns from;
  irs::geo::Columns to;
};

template<typename Edit>
class EditSink {
 public:
  EditSink(irs::geo::ShapeWriter& writer, EditBuffers&, Edit& edit) noexcept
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

struct VertexEditing {
  static constexpr bool kOfEachVertex = true;
  static constexpr bool kNeedsType = false;
};

template<typename Edit>
  requires Edit::kOfEachVertex
class EditSink<Edit> {
 public:
  EditSink(irs::geo::ShapeWriter& writer, EditBuffers& buffers,
           const Edit& edit) noexcept
    : _writer{writer}, _buffers{buffers}, _edit{edit} {}

  void Begin(GeometryShape shape, uint32_t parts) {
    _type = shape.type;
    _map = _edit.MapOf(shape.vertex);
    _writer.Begin({shape.type, _map.axes}, parts);
  }

  void Part(const irs::geo::Vertices& vertices) {
    Axes axes;
    for (size_t axis = 0; axis != irs::geo::kAxes; ++axis) {
      const auto source = _map.order[axis];
      axes[axis] = vertices.Has(source) ? vertices.DataAt(source, 0) : nullptr;
    }
    const auto count = vertices.size();
    const irs::geo::Vertices from{axes, vertices.Stride(), count};
    if (_map.changed == GeometryAxes::None()) {
      _writer.Part(from);
      return;
    }
    _buffers.from.Clear();
    _buffers.from.Add(from);
    _buffers.to.Resize(count);
    irs::geo::VertexColumns own{.axes = {}, .size = count};
    irs::geo::AxisValues to{};
    for (size_t axis = 0; axis != irs::geo::kAxes; ++axis) {
      if (from.Has(axis)) {
        own.axes[axis] = _buffers.from.Axis(axis);
      }
      if (_map.changed.Has(axis)) {
        to[axis] = _buffers.to.Axis(axis);
      }
      axes[axis] = const_data_ptr_cast(to[axis] ? to[axis] : own.axes[axis]);
    }
    _edit.Change(own, to, _type);
    _writer.Part({axes, sizeof(double), count});
  }

  void End() noexcept {}

 private:
  using Axes = std::array<const_data_ptr_t, irs::geo::kAxes>;

  irs::geo::ShapeWriter& _writer;
  EditBuffers& _buffers;
  const Edit& _edit;
  irs::geo::VertexMap _map;
  GeometryType _type = GeometryType::INVALID;
};

template<typename Edit>
std::optional<Edit> MaybeEdit(Edit edit) {
  return edit;
}
template<typename Edit>
std::optional<Edit> MaybeEdit(std::optional<Edit> edit) {
  return edit;
}

template<typename... Arguments, typename MakeEdit>
bool EditAllVertices(std::span<const Vector> args, idx_t count, Vector& result,
                     MakeEdit& make_edit) {
  if (args[0].GetVectorType() != VectorType::SHREDDED_VECTOR ||
      !irs::geo::AreConstant(args.subspan(1))) {
    return false;
  }
  return [&]<size_t... I>(std::index_sequence<I...>) {
    const std::tuple<irs::geo::Argument<Arguments>...> arguments{
      args[I + 1]...};
    SDB_ASSERT((std::get<I>(arguments).IsValid(0) && ...));
    decltype(MaybeEdit(make_edit(std::get<I>(arguments)[0]...))) edit;
    using Edit = typename decltype(edit)::value_type;
    auto of = GeometryType::INVALID;
    return irs::geo::GeometryRows{args[0]}.MapVertices(
      count, result,
      [&](GeometryShape shape) -> std::optional<irs::geo::VertexMap> {
        auto made = MaybeEdit(make_edit(std::get<I>(arguments)[0]...));
        if (!made) {
          return std::nullopt;
        }
        edit.emplace(std::move(*made));
        of = shape.type;
        const auto map = edit->MapOf(shape.vertex);
        const bool is_unclear = Edit::kNeedsType &&
                                of == GeometryType::INVALID &&
                                map.changed != GeometryAxes::None();
        return is_unclear ? std::nullopt : std::optional{map};
      },
      [&](const irs::geo::VertexColumns& from, const irs::geo::AxisValues& to) {
        edit->Change(from, to, of);
      });
  }(std::index_sequence_for<Arguments...>{});
}

template<typename... Arguments, typename MakeEdit>
void EditShapes(DataChunk& args, Vector& result, MakeEdit&& make_edit) {
  using Made = std::invoke_result_t<MakeEdit&, const Arguments&...>;
  using Edit = typename decltype(MaybeEdit(std::declval<Made>()))::value_type;
  const auto own = ArgumentsOf(args).first(sizeof...(Arguments) + 1);
  if constexpr (Edit::kOfEachVertex) {
    if (EditAllVertices<Arguments...>(own, args.size(), result, make_edit)) {
      return;
    }
  }
  EditBuffers buffers;
  irs::geo::ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::Evaluate<string_t, irs::geo::GeometryRow, Arguments...>(
    own, args.size(), result,
    [&](const irs::geo::GeometryRow& row,
        const Arguments&... arguments) -> std::optional<string_t> {
      auto edit = MaybeEdit(make_edit(arguments...));
      if (!edit) {
        return std::nullopt;
      }
      row.Read(EditSink<Edit>{writer, buffers, *edit});
      return writer.Finish();
    });
}

template<typename... Arguments, typename Write>
void WriteFromTrees(DataChunk& args, Vector& result, Write&& write) {
  irs::geo::GeometryTree tree;
  irs::geo::ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::Evaluate<string_t, irs::geo::GeometryRow, Arguments...>(
    ArgumentsOf(args), args.size(), result,
    [&](const irs::geo::GeometryRow& row,
        const Arguments&... arguments) -> std::optional<string_t> {
      tree.Read(row);
      if constexpr (std::is_void_v<decltype(write(tree, writer,
                                                  arguments...))>) {
        write(tree, writer, arguments...);
      } else if (!write(tree, writer, arguments...)) {
        return std::nullopt;
      }
      return writer.Finish();
    });
}

}  // namespace duckdb
