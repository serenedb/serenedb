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

#include <array>
#include <span>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::GeometryRow;
using irs::geo::GeometryRows;
using irs::geo::GeometryTree;
using irs::geo::Member;
using irs::geo::ShapeWriter;
using irs::geo::Slice;
using irs::geo::Vertices;
using enum GeometryType;

using Path = std::vector<int32_t>;

constexpr bool IsPointLike(GeometryType type) noexcept {
  return type == POINT || type == MULTIPOINT;
}

struct Members {
  template<typename OnItem>
  static void ForEach(const GeometryTree& tree, Path& path, OnItem&& on_item) {
    const auto& root = tree.Root();
    if (tree.IsEmpty(root)) {
      return;
    }
    if (root.Type() < MULTIPOINT) {
      on_item(Member{.node = &root, .shape = root.shape});
      return;
    }
    Visit(tree, root, path, on_item);
  }

  template<typename OnItem>
  static void Visit(const GeometryTree& tree, const GeometryTree::Node& node,
                    Path& path, OnItem&& on_item) {
    path.push_back(0);
    tree.ForEachMember(node, [&](const Member& member) {
      ++path.back();
      if (member.node && member.shape.type >= MULTIPOINT) {
        Visit(tree, *member.node, path, on_item);
      } else {
        on_item(member);
      }
    });
    path.pop_back();
  }
};

template<typename Runs>
struct OfRuns {
  template<typename OnItem>
  static void ForEach(const GeometryTree& tree, Path& path, OnItem&& on_item) {
    Visit(tree, tree.Root(), path, on_item);
  }

  template<typename OnItem>
  static void Visit(const GeometryTree& tree, const GeometryTree::Node& node,
                    Path& path, OnItem&& on_item) {
    const auto type = node.Type();
    if (type == GEOMETRYCOLLECTION || type == MULTIPOLYGON) {
      path.push_back(0);
      tree.ForEachChild(node, [&](const GeometryTree::Node& child) {
        ++path.back();
        Visit(tree, child, path, on_item);
      });
      path.pop_back();
      return;
    }
    const bool numbered = type == POLYGON || type == MULTILINESTRING;
    int32_t number = 0;
    for (const auto& run : tree.RunsOf(node)) {
      if (numbered) {
        path.push_back(++number);
      }
      Runs::ForEachPiece(type, run, node.shape.vertex, path, on_item);
      if (numbered) {
        path.pop_back();
      }
    }
  }
};

struct PointsOfRun {
  template<typename OnItem>
  static void ForEachPiece(GeometryType type, const Vertices& run,
                           VertexType vertex, Path& path, OnItem&& on_item) {
    for (idx_t at = 0; at != run.size(); ++at) {
      if (IsPointLike(type) && run.IsEmpty(at)) {
        continue;
      }
      path.push_back(static_cast<int32_t>(at + 1));
      if (type == MULTIPOINT) {
        path.push_back(1);
      }
      on_item(Member{.shape = {POINT, vertex}, .vertices = Slice(run, at, 1)});
      if (type == MULTIPOINT) {
        path.pop_back();
      }
      path.pop_back();
    }
  }
};

struct SegmentsOfRun {
  template<typename OnItem>
  static void ForEachPiece(GeometryType type, const Vertices& run,
                           VertexType vertex, Path& path, OnItem&& on_item) {
    if (IsPointLike(type)) {
      return;
    }
    for (idx_t at = 1; at < run.size(); ++at) {
      path.push_back(static_cast<int32_t>(at));
      on_item(Member{.shape = {LINESTRING, vertex},
                     .vertices = Slice(run, at - 1, 2)});
      path.pop_back();
    }
  }
};

struct Rings {
  template<typename OnItem>
  static void ForEach(const GeometryTree& tree, Path& path, OnItem&& on_item) {
    const auto& root = tree.Root();
    if (root.Type() != POLYGON) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_DumpRings takes only polygons"));
    }
    path.push_back(-1);
    for (const auto& ring : tree.RunsOf(root)) {
      ++path.back();
      on_item(Member{.shape = root.shape, .vertices = ring});
    }
    path.pop_back();
  }
};

template<typename Pieces>
void Dump(DataChunk& args, ExpressionState&, Vector& result) {
  const GeometryRows rows{args.data[0]};
  const bool constant = irs::geo::AreConstant(ArgumentsOf(args));
  const auto count = constant ? idx_t{1} : args.size();
  GeometryTree tree;
  Path path;
  idx_t pieces = 0;
  idx_t steps = 0;
  for (idx_t row = 0; row != count; ++row) {
    if (rows.IsValid(row)) {
      tree.Read({rows, row});
      Pieces::ForEach(tree, path, [&](const Member&) {
        ++pieces;
        steps += path.size();
      });
    }
  }
  result.SetVectorType(constant ? VectorType::CONSTANT_VECTOR
                                : VectorType::FLAT_VECTOR);
  ListVector::Reserve(result, pieces);
  auto& fields = StructVector::GetEntries(ListVector::GetChildMutable(result));
  auto& paths = fields[0];
  ListVector::Reserve(paths, steps);
  auto* own = FlatVector::GetDataMutableUnsafe<list_entry_t>(result);
  auto* own_paths = FlatVector::GetDataMutableUnsafe<list_entry_t>(paths);
  auto* own_steps = FlatVector::GetDataMutableUnsafe<int32_t>(
    ListVector::GetChildMutable(paths));
  auto* shapes = FlatVector::GetDataMutableUnsafe<string_t>(fields[1]);
  ShapeWriter writer{StringVector::GetStringHeap(fields[1])};
  auto& valid = result.BufferMutable().GetValidityMask();
  idx_t piece = 0;
  idx_t step = 0;
  for (idx_t row = 0; row != count; ++row) {
    const auto first = piece;
    if (rows.IsValid(row)) {
      tree.Read({rows, row});
      Pieces::ForEach(tree, path, [&](const Member& member) {
        absl::c_copy(path, own_steps + step);
        own_paths[piece] = {step, path.size()};
        step += path.size();
        Write(tree, member, writer);
        shapes[piece++] = writer.Finish();
      });
    } else {
      valid.SetInvalid(row);
    }
    own[row] = {first, piece - first};
  }
  ListVector::SetListSize(paths, step);
  ListVector::SetListSize(result, piece);
  FlatVector::SetSize(result, args.size());
}

std::unique_ptr<FunctionData> BindDump(BindScalarFunctionInput& input) {
  GeoTypes::PropagateCRS(input);
  return nullptr;
}

template<typename Pieces>
ScalarFunction Of() {
  return MakeGeoFunction(
    std::array<GeoParameter, 1>{{{"geom", LogicalType::GEOMETRY()}}},
    LogicalType::LIST(
      LogicalType::STRUCT({{"path", LogicalType::LIST(LogicalType::INTEGER)},
                           {"geom", LogicalType::GEOMETRY()}})),
    Dump<Pieces>, BindDump);
}

}  // namespace

ScalarFunction SdbDumpFun::GetFunction() { return Of<Members>(); }

ScalarFunction SdbDumpPointsFun::GetFunction() {
  return Of<OfRuns<PointsOfRun>>();
}

ScalarFunction SdbDumpSegmentsFun::GetFunction() {
  return Of<OfRuns<SegmentsOfRun>>();
}

ScalarFunction SdbDumpRingsFun::GetFunction() { return Of<Rings>(); }

}  // namespace duckdb
