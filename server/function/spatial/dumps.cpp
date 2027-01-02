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

#include <absl/algorithm/container.h>

#include <type_traits>
#include <vector>

#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryTree;
using irs::geo::Member;
using irs::geo::ShapeWriter;
using irs::geo::Slice;
using irs::geo::Vertices;
using enum GeometryType;

using Path = std::vector<int32_t>;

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
  auto& fields = StructVector::GetEntries(ListVector::GetChildMutable(result));
  auto& paths = fields[0];
  auto& shapes = fields[1];
  ShapeWriter writer{StringVector::GetStringHeap(shapes)};
  GeometryTree tree;
  Path path;
  Evaluate<list_entry_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      if constexpr (std::is_same_v<Pieces, Rings>) {
        RequireType(row, POLYGON, "ST_DumpRings");
      }
      tree.Read(row);
      idx_t pieces = 0;
      idx_t steps = 0;
      Pieces::ForEach(tree, path, [&](const Member&) {
        ++pieces;
        steps += path.size();
      });
      const auto list = ListVector::Extend(result, pieces);
      auto own_path = ListVector::Extend(paths, steps);
      auto* to_path =
        FlatVector::GetDataMutableUnsafe<list_entry_t>(paths) + list.offset;
      auto* to_shape =
        FlatVector::GetDataMutableUnsafe<string_t>(shapes) + list.offset;
      auto* to_step = FlatVector::GetDataMutableUnsafe<int32_t>(
                        ListVector::GetChildMutable(paths)) +
                      own_path.offset;
      own_path.length = 0;
      Pieces::ForEach(tree, path, [&](const Member& member) {
        own_path.offset += own_path.length;
        own_path.length = path.size();
        *to_path++ = own_path;
        to_step = absl::c_copy(path, to_step);
        Write(tree, member, writer);
        *to_shape++ = writer.Finish();
      });
      return list;
    });
}

template<typename Pieces>
ScalarFunction Of() {
  return MakeGeoFunction(kAllAxes, {Geom()},
                         LogicalType::LIST(LogicalType::STRUCT(
                           {{"path", LogicalType::LIST(LogicalType::INTEGER)},
                            {"geom", LogicalType::GEOMETRY()}})),
                         Dump<Pieces>);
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
