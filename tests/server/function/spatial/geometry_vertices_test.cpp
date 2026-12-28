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

#include <utility>

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "server/function/spatial/geometry/allocator.hpp"
#include "server/function/spatial/geometry/sgl.hpp"
#include "tests/iresearch/guarded_memory.hpp"
#include "tests/iresearch/tests_shared.hpp"

TEST(geometry_vertices_test, part_with_fewer_dimensions_than_the_geometry) {
  tests::GuardedMemory memory{2 * sizeof(double)};
  auto* xy = memory.Last<double>(2);
  xy[0] = 1;
  xy[1] = 2;

  for (const auto [has_z, has_m] :
       {std::pair{true, false}, std::pair{false, true},
        std::pair{true, true}}) {
    duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
    duckdb::GeometryAllocator allocator{arena};
    sgl::geometry part{sgl::geometry_type::POINT, false, false};
    part.set_vertex_array(xy, 1);
    sgl::geometry geometry{sgl::geometry_type::MULTI_POINT, has_z, has_m};
    geometry.append_part(&part);

    sgl::geometry points;
    sgl::ops::collect_vertices(allocator, geometry, points);

    ASSERT_EQ(1, points.get_part_count());
    const auto& point = *points.get_first_part();
    ASSERT_EQ(has_z, point.has_z());
    ASSERT_EQ(has_m, point.has_m());
    const auto vertex = point.get_vertex_xyzm(0);
    ASSERT_EQ(1, vertex.x);
    ASSERT_EQ(2, vertex.y);
    ASSERT_EQ(0, vertex.z);
    ASSERT_EQ(0, vertex.m);
  }
}
