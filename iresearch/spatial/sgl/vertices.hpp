////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "iresearch/spatial/sgl/sgl.hpp"
#include "iresearch/utils/assert.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <concepts>
#include <cstddef>
#include <cstring>
#include <limits>

namespace sgl {

template <size_t AXES>
struct vertex_columns {
	std::array<const double *, AXES> axes;
	size_t count;

	size_t size() const {
		return count;
	}

	vertex_xy operator[](const size_t index) const {
		return {axes[0][index], axes[1][index]};
	}

	size_t copy_to(const std::array<double *, AXES> &target) const {
		for (size_t axis = 0; axis < AXES; axis++) {
			std::copy_n(axes[axis], count, target[axis]);
		}
		return count;
	}

	void to_rows(allocator &alloc, geometry &target) const {
		auto *rows = static_cast<double *>(alloc.alloc(sizeof(double) * AXES * count));
		for (size_t i = 0; i < count; i++) {
			for (size_t axis = 0; axis < AXES; axis++) {
				rows[i * AXES + axis] = axes[axis][i];
			}
		}
		target.set_vertex_array(rows, count);
	}
};

template <typename VERTEX>
class vertex_rows {
public:
	explicit vertex_rows(const geometry &geom)
	    : data(geom.get_vertex_array()), width(geom.get_vertex_width()), count(geom.get_vertex_count()),
	      has_z(geom.has_z()), has_m(geom.has_m()) {
	}

	size_t size() const {
		return count;
	}

	VERTEX operator[](const size_t index) const {
		const auto row = data + index * width;
		VERTEX vertex = {};
		memcpy(&vertex, row, sizeof(vertex_xy));
		if constexpr (std::same_as<VERTEX, vertex_xyzm>) {
			if (width > sizeof(vertex_xy)) {
				memcpy(&vertex.z, row + sizeof(vertex_xy), sizeof(double));
			}
			if (width > sizeof(vertex_xy) + sizeof(double)) {
				memcpy(&vertex.m, row + sizeof(vertex_xy) + sizeof(double), sizeof(double));
			}
		}
		return vertex;
	}

	template <size_t AXES>
	size_t copy_to(const std::array<double *, AXES> &target) const {
		for (size_t i = 0; i < count; i++) {
			memcpy(target[0] + i, data + i * width, sizeof(double));
			memcpy(target[1] + i, data + i * width + sizeof(double), sizeof(double));
		}
		if constexpr (AXES > 2) {
			copy_axis(target[2], has_z, 2);
		}
		if constexpr (AXES > 3) {
			copy_axis(target[3], has_m, 2 + has_z);
		}
		return count;
	}

private:
	void copy_axis(double *target, const bool exists, const size_t axis) const {
		if (!exists) {
			std::fill_n(target, count, 0.0);
			return;
		}
		for (size_t i = 0; i < count; i++) {
			memcpy(target + i, data + i * width + axis * sizeof(double), sizeof(double));
		}
	}

	const char *data;
	size_t width;
	size_t count;
	bool has_z;
	bool has_m;
};

template <typename VERTEX>
class polygon_rows {
public:
	explicit polygon_rows(const geometry &polygon) : tail(polygon.get_last_part()), count(polygon.get_part_count()) {
	}

	size_t size() const {
		return count;
	}

	template <typename CALLBACK>
	void visit_rings(CALLBACK &&callback) const {
		if (!tail) {
			return;
		}
		auto ring = tail;
		do {
			const auto is_shell = ring == tail;
			ring = ring->get_next();
			callback(vertex_rows<VERTEX>(*ring), is_shell);
		} while (ring != tail);
	}

private:
	const geometry *tail;
	size_t count;
};

template <typename VERTICES, typename CALLBACK>
void visit_segments(const VERTICES &vertices, CALLBACK &&callback) {
	if (vertices.size() < 2) {
		return;
	}
	auto prev = vertices[0];
	for (size_t i = 1; i < vertices.size(); i++) {
		const auto next = vertices[i];
		callback(prev, next);
		prev = next;
	}
}

template <typename VERTEX>
double vertex_distance(const VERTEX &lhs, const VERTEX &rhs) {
	const auto dx = lhs.x - rhs.x;
	const auto dy = lhs.y - rhs.y;
	return std::sqrt(dx * dx + dy * dy);
}

inline double vertex_segment_distance_sq(const vertex_xy &point, const vertex_xy &beg, const vertex_xy &end) {
	const auto segment = end - beg;
	const auto length_sq = segment.norm_sq();
	if (length_sq == 0) {
		return (point - beg).norm_sq();
	}
	const auto position = (point - beg).dot(segment) / length_sq;
	if (position <= 0) {
		return (point - beg).norm_sq();
	}
	if (position >= 1) {
		return (point - end).norm_sq();
	}
	return (point - (beg + segment * position)).norm_sq();
}

enum class raycast_result { NONE, UP, DOWN, BOUNDARY };

inline raycast_result raycast(const vertex_xy &prev, const vertex_xy &next, const vertex_xy &vertex) {
	if (prev.x < vertex.x && next.x < vertex.x) {
		return raycast_result::NONE;
	}
	if (next.x == vertex.x && next.y == vertex.y) {
		return raycast_result::BOUNDARY;
	}
	if (prev.y == vertex.y && next.y == vertex.y) {
		const auto [min_x, max_x] = std::minmax(prev.x, next.x);
		return min_x <= vertex.x && vertex.x <= max_x ? raycast_result::BOUNDARY : raycast_result::NONE;
	}
	const auto is_up = prev.y <= vertex.y && next.y > vertex.y;
	const auto is_down = prev.y > vertex.y && next.y <= vertex.y;
	if (!is_up && !is_down) {
		return raycast_result::NONE;
	}
	const auto to_prev = prev - vertex;
	const auto to_next = next - vertex;
	const auto side_l = to_prev.x * to_next.y;
	const auto side_r = to_prev.y * to_next.x;
	if (side_l == side_r) {
		return raycast_result::BOUNDARY;
	}
	if ((side_l > side_r) != is_up) {
		return raycast_result::NONE;
	}
	return is_up ? raycast_result::UP : raycast_result::DOWN;
}

template <typename VERTICES>
point_in_polygon_result locate_in_ring(const vertex_xy &vertex, const VERTICES &ring) {
	if (ring.size() == 0) {
		return point_in_polygon_result::EXTERIOR;
	}
	int64_t winding = 0;
	auto prev = ring[0];
	for (size_t i = 1; i < ring.size(); i++) {
		const auto next = ring[i];
		switch (raycast(prev, next, vertex)) {
		case raycast_result::NONE:
			break;
		case raycast_result::UP:
			winding++;
			break;
		case raycast_result::DOWN:
			winding--;
			break;
		case raycast_result::BOUNDARY:
			return point_in_polygon_result::BOUNDARY;
		}
		prev = next;
	}
	return winding == 0 ? point_in_polygon_result::EXTERIOR : point_in_polygon_result::INTERIOR;
}

template <typename VERTICES>
double get_line_length(const VERTICES &line) {
	double length = 0;
	visit_segments(line, [&](const auto &prev, const auto &next) { length += vertex_distance(prev, next); });
	return length;
}

template <typename VERTICES>
double get_line_distance(const vertex_xy &point, const VERTICES &line) {
	SDB_ASSERT(line.size() != 0);
	auto prev = line[0];
	if (line.size() == 1) {
		return vertex_distance(point, prev);
	}
	auto distance_sq = std::numeric_limits<double>::infinity();
	for (size_t i = 1; i < line.size() && distance_sq > 0; i++) {
		const auto next = line[i];
		distance_sq = std::min(distance_sq, vertex_segment_distance_sq(point, prev, next));
		prev = next;
	}
	return std::sqrt(distance_sq);
}

template <typename VERTICES>
double get_ring_signed_area(const VERTICES &ring) {
	if (ring.size() < 3) {
		return 0;
	}
	const auto x0 = ring[0].x;
	double area = 0;
	for (size_t i = 1; i < ring.size() - 1; i++) {
		area += (ring[i].x - x0) * (ring[i - 1].y - ring[i + 1].y);
	}
	return area * 0.5;
}

template <typename POLYGON>
double get_polygon_area(const POLYGON &polygon) {
	double area = 0;
	polygon.visit_rings([&](const auto &ring, const bool is_shell) {
		const auto ring_area = std::abs(get_ring_signed_area(ring));
		area += is_shell ? ring_area : -ring_area;
	});
	return area;
}

template <typename POLYGON>
double get_polygon_perimeter(const POLYGON &polygon) {
	double perimeter = 0;
	polygon.visit_rings([&](const auto &ring, bool) { perimeter += get_line_length(ring); });
	return perimeter;
}

template <typename VERTEX>
class line_centroid {
public:
	template <typename VERTICES>
	void add_line(const VERTICES &line) {
		visit_segments(line, [&](const VERTEX &prev, const VERTEX &next) {
			const auto length = vertex_distance(prev, next);
			sum = sum + (next + prev) * length;
			total_length += length;
		});
	}

	bool is_empty() const {
		return total_length == 0;
	}

	VERTEX get() const {
		return sum / 2.0 / total_length;
	}

private:
	VERTEX sum = {};
	double total_length = 0;
};

template <typename VERTEX>
class polygon_centroid {
public:
	template <typename POLYGON>
	void add_polygon(const POLYGON &polygon) {
		VERTEX base = {};
		polygon.visit_rings([&](const auto &ring, const bool is_shell) {
			if (ring.size() == 0) {
				return;
			}
			if (is_shell) {
				base = ring[0];
			}
			const auto is_clock = get_ring_signed_area(ring) >= 0;
			const auto sign = is_shell != is_clock ? -1.0 : 1.0;
			visit_segments(ring, [&](const VERTEX &prev, const VERTEX &next) {
				const auto area2 =
				    sign * ((prev.x - base.x) * (next.y - base.y) - (next.x - base.x) * (prev.y - base.y));
				sum = sum + (base + next + prev) * area2;
				total_area2 += area2;
			});
		});
	}

	bool is_empty() const {
		return total_area2 == 0;
	}

	VERTEX get() const {
		return sum / 3.0 / total_area2;
	}

private:
	VERTEX sum = {};
	double total_area2 = 0;
};

} // namespace sgl
