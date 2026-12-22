#include "iresearch/spatial/sgl/sgl.hpp"
#include "iresearch/spatial/sgl/vertices.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/charconv.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <cmath>
#include <new>
#include <queue>
#include <string> // TODO: Remove this, it is only used for error messages in WKT reader
#include <utility>

//======================================================================================================================
// Algorithms
//======================================================================================================================
namespace sgl {

double ops::get_area(const geometry &geom) {
	double area = 0;
	visit_parts_of<geometry_type::POLYGON>(
	    geom, [&](const geometry &polygon) { area = get_polygon_area(polygon_rows<vertex_xy>(polygon), area); });
	return area;
}

double ops::get_length(const geometry &geom) {
	double length = 0;
	visit_parts_of<geometry_type::LINESTRING>(
	    geom, [&](const geometry &line) { length += get_line_length(vertex_rows<vertex_xy>(line)); });
	return length;
}

double ops::get_perimeter(const geometry &geom) {
	double perimeter = 0;
	visit_parts_of<geometry_type::POLYGON>(geom, [&](const geometry &polygon) {
		perimeter = get_polygon_perimeter(polygon_rows<vertex_xy>(polygon), perimeter);
	});
	return perimeter;
}

uint32_t ops::get_total_vertex_count(const geometry &geom) {
	uint32_t count = 0;
	visit_vertex_arrays(geom, [&](const geometry &part) { count += part.get_vertex_count(); });
	return count;
}

int32_t ops::get_max_surface_dimension(const geometry &geom, const bool ignore_empty) {
	int32_t max_dimension = -1;
	visit_parts(geom, [&](const geometry &part) {
		if (part.get_type() == geometry_type::GEOMETRY_COLLECTION) {
			return true;
		}
		if (!ignore_empty || !part.is_empty()) {
			max_dimension = std::max(max_dimension, (static_cast<int32_t>(part.get_type()) - 1) % 3);
		}
		return false;
	});
	return max_dimension;
}

bool ops::get_centroid(const geometry &geom, vertex_xyzm &centroid) {
	switch (get_max_surface_dimension(geom, true)) {
	case 0: {
		vertex_xyzm sum = {};
		uint32_t count = 0;
		visit_parts_of<geometry_type::POINT>(geom, [&](const geometry &point) {
			if (!point.is_empty()) {
				sum = sum + point.get_vertex_xyzm(0);
				count++;
			}
		});
		centroid = sum / count;
		return count != 0;
	}
	case 1: {
		line_centroid<vertex_xyzm> lines;
		visit_parts_of<geometry_type::LINESTRING>(
		    geom, [&](const geometry &line) { lines.add_line(vertex_rows<vertex_xyzm>(line)); });
		centroid = lines.get();
		return !lines.is_empty();
	}
	case 2: {
		polygon_centroid<vertex_xyzm> polygons;
		visit_parts_of<geometry_type::POLYGON>(
		    geom, [&](const geometry &polygon) { polygons.add_polygon(polygon_rows<vertex_xyzm>(polygon)); });
		centroid = polygons.get();
		return !polygons.is_empty();
	}
	default:
		return false;
	}
}

} // namespace sgl

//======================================================================================================================
// Linestring Operations
//======================================================================================================================

namespace sgl {

namespace {

void set_vertex(allocator &alloc, const vertex_xyzm &vertex, geometry &point) {
	const auto width = point.get_vertex_width();
	auto *row = static_cast<char *>(alloc.alloc(width));
	store_vertex(row, width, vertex);
	point.set_vertex_array(row, 1);
}

void append_simple_part(geometry *part, geometry &result) {
	if (result.get_type() != get_multi_type(part->get_type())) {
		result.set_type(geometry_type::GEOMETRY_COLLECTION);
	}
	result.append_part(part);
}

void append_point(allocator &alloc, const vertex_xyzm &vertex, geometry &result) {
	auto *point = alloc.make<geometry>(geometry_type::POINT, result.has_z(), result.has_m());
	set_vertex(alloc, vertex, *point);
	append_simple_part(point, result);
}

class line_walker {
public:
	explicit line_walker(const vertex_rows<vertex_xyzm> &line) : line(line) {
	}

	bool advance_to(const double target) {
		for (; segment + 1 < line.size(); segment++) {
			const auto beg = line[segment];
			const auto end = line[segment + 1];
			const auto segment_length = vertex_distance(beg, end);
			if (length + segment_length >= target) {
				const auto position = segment_length == 0 ? 0 : (target - length) / segment_length;
				vertex = interpolate(beg, end, position);
				return true;
			}
			length += segment_length;
		}
		vertex = line[line.size() - 1];
		return false;
	}

	const vertex_xyzm &get_vertex() const {
		return vertex;
	}

	size_t get_segment() const {
		return std::min(segment, line.size() - 2);
	}

private:
	vertex_rows<vertex_xyzm> line;
	vertex_xyzm vertex = {};
	size_t segment = 0;
	double length = 0;
};

class line_offset {
public:
	line_offset(const vertex_rows<vertex_xyzm> &line, const double offset) : offset(offset) {
		for (size_t i = 1; i < line.size() && offset != 0 && !is_set; i++) {
			set_segment(line[i - 1], line[i]);
		}
	}

	void set_segment(const vertex_xyzm &beg, const vertex_xyzm &end) {
		const auto length = vertex_distance(beg, end);
		if (offset != 0 && length != 0) {
			shift = {-offset * (end.y - beg.y) / length, offset * (end.x - beg.x) / length};
			is_set = true;
		}
	}

	vertex_xyzm apply(vertex_xyzm vertex) const {
		if (is_set) {
			vertex.x += shift.x;
			vertex.y += shift.y;
		}
		return vertex;
	}

private:
	double offset;
	vertex_xy shift = {};
	bool is_set = false;
};

vertex_xyzm interpolate_measure(const vertex_xyzm &beg, const vertex_xyzm &end, const double measure,
                                const size_t m_axis) {
	const auto beg_m = beg[m_axis];
	auto vertex = beg + (end - beg) * ((measure - beg_m) / (end[m_axis] - beg_m));
	vertex[m_axis] = measure;
	return vertex;
}

} // namespace

bool linestring::is_closed(const geometry &geom) {
	D_ASSERT(geom.get_type() == geometry_type::LINESTRING);

	if (geom.get_vertex_count() < 2) {
		return false;
	}

	const auto first = geom.get_vertex_xyzm(0);
	const auto last = geom.get_vertex_xyzm(geom.get_vertex_count() - 1);

	// TODO: Make this robust
	return first.x == last.x && first.y == last.y && first.z == last.z && first.m == last.m;
}

bool multi_linestring::is_closed(const geometry &geom) {
	D_ASSERT(geom.get_type() == geometry_type::MULTI_LINESTRING);

	const auto tail = geom.get_last_part();
	if (!tail) {
		return false;
	}

	auto part = tail;
	do {
		part = part->get_next();
		if (!linestring::is_closed(*part)) {
			return false;
		}
	} while (part != tail);

	return true;
}

bool linestring::interpolate(const geometry &geom, double frac, vertex_xyzm &out) {
	if (std::isnan(frac) || geom.get_type() != geometry_type::LINESTRING || geom.is_empty()) {
		return false;
	}
	const vertex_rows<vertex_xyzm> line(geom);
	const auto length = get_line_length(line);
	if (frac >= 1) {
		out = line[line.size() - 1];
		return true;
	}
	if (frac <= 0 || length == 0) {
		out = line[0];
		return true;
	}
	line_walker walker(line);
	walker.advance_to(length * frac);
	out = walker.get_vertex();
	return true;
}

void linestring::interpolate_points(allocator &alloc, const geometry &geom, double frac, geometry &result) {
	result.set_z(geom.has_z());
	result.set_m(geom.has_m());
	result.set_type(geometry_type::POINT);

	if (geom.get_type() != geometry_type::LINESTRING || geom.is_empty() || std::isnan(frac)) {
		return;
	}

	const vertex_rows<vertex_xyzm> line(geom);
	if (frac >= 1) {
		set_vertex(alloc, line[line.size() - 1], result);
		return;
	}
	const auto step = get_line_length(line) * frac;
	if (step <= 0) {
		set_vertex(alloc, line[0], result);
		return;
	}

	result.set_type(geometry_type::MULTI_POINT);
	line_walker walker(line);
	for (auto target = step; walker.advance_to(target); target += step) {
		append_point(alloc, walker.get_vertex(), result);
	}
}

bool linestring::interpolate_point(const geometry &linear_geom, const geometry &point_geom, double &out_measure) {
	if (linear_geom.get_type() != geometry_type::LINESTRING || point_geom.get_type() != geometry_type::POINT) {
		return false;
	}
	if (!linear_geom.has_m() || linear_geom.get_vertex_count() < 2 || point_geom.is_empty()) {
		return false;
	}

	const vertex_rows<vertex_xy> line(linear_geom);
	const auto m_axis = linear_geom.has_z() ? 3 : 2;
	const auto point = point_geom.get_vertex_xy(0);
	auto min_distance_sq = std::numeric_limits<double>::max();
	for (size_t i = 1; i < line.size(); i++) {
		const auto position = get_segment_position(point, line[i - 1], line[i]);
		const auto distance_sq = (point - sgl::interpolate(line[i - 1], line[i], position)).norm_sq();
		if (distance_sq < min_distance_sq) {
			min_distance_sq = distance_sq;
			const auto beg_m = line.get(i - 1, m_axis);
			out_measure = beg_m + position * (line.get(i, m_axis) - beg_m);
		}
	}
	return true;
}

void linestring::locate_along(allocator &alloc, const geometry &linear_geom, double measure, double offset,
                              geometry &out_geom) {
	const vertex_rows<vertex_xyzm> line(linear_geom);
	if (line.size() < 2) {
		return;
	}

	const auto m_axis = linear_geom.has_z() ? 3 : 2;
	line_offset shift(line, offset);
	for (size_t i = 1; i < line.size(); i++) {
		const auto prev = line[i - 1];
		const auto next = line[i];
		const auto is_last = i + 1 == line.size();
		if (prev == next && !is_last) {
			continue;
		}
		shift.set_segment(prev, next);
		const auto [min_measure, max_measure] = std::minmax({prev[m_axis], next[m_axis]});
		if (prev[m_axis] == measure) {
			append_point(alloc, shift.apply(prev), out_geom);
		} else if (min_measure < measure && measure < max_measure) {
			append_point(alloc, shift.apply(interpolate_measure(prev, next, measure, m_axis)), out_geom);
		} else if (is_last && next[m_axis] == measure) {
			append_point(alloc, shift.apply(next), out_geom);
		}
	}
}

namespace {

class vertex_vec {
public:
	vertex_vec(allocator &alloc, uint32_t vertex_width)
	    : alloc(alloc), vertex_width(vertex_width), vertex_count(0), vertex_total(0), vertex_array(nullptr) {
	}

	void push_back(const vertex_xyzm &vertex) {
		reserve(vertex_count + 1);
		store_vertex(vertex_array + vertex_count * vertex_width, vertex_width, vertex);
		vertex_count++;
	}

	void reserve(uint32_t new_size) {
		if (new_size > vertex_total) {
			if (vertex_array == nullptr) {
				const auto new_total = std::max(new_size, static_cast<uint32_t>(4));
				vertex_array = static_cast<char *>(alloc.alloc(new_total * vertex_width));
				vertex_total = new_total;
			} else {
				const auto new_total = std::max(new_size, vertex_total * 2);
				vertex_array = static_cast<char *>(
				    alloc.realloc(vertex_array, vertex_total * vertex_width, new_total * vertex_width));
				vertex_total = new_total;
			}
		}
	}

	uint32_t size() const {
		return vertex_count;
	}

	void assign_and_give_ownership(geometry &geom) {
		D_ASSERT(geom.get_type() == geometry_type::LINESTRING || geom.get_type() == geometry_type::POINT);
		D_ASSERT(geom.get_vertex_width() == vertex_width);

		geom.set_vertex_array(vertex_array, vertex_count);
		vertex_array = nullptr; // Transfer ownership to the geometry
		vertex_count = 0;       // Reset the count since the geometry now owns the data
		vertex_total = 0;       // Reset the total size since the geometry now owns the data
	}

private:
	allocator &alloc;
	uint32_t vertex_width;
	uint32_t vertex_count;
	uint32_t vertex_total;
	char *vertex_array;
};

} // namespace

void linestring::locate_between(allocator &alloc, const geometry &linear_geom, double measure_lower,
                                double measure_upper, double offset, geometry &out_geom) {
	const vertex_rows<vertex_xyzm> line(linear_geom);
	if (line.size() < 2 || measure_lower > measure_upper) {
		return;
	}

	const auto has_z = linear_geom.has_z();
	const auto m_axis = has_z ? 3 : 2;
	const auto is_inside = [&](const double measure) {
		return measure_lower <= measure && measure <= measure_upper;
	};

	vertex_vec vertices(alloc, linear_geom.get_vertex_width());
	const auto finish_part = [&] {
		if (vertices.size() == 0) {
			return;
		}
		auto *part = alloc.make<geometry>(vertices.size() == 1 ? geometry_type::POINT : geometry_type::LINESTRING,
		                                  has_z, true);
		vertices.assign_and_give_ownership(*part);
		append_simple_part(part, out_geom);
	};

	line_offset shift(line, offset);
	for (size_t i = 1; i < line.size(); i++) {
		const auto prev = line[i - 1];
		const auto next = line[i];
		if (prev == next) {
			continue;
		}
		const auto prev_m = prev[m_axis];
		const auto next_m = next[m_axis];
		shift.set_segment(prev, next);

		const auto is_entering_up = prev_m < measure_lower && measure_lower < next_m;
		const auto is_entering_down = prev_m > measure_upper && measure_upper > next_m;
		if (is_inside(prev_m)) {
			vertices.push_back(shift.apply(prev));
		} else if (is_entering_up || is_entering_down) {
			const auto bound = is_entering_up ? measure_lower : measure_upper;
			vertices.push_back(shift.apply(interpolate_measure(prev, next, bound, m_axis)));
		}

		const auto is_leaving_up = prev_m < measure_upper && measure_upper < next_m;
		const auto is_leaving_down = prev_m > measure_lower && measure_lower > next_m;
		if (is_leaving_up || is_leaving_down) {
			const auto bound = is_leaving_up ? measure_upper : measure_lower;
			vertices.push_back(shift.apply(interpolate_measure(prev, next, bound, m_axis)));
		}
		if (!is_inside(next_m)) {
			finish_part();
		}
	}
	const auto last = line[line.size() - 1];
	if (is_inside(last[m_axis])) {
		vertices.push_back(shift.apply(last));
	}
	finish_part();
}

// TODO: Make use of prepared geometry to accelerate this operation
double linestring::line_locate_point(const geometry &line_geom, const geometry &point_geom) {
	D_ASSERT(line_geom.get_type() == geometry_type::LINESTRING);
	D_ASSERT(point_geom.get_type() == geometry_type::POINT);
	D_ASSERT(!line_geom.is_empty() && !point_geom.is_empty());

	const auto point = point_geom.get_vertex_xy(0);
	double length = 0;
	double closest_length = 0;
	auto closest_distance_sq = std::numeric_limits<double>::max();
	visit_segments(vertex_rows<vertex_xy>(line_geom), [&](const vertex_xy &prev, const vertex_xy &next) {
		const auto position = get_segment_position(point, prev, next);
		const auto distance_sq = (point - sgl::interpolate(prev, next, position)).norm_sq();
		const auto segment_length = vertex_distance(prev, next);
		if (distance_sq < closest_distance_sq) {
			closest_distance_sq = distance_sq;
			closest_length = length + position * segment_length;
		}
		length += segment_length;
	});
	return closest_length == 0 ? 0 : closest_length / length;
}

void linestring::substring(allocator &alloc, const geometry &geom, double beg_frac, double end_frac, geometry &result) {
	result.set_type(geometry_type::LINESTRING);
	result.set_z(geom.has_z());
	result.set_m(geom.has_m());

	if (geom.get_type() != geometry_type::LINESTRING) {
		return;
	}
	if (geom.is_empty()) {
		if (beg_frac == end_frac) {
			result.set_type(geometry_type::POINT);
		}
		return;
	}
	if (std::isnan(beg_frac) || std::isnan(end_frac) || beg_frac > end_frac) {
		return;
	}

	beg_frac = std::clamp(beg_frac, 0.0, 1.0);
	end_frac = std::clamp(end_frac, 0.0, 1.0);
	if (beg_frac == end_frac) {
		result.set_type(geometry_type::POINT);
		vertex_xyzm point = {};
		interpolate(geom, beg_frac, point);
		set_vertex(alloc, point, result);
		return;
	}

	const vertex_rows<vertex_xyzm> line(geom);
	const auto width = geom.get_vertex_width();
	if (line.size() == 1) {
		auto *rows = static_cast<char *>(alloc.alloc(width * 2));
		store_vertex(rows, width, line[0]);
		store_vertex(rows + width, width, line[0]);
		result.set_vertex_array(rows, 2);
		return;
	}

	const auto length = get_line_length(line);
	if (length == 0 || (beg_frac == 0 && end_frac == 1)) {
		result.set_vertex_array(geom.get_vertex_array(), line.size());
		return;
	}

	line_walker walker(line);
	walker.advance_to(length * beg_frac);
	const auto beg = walker.get_vertex();
	const auto beg_segment = walker.get_segment();
	walker.advance_to(length * end_frac);
	const auto inner_count = walker.get_segment() - beg_segment;

	auto *rows = static_cast<char *>(alloc.alloc((inner_count + 2) * width));
	store_vertex(rows, width, beg);
	memcpy(rows + width, geom.get_vertex_array() + (beg_segment + 1) * width, inner_count * width);
	store_vertex(rows + (inner_count + 1) * width, width, walker.get_vertex());
	result.set_vertex_array(rows, inner_count + 2);
}

void polygon::init_from_bbox(allocator &alloc, double min_x, double min_y, double max_x, double max_y,
                             geometry &result) {
	result.set_type(geometry_type::POLYGON);
	result.set_z(false);
	result.set_m(false);

	const auto ring_mem = alloc.alloc(sizeof(geometry));
	const auto ring_ptr = new (ring_mem) geometry(geometry_type::LINESTRING, false, false);

	const auto data_mem = alloc.alloc(2 * sizeof(double) * 5);
	const auto data_ptr = static_cast<double *>(data_mem);

	data_ptr[0] = min_x;
	data_ptr[1] = min_y;

	data_ptr[2] = min_x;
	data_ptr[3] = max_y;

	data_ptr[4] = max_x;
	data_ptr[5] = max_y;

	data_ptr[6] = max_x;
	data_ptr[7] = min_y;

	data_ptr[8] = min_x;
	data_ptr[9] = min_y;

	ring_ptr->set_vertex_array(data_mem, 5);
	result.append_part(ring_ptr);
}

} // namespace sgl
//======================================================================================================================
// Linear Referencing
//======================================================================================================================

namespace sgl {

namespace {

template <typename CALLBACK>
void locate_in_parts(allocator &alloc, const geometry &geom, const double measure_lower, const double measure_upper,
                     geometry &result, CALLBACK &&locate_in_line) {
	if (!geom.has_m()) {
		return;
	}
	const auto m_axis = geom.has_z() ? 3 : 2;
	visit_simple_parts(geom, [&](const geometry &part) {
		if (part.is_empty()) {
			return;
		}
		if (part.get_type() != geometry_type::POINT) {
			locate_in_line(part.get_type() == geometry_type::POLYGON ? *part.get_first_part() : part);
			return;
		}
		const auto vertex = part.get_vertex_xyzm(0);
		if (measure_lower <= vertex[m_axis] && vertex[m_axis] <= measure_upper) {
			append_point(alloc, vertex, result);
		}
	});
}

} // namespace

void ops::locate_along(allocator &alloc, const geometry &geom, double measure, double offset, geometry &out_geom) {
	locate_in_parts(alloc, geom, measure, measure, out_geom, [&](const geometry &line) {
		linestring::locate_along(alloc, line, measure, offset, out_geom);
	});
}

void ops::locate_between(allocator &alloc, const geometry &geom, double measure_lower, double measure_upper,
                         double offset, geometry &out_geom) {
	const auto type = geom.get_type();
	const auto is_points = type == geometry_type::POINT || type == geometry_type::MULTI_POINT;
	out_geom.set_type(is_points ? geometry_type::MULTI_POINT : geometry_type::MULTI_LINESTRING);
	locate_in_parts(alloc, geom, measure_lower, measure_upper, out_geom, [&](const geometry &line) {
		linestring::locate_between(alloc, line, measure_lower, measure_upper, offset, out_geom);
	});
}

} // namespace sgl

//======================================================================================================================
// Extraction
//======================================================================================================================
namespace sgl {

void geometry::filter_parts(void *state, bool (*select_callback)(void *state, const geometry *part),
                            void (*handle_callback)(void *state, geometry *part)) {

	auto tail = get_last_part();

	if (!tail) {
		return;
	}

	auto prev = tail;
	bool shrank = true;

	while (size > 0 && (prev != tail || shrank)) {
		shrank = false;
		auto curr = prev->next;
		auto next = curr->next;

		if (select_callback(state, curr)) {

			// Unlink the current part
			prev->next = next;
			size--;
			shrank = true;

			if (curr == tail) {
				// We removed the tail, update the tail pointer
				tail = prev;
				data = tail;
			}

			// Before passing this to the handle function,
			// null the relationship pointers
			curr->prnt = nullptr;
			curr->next = nullptr;

			// Pass on to the handle callback
			handle_callback(state, curr);

		} else {
			prev = curr;
		}
	}

	if (size == 0) {
		// We extracted everything. Reset the data pointer
		data = nullptr;
	}
}

namespace {

struct part_extractor {
	geometry_type type;
	geometry &result;
};

bool select_part(void *state, const geometry *part) {
	const auto type = static_cast<part_extractor *>(state)->type;
	return part->get_type() == type || part->get_type() == get_multi_type(type) ||
	       part->get_type() == geometry_type::GEOMETRY_COLLECTION;
}

void handle_part(void *state, geometry *part) {
	const auto &extractor = *static_cast<part_extractor *>(state);
	if (part->get_type() == extractor.type) {
		extractor.result.append_part(part);
	} else {
		part->filter_parts(state, select_part, handle_part);
	}
}

} // namespace

// TODO: Make these non-recursive
void ops::extract_parts(geometry &geom, const geometry_type type, geometry &result) {
	result.set_type(get_multi_type(type));
	result.set_z(geom.has_z());
	result.set_m(geom.has_m());

	part_extractor extractor {type, result};
	geom.filter_parts(&extractor, select_part, handle_part);
}

} // namespace sgl
//======================================================================================================================
// Distance
//======================================================================================================================

namespace sgl {

namespace {

// TODO: Make robust
// Returns the orientation of the triplet (p, q, r)
// 0 if collinear, >0 if clockwise, <0 if counter-clockwise
int orient2d_fast(const vertex_xy &p, const vertex_xy &q, const vertex_xy &r) {
	const auto det_l = (p.x - r.x) * (q.y - r.y);
	const auto det_r = (p.y - r.y) * (q.x - r.x);
	const auto det = det_l - det_r;
	return (det > 0) - (det < 0);
}

// Check if point P, known to be collinear with segment QR, lies within the extent of QR (and therefore on it)
bool point_on_segment(const vertex_xy &p, const vertex_xy &q, const vertex_xy &r) {
	return p.x >= std::min(q.x, r.x) && p.x <= std::max(q.x, r.x) && p.y >= std::min(q.y, r.y) &&
	       p.y <= std::max(q.y, r.y);
}

bool segment_intersects(const vertex_xy &a1, const vertex_xy &a2, const vertex_xy &b1, const vertex_xy &b2) {
	// Check if two segments intersect using the orientation method
	// Handle degenerate cases where a segment is actually a single point
	const bool a_is_point = (a1.x == a2.x && a1.y == a2.y);
	const bool b_is_point = (b1.x == b2.x && b1.y == b2.y);

	if (a_is_point && b_is_point) {
		// Both are points: intersect only if identical
		return (a1.x == b1.x && a1.y == b1.y);
	}
	if (a_is_point) {
		// A is a point: check if A lies on segment B
		return orient2d_fast(b1, b2, a1) == 0 && point_on_segment(a1, b1, b2);
	}
	if (b_is_point) {
		// B is a point: check if B lies on segment A
		return orient2d_fast(a1, a2, b1) == 0 && point_on_segment(b1, a1, a2);
	}

	const auto o1 = orient2d_fast(a1, a2, b1);
	const auto o2 = orient2d_fast(a1, a2, b2);
	const auto o3 = orient2d_fast(b1, b2, a1);
	const auto o4 = orient2d_fast(b1, b2, a2);

	if (o1 != o2 && o3 != o4) {
		return true; // Segments intersect
	}

	if (o1 == 0 && point_on_segment(b1, a1, a2)) {
		return true; // b1 is collinear with a1 and a2, and lies on segment A
	}
	if (o2 == 0 && point_on_segment(b2, a1, a2)) {
		return true; // b2 is collinear with a1 and a2, and lies on segment A
	}
	if (o3 == 0 && point_on_segment(a1, b1, b2)) {
		return true; // a1 is collinear with b1 and b2, and lies on segment B
	}
	if (o4 == 0 && point_on_segment(a2, b1, b2)) {
		return true; // a2 is collinear with b1 and b2, and lies on segment B
	}

	return false; // Segments do not intersect
}

bool has_nan(const vertex_xy &vertex) {
	return std::isnan(vertex.x) || std::isnan(vertex.y);
}

double segment_segment_distance_sq(const vertex_xy &a1, const vertex_xy &a2, const vertex_xy &b1, const vertex_xy &b2) {
	if (segment_intersects(a1, a2, b1, b2) && !has_nan(a1) && !has_nan(a2) && !has_nan(b1) && !has_nan(b2)) {
		return 0.0; // Segments intersect, distance is zero
	}

	const auto a_to_b = std::min(vertex_segment_distance_sq(a1, b1, b2), vertex_segment_distance_sq(a2, b1, b2));
	const auto b_to_a = std::min(vertex_segment_distance_sq(b1, a1, a2), vertex_segment_distance_sq(b2, a1, a2));
	const auto is_unknown = std::isnan(a_to_b) || std::isnan(b_to_a);
	return is_unknown ? std::numeric_limits<double>::infinity() : std::min(a_to_b, b_to_a);
}

point_in_polygon_result locate_in_ring(const vertex_xy &vertex, const geometry &ring) {
	D_ASSERT(ring.get_type() == geometry_type::LINESTRING);
	if (ring.is_prepared()) {
		return static_cast<const prepared_geometry &>(ring).contains(vertex);
	}
	return locate_in_ring(vertex, vertex_rows<vertex_xy>(ring));
}

//----------------------------------------------------------------------------------------------------------------------
// Distance Cases
//----------------------------------------------------------------------------------------------------------------------

struct distance_result {
	double distance;

	explicit distance_result(const double start) : distance(start) {
	}

	void set(const double &dist) {
		distance = std::min(distance, dist);
	}
};

bool distance_vertex_lines(const vertex_xy &vertex, const geometry &line, distance_result &result) {
	D_ASSERT(!line.is_multi_part());

	if (line.is_empty()) {
		return false;
	}

	// Special case: prepared. This is only a fast path, fall through to the loop below if it yields no distance
	if (line.is_prepared() && line.get_vertex_count() > 1) {
		double dist = 0;
		if (static_cast<const prepared_geometry &>(line).try_get_distance(vertex, dist)) {
			result.set(dist);
			return true;
		}
	}

	result.set(get_line_distance(vertex, vertex_rows<vertex_xy>(line)));
	return true;
}

bool distance_vertex_polyg(const vertex_xy &vertex, const geometry &polygon, distance_result &result) {
	D_ASSERT(polygon.get_type() == geometry_type::POLYGON);

	if (polygon.is_empty()) {
		return false;
	}

	const auto shell = polygon.get_first_part();
	switch (locate_in_ring(vertex, *shell)) {
	case point_in_polygon_result::EXTERIOR:
		return distance_vertex_lines(vertex, *shell, result);
	case point_in_polygon_result::INTERIOR:
		// We need to check the holes
		for (auto ring = shell->get_next(); ring != shell; ring = ring->get_next()) {
			if (locate_in_ring(vertex, *ring) != point_in_polygon_result::EXTERIOR) {
				// A point can only be inside a single hole, so we can stop here
				// (holes cant overlap if the polygon is valid)
				return distance_vertex_lines(vertex, *ring, result);
			}
		}
		// The point is inside the polygon and not inside any holes
		// fall-through
	case point_in_polygon_result::BOUNDARY:
	default:
		result.set(0.0);
		return true;
	}
}

bool distance_lines_lines(const geometry &lhs, const geometry &rhs, distance_result &result) {
	D_ASSERT(lhs.get_type() == geometry_type::LINESTRING);
	D_ASSERT(rhs.get_type() == geometry_type::LINESTRING);

	if (lhs.is_empty() || rhs.is_empty()) {
		// If either linestring is empty, return false;
		return false;
	}

	if (lhs.is_prepared() && rhs.is_prepared()) {
		// Both linestrings are prepared, so we can try the indexed distance first.
		// This is only a fast path: if it does not produce a distance (e.g. because every segment is zero-length,
		// which the indexed search skips), fall through to the loops below, which handle those cases.
		auto &lhs_prep = static_cast<const prepared_geometry &>(lhs);
		auto &rhs_prep = static_cast<const prepared_geometry &>(rhs);
		double dist = 0;
		if (lhs_prep.try_get_distance(rhs_prep, dist)) {
			result.set(dist);
			return true;
		}
	}

	const vertex_rows<vertex_xy> lhs_line(lhs);
	const vertex_rows<vertex_xy> rhs_line(rhs);
	if (lhs_line.size() == 1) {
		return distance_vertex_lines(lhs_line[0], rhs, result);
	}
	if (rhs_line.size() == 1) {
		return distance_vertex_lines(rhs_line[0], lhs, result);
	}

	auto distance_sq = std::numeric_limits<double>::infinity();
	visit_segments(lhs_line, [&](const vertex_xy &lhs_prev, const vertex_xy &lhs_next) {
		visit_segments(rhs_line, [&](const vertex_xy &rhs_prev, const vertex_xy &rhs_next) {
			distance_sq = std::min(distance_sq, segment_segment_distance_sq(lhs_prev, lhs_next, rhs_prev, rhs_next));
		});
	});
	result.set(std::sqrt(distance_sq));
	return true;
}

bool distance_lines_polyg(const geometry &lhs, const geometry &rhs, distance_result &result) {
	D_ASSERT(lhs.get_type() == geometry_type::LINESTRING);
	D_ASSERT(rhs.get_type() == geometry_type::POLYGON);

	if (lhs.is_empty() || rhs.is_empty()) {
		// If either linestring or polygon is empty, return false;
		return false;
	}

	const auto lhs_vertex = lhs.get_vertex_xy(0);
	const auto shell = rhs.get_first_part();
	if (locate_in_ring(lhs_vertex, *shell) == point_in_polygon_result::EXTERIOR) {
		// The linestring is either outside the polygon, or intersects somewhere on the boundary
		// - If the linestring were completely inside, then _all_ vertices would be inside
		return distance_lines_lines(lhs, *shell, result);
	}

	// Get the distance to each ring
	for (auto ring = shell->get_next(); ring != shell; ring = ring->get_next()) {
		distance_lines_lines(lhs, *ring, result);
	}

	for (auto ring = shell->get_next(); ring != shell; ring = ring->get_next()) {
		// The linestring is either completely in the hole, or intersects somewhere on hole boundary
		// Regardless, we already have the distance to the hole
		if (locate_in_ring(lhs_vertex, *ring) != point_in_polygon_result::EXTERIOR) {
			return true;
		}
	}

	// Otherwise, we must be partly inside the polygon, at which point the distance is 0
	result.set(0.0);
	return true;
}

bool distance_polyg_polyg(const geometry &lhs, const geometry &rhs, distance_result &result) {
	D_ASSERT(lhs.get_type() == geometry_type::POLYGON);
	D_ASSERT(rhs.get_type() == geometry_type::POLYGON);

	if (lhs.is_empty() || rhs.is_empty()) {
		// If either polygon is empty, return false;
		return false;
	}

	const auto lhs_shell = lhs.get_first_part();
	const auto rhs_shell = rhs.get_first_part();
	if (lhs_shell->is_empty() || rhs_shell->is_empty()) {
		return false;
	}

	const auto lhs_vert = lhs_shell->get_vertex_xy(0);
	const auto rhs_vert = rhs_shell->get_vertex_xy(0);

	const auto lhs_loc = locate_in_ring(lhs_vert, *rhs_shell);
	const auto rhs_loc = locate_in_ring(rhs_vert, *lhs_shell);

	if (lhs_loc == point_in_polygon_result::EXTERIOR && rhs_loc == point_in_polygon_result::EXTERIOR) {
		// The polygons are completely disjoint, or intersect on the boundary
		return distance_lines_lines(*lhs_shell, *rhs_shell, result);
	}

	for (auto lhs_ring = lhs_shell->get_next(); lhs_ring != lhs_shell; lhs_ring = lhs_ring->get_next()) {
		if (locate_in_ring(rhs_vert, *lhs_ring) != point_in_polygon_result::EXTERIOR) {
			// One polygon is inside the hole of the other, or they intersect on one of the holes.
			return distance_lines_lines(*lhs_ring, *rhs_shell, result);
		}
	}

	for (auto rhs_ring = rhs_shell->get_next(); rhs_ring != rhs_shell; rhs_ring = rhs_ring->get_next()) {
		if (locate_in_ring(lhs_vert, *rhs_ring) != point_in_polygon_result::EXTERIOR) {
			// One polygon is inside the hole of the other, or they intersect on one of the holes.
			return distance_lines_lines(*lhs_shell, *rhs_ring, result);
		}
	}

	// Otherwise, the polygons must have some intersection, so the distance is 0
	result.set(0.0);
	return true;
}

bool distance_dispatch(const geometry &lhs, const geometry &rhs, distance_result &result) {
	D_ASSERT(!lhs.is_multi_geom());
	D_ASSERT(!rhs.is_multi_geom());

	if (lhs.get_type() > rhs.get_type()) {
		return distance_dispatch(rhs, lhs, result);
	}

	if (lhs.get_type() == geometry_type::POINT) {
		if (lhs.is_empty()) {
			return false;
		}
		const auto vertex = lhs.get_vertex_xy(0);
		return rhs.get_type() == geometry_type::POLYGON ? distance_vertex_polyg(vertex, rhs, result)
		                                                : distance_vertex_lines(vertex, rhs, result);
	}
	if (rhs.get_type() == geometry_type::LINESTRING) {
		return distance_lines_lines(lhs, rhs, result);
	}
	return lhs.get_type() == geometry_type::LINESTRING ? distance_lines_polyg(lhs, rhs, result)
	                                                   : distance_polyg_polyg(lhs, rhs, result);
}

} // namespace

bool ops::get_euclidean_distance(const geometry &lhs_geom, const geometry &rhs_geom, double &result) {

	// Start out with infinite distance
	distance_result distance_result(std::numeric_limits<double>::infinity());

	bool found = false;

	visit_simple_parts(lhs_geom, [&](const geometry &lhs) {
		visit_simple_parts(rhs_geom, [&](const geometry &rhs) {
			if (distance_dispatch(lhs, rhs, distance_result)) {
				found = true;
			}
		});
	});

	result = distance_result.distance;

	return found;
}

} // namespace sgl

//======================================================================================================================
// Vertex Operations
//======================================================================================================================
namespace sgl {

namespace {

template <typename CALLBACK>
void replace_vertices(allocator &alloc, geometry &geom, CALLBACK &&callback) {
	visit_vertex_arrays(geom, [&](geometry &part) {
		const vertex_rows<vertex_xyzm> vertices(part);
		const auto width = part.get_vertex_width();
		auto *rows = static_cast<char *>(alloc.alloc(vertices.size() * width));
		for (size_t i = 0; i < vertices.size(); i++) {
			store_vertex(rows + i * width, width, callback(vertices, i));
		}
		part.set_vertex_array(rows, vertices.size());
	});
}

void force_vertex_zm(allocator &alloc, geometry &geom, const bool set_z, const bool set_m, const double default_z,
                     const double default_m) {
	const auto has_z = geom.has_z();
	const auto has_m = geom.has_m();
	if (has_z == set_z && has_m == set_m) {
		return;
	}

	const vertex_rows<vertex_xy> vertices(geom);
	const auto width = sizeof(double) * (2 + set_z + set_m);
	auto *rows = static_cast<char *>(alloc.alloc(vertices.size() * width));
	const auto fill_axis = [&](const size_t target_axis, const bool exists, const size_t axis, const double value) {
		for (size_t i = 0; i < vertices.size(); i++) {
			const auto ordinate = exists ? vertices.get(i, axis) : value;
			memcpy(rows + i * width + target_axis * sizeof(double), &ordinate, sizeof(double));
		}
	};

	for (size_t i = 0; i < vertices.size(); i++) {
		const auto vertex = vertices[i];
		memcpy(rows + i * width, &vertex, sizeof(vertex_xy));
	}
	if (set_z) {
		fill_axis(2, has_z, 2, default_z);
	}
	if (set_m) {
		fill_axis(2 + set_z, has_m, 2 + has_z, default_m);
	}
	geom.set_vertex_array(rows, vertices.size());
}

} // namespace

namespace ops {

void flip_vertices(allocator &allocator, geometry &geom) {
	replace_vertices(allocator, geom, [](const auto &vertices, const size_t index) {
		auto vertex = vertices[index];
		std::swap(vertex.x, vertex.y);
		return vertex;
	});
}

void reverse_vertices(allocator &allocator, geometry &geom) {
	replace_vertices(allocator, geom, [](const auto &vertices, const size_t index) {
		return vertices[vertices.size() - 1 - index];
	});
}

void affine_transform(allocator &allocator, geometry &geom, const affine_matrix &matrix) {
	const auto has_z = geom.has_z();
	const auto has_m = geom.has_m();
	const auto m_axis = has_z ? 3 : 2;
	replace_vertices(allocator, geom, [&](const auto &vertices, const size_t index) {
		const auto vertex = vertices[index];
		auto result = matrix.apply_xyz({vertex.x, vertex.y, has_z ? vertex.z : 0, vertex.m});
		if (has_m) {
			result[m_axis] = vertex[m_axis];
		}
		return result;
	});
}

void collect_vertices(allocator &alloc, const geometry &geom, geometry &result) {
	const auto has_z = geom.has_z();
	const auto has_m = geom.has_m();

	// Initialize the new result multipoint
	result.set_type(geometry_type::MULTI_POINT);
	result.set_z(has_z);
	result.set_m(has_m);

	visit_vertex_arrays(geom, [&](const geometry &part) {
		for (uint32_t i = 0; i < part.get_vertex_count(); i++) {
			auto *point = alloc.make<geometry>(geometry_type::POINT, has_z, has_m);
			point->set_vertex_array(part.get_vertex_array() + i * part.get_vertex_width(), 1);
			result.append_part(point);
		}
	});
}

void force_zm(allocator &alloc, geometry &geom, const bool set_z, const bool set_m, const double default_z,
              const double default_m) {
	visit_parts(
	    geom,
	    [&](geometry &part) {
		    if (!part.is_multi_part() && !part.is_empty()) {
			    force_vertex_zm(alloc, part, set_z, set_m, default_z, default_m);
		    }
		    return part.is_multi_part();
	    },
	    [&](geometry &part) {
		    part.set_z(set_z);
		    part.set_m(set_m);
	    });
}

} // namespace ops

} // namespace sgl
//======================================================================================================================
// Prepared Geometry
//======================================================================================================================
namespace sgl {

void prepared_geometry::make(allocator &allocator, const geometry &geom, prepared_geometry &result) {

	result.set_z(geom.has_z());
	result.set_m(geom.has_m());
	result.set_type(geom.get_type());

	if (!geom.is_multi_part()) {
		result.set_vertex_array(geom.get_vertex_array(), geom.get_vertex_count());
	} else {
		// Multi-part geometry
		const auto tail = geom.get_last_part();
		if (tail) {
			auto head = tail;
			do {
				head = head->get_next();
				const auto part_mem = allocator.alloc(sizeof(prepared_geometry));
				const auto part_ptr = new (part_mem) prepared_geometry();
				make(allocator, *head, *part_ptr);
				result.append_part(part_ptr);
			} while (head != tail);
		}
	}
	result.build(allocator);
}

void prepared_geometry::build(allocator &allocator) {
	const auto geom_type = get_type();

	if (geom_type != geometry_type::LINESTRING) {
		return; // Only LINESTRINGs are prepared for now
	}

	const auto vertex_count = get_vertex_count();

	if (vertex_count == 0) {
		return; // Nothing to prepare
	}

	// Use these constants
	constexpr auto MAX_DEPTH = prepared_index::MAX_DEPTH;
	constexpr auto NODE_SIZE = prepared_index::NODE_SIZE;

	uint32_t layer_bound[MAX_DEPTH] = {};
	uint32_t layer_count = 0;

	const uint32_t count = (vertex_count + NODE_SIZE - 1) / NODE_SIZE;
	while (true) {
		layer_bound[layer_count] = static_cast<uint32_t>(
		    std::ceil(static_cast<double>(count) / std::pow(static_cast<double>(NODE_SIZE), layer_count)));

		if (layer_bound[layer_count++] <= 1) {
			break; // We have reached the last layer
		}
	}

	std::reverse(layer_bound, layer_bound + layer_count);

	index.items_count = vertex_count;

	// Allocate the layers
	index.level_array =
	    static_cast<prepared_index::level *>(allocator.alloc(sizeof(prepared_index::level) * layer_count));
	index.level_count = layer_count;

	for (uint32_t i = 0; i < layer_count; i++) {
		index.level_array[i].entry_count = layer_bound[i];
		index.level_array[i].entry_array =
		    static_cast<extent_xy *>(allocator.alloc(sizeof(extent_xy) * layer_bound[i]));
	}

	// Fill lower layer
	const vertex_rows<vertex_xy> vertices(*this);
	const auto &last_entry = index.level_array[layer_count - 1];
	for (uint32_t i = 0; i < last_entry.entry_count; i++) {
		auto &box = last_entry.entry_array[i];
		box = extent_xy::smallest();

		const auto beg = i * NODE_SIZE;

		// We add +1 to the node size here, to get not just the start point of the segment, but also the end point,
		// which may be in the next node. This ensures there is no gaps between node bounding boxes.
		const auto end = std::min(beg + NODE_SIZE + 1, vertex_count);

		for (uint32_t j = beg; j < end; j++) {
			box.extend(vertices[j]);
		}
	}

	// Now fill the upper layers (if we got any)
	for (int64_t i = static_cast<int64_t>(index.level_count) - 2; i >= 0; i--) {
		const auto &prev = index.level_array[i + 1];
		const auto &curr = index.level_array[i];

		for (uint32_t j = 0; j < curr.entry_count; j++) {
			auto &box = curr.entry_array[j];
			box = extent_xy::smallest();

			const auto beg = j * NODE_SIZE;
			const auto end = std::min(beg + NODE_SIZE, prev.entry_count);

			for (uint32_t k = beg; k < end; k++) {
				box.extend(prev.entry_array[k]);
			}
		}
	}

	// Mark this geometry as prepared
	set_prepared(true);
}

namespace {

// The vertices of the segments in a leaf. We +1 to the node size to get the end index, because the last segment
// spans across the end of the node. And our indexes are always sequential.
vertex_rows<vertex_xy> get_leaf_vertices(const prepared_geometry &line, const uint32_t entry) {
	constexpr auto NODE_SIZE = prepared_geometry::prepared_index::NODE_SIZE;
	const auto beg = std::min(entry * NODE_SIZE, line.index.items_count);
	const auto end = std::min(beg + NODE_SIZE + 1, line.index.items_count);
	return vertex_rows<vertex_xy>(line).slice(beg, end);
}

template <typename CALLBACK>
void visit_child_boxes(const prepared_geometry &line, const uint32_t level, const uint32_t entry,
                       CALLBACK &&callback) {
	constexpr auto NODE_SIZE = prepared_geometry::prepared_index::NODE_SIZE;
	const auto &children = line.index.level_array[level + 1];
	const auto end = std::min((entry + 1) * NODE_SIZE, children.entry_count);
	for (auto i = entry * NODE_SIZE; i < end; i++) {
		callback(i, children.entry_array[i]);
	}
}

} // namespace

point_in_polygon_result prepared_geometry::contains(const vertex_xy &vert) const {
	if (!is_prepared() || get_vertex_count() < 3) {
		return point_in_polygon_result::EXTERIOR;
	}

	constexpr auto NODE_SIZE = prepared_index::NODE_SIZE;
	constexpr auto MAX_DEPTH = prepared_index::MAX_DEPTH;

	uint32_t stack[MAX_DEPTH] = {0};
	uint32_t depth = 0;

	ring_location location(vert);

	// Traverse the tree
	while (true) {
		const auto &level = index.level_array[depth];
		const auto entry = stack[depth];
		const auto &box = level.entry_array[entry];

		// Check if the vertex is in the box y-slice
		D_ASSERT(box.min.y <= box.max.y);
		if (box.min.y <= vert.y && box.max.y >= vert.y) {
			if (depth != index.level_count - 1) {
				// We are not at a leaf, so go downwards
				depth++;
				stack[depth] = entry * NODE_SIZE;
				continue;
			}

			// Now, we are at a leaf, so we need to check the segments
			if (!location.try_add(get_leaf_vertices(*this, entry))) {
				return point_in_polygon_result::BOUNDARY;
			}
		}

		while (true) {

			if (depth == 0) {
				return location.get();
			}

			// The end of this node is either the end of the current node, or the end of the level
			const auto node_end = ((stack[depth - 1] + 1) * NODE_SIZE) - 1;
			const auto levl_end = index.level_array[depth].entry_count - 1;

			const auto end = std::min(node_end, levl_end);

			if (stack[depth] != end) {
				// Go sideways!
				stack[depth]++;
				break;
			}

			// Go upwards!
			depth--;
		}
	}
}

// We use the "Branch and Bound" algorithm to find the distance.
// The reason for this (instead of e.g. Best-First-Search) is that we don't need to allocate or manipulate a  priority
// queue, which is more expensive than just the stack. The stack is basically shallowly bounded due to
// the large fan-out of the tree and doesn't require allocating any memory on the heap. In comparison, the worst-case
// in Best-First-Search requires us to keep track of all nodes in the priority queue.
//
// The trick of the branch-and-bound algorithm is to compute the worst case upper bound of the distance for all the
// child nodes in a node, and only expand a child node if its minimum distance is smaller than the worst-case upper
// bound
//
// Basically, the distance to a box is an optimistic lower bound for the distance to the closest element within it,
// but the "minimum maximum distance" is a pessimistic upper bound.
//
bool prepared_geometry::try_get_distance_recursive(uint32_t level, uint32_t entry, const vertex_xy &vertex,
                                                   double &distance_sq) const {
	if (level == index.level_count - 1 || level == prepared_index::MAX_DEPTH) {
		// We are at the leaf level, so we need to check the segments
		const auto vertices = get_leaf_vertices(*this, entry);
		visit_segments(vertices, [&](const vertex_xy &prev, const vertex_xy &next) {
			distance_sq = std::min(distance_sq, vertex_segment_distance_sq(vertex, prev, next));
		});
		return vertices.size() != 0;
	}

	const auto get_min_max_distance = [](const extent_xy &r, const vertex_xy &q) {
		const auto squared = [](const double &x) {
			return x * x;
		};

		const double qx = q.x, qy = q.y;
		const double min_x = r.min.x, max_x = r.max.x;
		const double min_y = r.min.y, max_y = r.max.y;

		// Case 1: k = x
		const double rmk_x = (qx <= (min_x + max_x) / 2.0) ? min_x : max_x;
		const double rMi_y = (qy <= (min_y + max_y) / 2.0) ? max_y : min_y;

		const double term1 = squared(rmk_x - qx) + squared(rMi_y - qy);

		// Case 2: k = y
		const double rmk_y = (qy <= (min_y + max_y) / 2.0) ? min_y : max_y;
		const double rMi_x = (qx <= (min_x + max_x) / 2.0) ? max_x : min_x;

		const double term2 = squared(rmk_y - qy) + squared(rMi_x - qx);

		return std::max(std::min(term1, term2), 0.0); // Ensure we don't have negative distances
	};

	const auto get_min_distance = [](const extent_xy &r, const vertex_xy &q) {
		const double dx = (q.x < r.min.x) ? r.min.x - q.x : (q.x > r.max.x) ? q.x - r.max.x : 0.0;
		const double dy = (q.y < r.min.y) ? r.min.y - q.y : (q.y > r.max.y) ? q.y - r.max.y : 0.0;
		return std::max((dx * dx + dy * dy), 0.0); // Ensure we don't have negative distances
	};

	// Compute the minimum maximum distance for this level
	auto min_max_dist = std::numeric_limits<double>::infinity();
	visit_child_boxes(*this, level, entry, [&](uint32_t, const extent_xy &box) {
		min_max_dist = std::min(min_max_dist, get_min_max_distance(box, vertex));
	});

	bool found_any = false;

	// Now we can check the child nodes
	visit_child_boxes(*this, level, entry, [&](const uint32_t child, const extent_xy &box) {
		// Use a small epsilon to avoid floating point issues
		// Because this is an optimization (a pessimistic upper bound), its ok if we are a bit too pessimistic
		// We will just check some more boxes than theoretically neccessary, but the result will still be correct
		if (get_min_distance(box, vertex) <= min_max_dist + 1e-6) {
			found_any |= try_get_distance_recursive(level + 1, child, vertex, distance_sq);
		}
	});

	return found_any;
}

bool prepared_geometry::try_get_distance(const vertex_xy &vertex, double &distance) const {
	if (!is_prepared()) {
		return false; // Not prepared
	}
	auto distance_sq = std::numeric_limits<double>::infinity();
	if (try_get_distance_recursive(0, 0, vertex, distance_sq)) {
		distance = std::sqrt(distance_sq);
		return true; // We found a distance
	}
	return false; // No distance found
}

namespace {

bool try_get_prepared_distance_lines(const prepared_geometry &lhs, const prepared_geometry &rhs, double &distance) {

	D_ASSERT(lhs.is_prepared() && rhs.is_prepared());

	if (lhs.is_empty() || rhs.is_empty()) {
		return false; // No distance to compute
	}

	struct entry {
		double distance;
		uint32_t lhs_level;
		uint32_t lhs_entry;
		uint32_t rhs_level;
		uint32_t rhs_entry;

		entry(double dist, uint32_t lhs_lvl, uint32_t lhs_ent, uint32_t rhs_lvl, uint32_t rhs_ent)
		    : distance(dist), lhs_level(lhs_lvl), lhs_entry(lhs_ent), rhs_level(rhs_lvl), rhs_entry(rhs_ent) {
		}

		bool operator<(const entry &other) const {
			return distance > other.distance; // We want a min-heap, so we reverse the comparison
		}
	};

	std::priority_queue<entry> pq;
	pq.emplace(0, 0, 0, 0, 0); // Start with the root node

	// We use the squared distance to avoid computing square roots, which is more expensive
	double min_dist = std::numeric_limits<double>::infinity();
	bool found_any = false;

	while (!pq.empty() && min_dist > 0) {
		const auto pair = pq.top();
		pq.pop();

		if (pair.distance >= min_dist && found_any) {
			// All other pairs in the queue will have a distance greater than or equal to min_dist
			break;
		}

		const auto lhs_is_leaf = pair.lhs_level == lhs.index.level_count - 1;
		const auto rhs_is_leaf = pair.rhs_level == rhs.index.level_count - 1;

		const auto &lhs_box = lhs.index.level_array[pair.lhs_level].entry_array[pair.lhs_entry];
		const auto &rhs_box = rhs.index.level_array[pair.rhs_level].entry_array[pair.rhs_entry];

		if (lhs_is_leaf && rhs_is_leaf) {
			const auto lhs_vertices = get_leaf_vertices(lhs, pair.lhs_entry);
			const auto rhs_vertices = get_leaf_vertices(rhs, pair.rhs_entry);
			visit_segments(lhs_vertices, [&](const vertex_xy &lhs_prev, const vertex_xy &lhs_next) {
				// If this is a zero-length segment, skip it
				// LINESTRINGs must have at least two distinct vertices to be valid, so this is safe. Even if we skip
				// this vertex now, we must eventually reach a non-zero-length segment that includes this vertex as
				// its start point. It will therefore still contribute to the distance calculation once we process that
				// segment.
				if (lhs_prev.x == lhs_next.x && lhs_prev.y == lhs_next.y) {
					return;
				}

				// Quick check: If the distance between the segment and the box (all the segments)
				// is greater than min_dist, we can skip the exact distance check
				const auto lhs_seg = extent_xy::of_segment(lhs_prev, lhs_next);
				if (lhs_seg.distance_to_sq(rhs_box) > min_dist) {
					return;
				}

				visit_segments(rhs_vertices, [&](const vertex_xy &rhs_prev, const vertex_xy &rhs_next) {
					// If this is a zero-length segment, skip it
					// LINESTRINGs must have at least two distinct points to be valid, so this is safe.
					// (see comment above)
					if (rhs_prev.x == rhs_next.x && rhs_prev.y == rhs_next.y) {
						return;
					}

					// Quick check: If the distance between the segment bounds are greater than min_dist,
					// we can skip the exact distance check
					if (extent_xy::of_segment(rhs_prev, rhs_next).distance_to_sq(lhs_seg) > min_dist) {
						return;
					}

					const auto dist = segment_segment_distance_sq(lhs_prev, lhs_next, rhs_prev, rhs_next);
					if (dist < min_dist) {
						min_dist = dist;
						found_any = true;
					}
				});
			});
			continue;
		}

		// Decide which box to expand based on the area
		if (!lhs_is_leaf && (rhs_is_leaf || lhs_box.get_area() > rhs_box.get_area())) {
			visit_child_boxes(lhs, pair.lhs_level, pair.lhs_entry, [&](const uint32_t child, const extent_xy &box) {
				const auto dist = box.distance_to_sq(rhs_box);
				if (dist < min_dist) {
					pq.emplace(dist, pair.lhs_level + 1, child, pair.rhs_level, pair.rhs_entry);
				}
			});
		} else {
			visit_child_boxes(rhs, pair.rhs_level, pair.rhs_entry, [&](const uint32_t child, const extent_xy &box) {
				const auto dist = box.distance_to_sq(lhs_box);
				if (dist < min_dist) {
					pq.emplace(dist, pair.lhs_level, pair.lhs_entry, pair.rhs_level + 1, child);
				}
			});
		}
	}

	if (found_any) {
		distance = std::sqrt(min_dist); // Convert squared distance to actual distance
		return true;                    // We found a distance
	}
	return false; // No distance found
}

} // namespace

bool prepared_geometry::try_get_distance(const prepared_geometry &other, double &distance) const {
	return try_get_prepared_distance_lines(*this, other, distance);
}

} // namespace sgl
//======================================================================================================================
// WKT Parsing
//======================================================================================================================

namespace sgl {

namespace {

class vertex_buffer {
public:
	explicit vertex_buffer(allocator &alloc, uint32_t vertex_width_p)
	    : alloc(alloc), vertex_array(nullptr), vertex_width(vertex_width_p), vertex_count(0), vertex_total(1) {
		vertex_array = static_cast<double *>(alloc.alloc(vertex_width * 1 * sizeof(double)));
	}

	void push_back(const double *vertex) {
		if (vertex_count >= vertex_total) {
			const auto new_total = std::max(vertex_total * 2, 8u);
			const auto old_total = vertex_total;

			const auto new_size = vertex_width * new_total * sizeof(double);
			const auto old_size = vertex_width * old_total * sizeof(double);

			vertex_array = static_cast<double *>(alloc.realloc(vertex_array, old_size, new_size));
			vertex_total = new_total;
		}

		memcpy(vertex_array + vertex_count * vertex_width, vertex, sizeof(double) * vertex_width);
		vertex_count++;
	}

	void assign_to(geometry &geom) {
		// Shrink to fit
		if (vertex_count < vertex_total) {
			const auto old_size = vertex_width * vertex_total * sizeof(double);
			const auto new_size = vertex_width * vertex_count * sizeof(double);

			vertex_array = static_cast<double *>(alloc.realloc(vertex_array, old_size, new_size));
		}
		geom.set_vertex_array(vertex_array, vertex_count);
	}

private:
	allocator &alloc;
	double *vertex_array;
	const size_t vertex_width;
	uint32_t vertex_count;
	uint32_t vertex_total;
};

} // namespace

void wkt_reader::match_ws() {
	while (pos < end && std::isspace(*pos)) {
		pos++;
	}
}

// case-insensitive match
bool wkt_reader::match_str(const char *str) {

	auto ptr = pos;
	while (ptr < end && *str != '\0' && std::tolower(*str) == std::tolower(*ptr)) {
		str++;
		ptr++;
	}
	if (*str != '\0') {
		return false;
	}
	pos = ptr;
	match_ws();
	return true;
}

bool wkt_reader::match_char(char c) {
	if (pos < end && std::tolower(*pos) == std::tolower(c)) {
		pos++;
		match_ws();
		return true;
	}
	return false;
}

bool wkt_reader::match_number(double &val) {
	if (pos == end || (*pos != '+' && *pos != '-' && *pos != '.' && !absl::ascii_isdigit(*pos))) {
		return false;
	}
	std::string_view number {pos, static_cast<size_t>(end - pos)};
	if (absl::ConsumePrefix(&number, "+") && number.starts_with('-')) {
		return false;
	}
	const auto parsed = absl::from_chars(number.data(), end, val);
	if (parsed.ec != std::errc {} && parsed.ec != std::errc::result_out_of_range) {
		return false;
	}
	pos = parsed.ptr;
	match_ws();
	return true;
}

bool wkt_reader::try_parse(geometry &out, const char *buf_arg, const char *end_arg) {

	// Setup state
	buf = buf_arg;
	end = end_arg;
	pos = buf;
	error = nullptr;

	// These need to be set by the caller
	D_ASSERT(buf);
	D_ASSERT(end);

	geometry *root = &out;
	geometry *geom = root;

	// Reset the geometry
	geom->reset();

	// clang-format off
#define expect_char(C) do { if(!match_char(C)) { error = "Expected character: '" #C "'"; return false; } } while(0)
#define expect_number(RESULT) do { if(!match_number(RESULT)) { error = "Expected number"; return false; } } while(0)
	// clang-format on

	// Skip whitespace
	match_ws();

	// Skip leading SRID, we dont support it
	// TODO: Parse this and stuff it into the result
	if (match_str("SRID")) {
		while (pos < end && *pos != ';') {
			pos++;
		}
		expect_char(';');
	}

	// Main loop
	while (true) {
		// Now we should have a geometry type
		if (match_str("POINT")) {
			geom->set_type(geometry_type::POINT);
		} else if (match_str("LINESTRING")) {
			geom->set_type(geometry_type::LINESTRING);
		} else if (match_str("POLYGON")) {
			geom->set_type(geometry_type::POLYGON);
		} else if (match_str("MULTIPOINT")) {
			geom->set_type(geometry_type::MULTI_POINT);
		} else if (match_str("MULTILINESTRING")) {
			geom->set_type(geometry_type::MULTI_LINESTRING);
		} else if (match_str("MULTIPOLYGON")) {
			geom->set_type(geometry_type::MULTI_POLYGON);
		} else if (match_str("GEOMETRYCOLLECTION")) {
			geom->set_type(geometry_type::GEOMETRY_COLLECTION);
		} else if (match_str("INVALID")) {
			// For coverage
			geom->set_type(geometry_type::INVALID);
		} else {
			error = "Expected geometry type";
			return false;
		}

		// Match Z and M
		if (match_char('z')) {
			geom->set_z(true);
		}
		if (match_char('m')) {
			geom->set_m(true);
		}

		// TODO: make this check configurable
		if ((geom->has_m() != root->has_m()) || (geom->has_z() != root->has_z())) {
			error = "Mixed Z and M values are not supported";
			return false;
		}

		const size_t vertex_stride = 2 + geom->has_z() + geom->has_m();

		// Parse EMPTY
		if (!match_str("EMPTY")) {
			switch (geom->get_type()) {
			case geometry_type::POINT: {
				expect_char('(');

				vertex_buffer verts(alloc, vertex_stride);
				double vert[4] = {0, 0, 0, 0};
				for (size_t i = 0; i < vertex_stride; i++) {
					expect_number(vert[i]);
				}
				verts.push_back(vert);
				verts.assign_to(*geom);

				expect_char(')');
			} break;
			case geometry_type::LINESTRING: {
				expect_char('(');

				vertex_buffer verts(alloc, vertex_stride);
				do {
					double vert[4] = {0, 0, 0, 0};
					for (size_t i = 0; i < vertex_stride; i++) {
						expect_number(vert[i]);
					}
					verts.push_back(vert);
				} while (match_char(','));

				verts.assign_to(*geom);

				expect_char(')');
			} break;
			case geometry_type::POLYGON: {
				expect_char('(');
				do {
					auto ring = static_cast<geometry *>(alloc.alloc(sizeof(geometry)));
					new (ring) geometry(geometry_type::LINESTRING, geom->has_z(), geom->has_m());
					if (!match_str("EMPTY")) {
						expect_char('(');

						vertex_buffer verts(alloc, vertex_stride);
						do {
							double vert[4] = {0, 0, 0, 0};
							for (size_t i = 0; i < vertex_stride; i++) {
								expect_number(vert[i]);
							}
							verts.push_back(vert);
						} while (match_char(','));

						verts.assign_to(*ring);

						expect_char(')');
					}
					geom->append_part(ring);
				} while (match_char(','));
				expect_char(')');
			} break;
			case geometry_type::MULTI_POINT: {
				expect_char('(');
				// Multipoints are special in that parens around each point is optional.
				do {
					bool has_paren = false;
					if (match_char('(')) {
						has_paren = true;
					}
					auto point = static_cast<geometry *>(alloc.alloc(sizeof(geometry)));
					new (point) geometry(geometry_type::POINT, geom->has_z(), geom->has_m());
					if (!match_str("EMPTY")) {
						// TODO: Do we need to have optional parens to accept EMPTY?

						vertex_buffer verts(alloc, vertex_stride);
						double vert[4] = {0, 0, 0, 0};
						for (size_t i = 0; i < vertex_stride; i++) {
							expect_number(vert[i]);
						}
						verts.push_back(vert);
						verts.assign_to(*point);
					}
					if (has_paren) {
						expect_char(')');
					}
					geom->append_part(point);
				} while (match_char(','));
				expect_char(')');
			} break;
			case geometry_type::MULTI_LINESTRING: {
				expect_char('(');
				do {
					auto line = static_cast<geometry *>(alloc.alloc(sizeof(geometry)));
					new (line) geometry(geometry_type::LINESTRING, geom->has_z(), geom->has_m());
					if (!match_str("EMPTY")) {
						expect_char('(');

						vertex_buffer verts(alloc, vertex_stride);
						do {
							double vert[4] = {0, 0, 0, 0};
							for (size_t i = 0; i < vertex_stride; i++) {
								expect_number(vert[i]);
							}
							verts.push_back(vert);
						} while (match_char(','));

						verts.assign_to(*line);

						expect_char(')');
					}
					geom->append_part(line);
				} while (match_char(','));
				expect_char(')');
			} break;
			case geometry_type::MULTI_POLYGON: {
				expect_char('(');
				do {
					auto poly = static_cast<geometry *>(alloc.alloc(sizeof(geometry)));
					new (poly) geometry(geometry_type::POLYGON, geom->has_z(), geom->has_m());
					if (!match_str("EMPTY")) {
						expect_char('(');
						do {
							auto ring = static_cast<geometry *>(alloc.alloc(sizeof(geometry)));
							new (ring) geometry(geometry_type::LINESTRING, geom->has_z(), geom->has_m());
							if (!match_str("EMPTY")) {
								expect_char('(');

								vertex_buffer verts(alloc, vertex_stride);
								do {
									double vert[4] = {0, 0, 0, 0};
									for (size_t i = 0; i < vertex_stride; i++) {
										expect_number(vert[i]);
									}
									verts.push_back(vert);
								} while (match_char(','));

								verts.assign_to(*ring);

								expect_char(')');
							}
							poly->append_part(ring);
						} while (match_char(','));
						expect_char(')');
					}
					geom->append_part(poly);
				} while (match_char(','));
				expect_char(')');
			} break;
			case geometry_type::GEOMETRY_COLLECTION: {
				expect_char('(');

				// add another child
				auto new_geom = static_cast<geometry *>(alloc.alloc(sizeof(geometry)));
				new (new_geom) geometry(geometry_type::INVALID, false, false);

				geom->append_part(new_geom);
				geom = new_geom;
			}
				continue; // This 'continue' moves us to the next iteration
			default:
				error = "Unsupported geometry type";
				return false;
			}
		}

		while (true) {
			const auto parent = geom->get_parent();
			if (!parent) {
				// Done!
				return true;
			}

			D_ASSERT(parent->get_type() == geometry_type::GEOMETRY_COLLECTION);

			if (match_char(',')) {
				// The geometry collection is not done yet, add another sibling
				auto new_geom = static_cast<geometry *>(alloc.alloc(sizeof(geometry)));
				new (new_geom) geometry(geometry_type::INVALID, false, false);

				parent->append_part(new_geom);
				geom = new_geom;

				// goto begin;
				break;
			}

			expect_char(')');
			// The geometry collection is done, go up
			geom = parent;
		}
	}

#undef expect_char
#undef expect_number
}

const char *wkt_reader::get_error_message() const {
	if (!error) {
		return nullptr;
	}

	// Return a string of the current position in the input string
	constexpr auto len = 32;
	const auto range_beg = std::max(pos - len, buf);
	const auto range_end = std::min(pos + 1, end);
	const std::string_view range(range_beg, range_end - range_beg);
	// Add an arrow to indicate the position
	const auto msg = absl::StrCat(error, " at position '", pos - buf, "' near: '", range_beg != buf ? "..." : "", range,
	                              "'|<---");

	// Allocate a new string in the allocator and return it
	const auto str = static_cast<char *>(alloc.alloc(msg.size() + 1));
	memcpy(str, msg.c_str(), msg.size() + 1); // +1 for the null terminator

	// Return the pointer to the string
	return str;
}

} // namespace sgl

//======================================================================================================================
// WKB Parsing
//======================================================================================================================

namespace sgl {

bool wkb_reader::skip(const size_t size) {
	if (pos + size > end) {
		error = wkb_reader_error::OUT_OF_BOUNDS;
		return false;
	}
	pos += size;
	return true;
}

bool wkb_reader::read_u8(uint8_t &val) {
	if (pos + sizeof(uint8_t) > end) {
		error = wkb_reader_error::OUT_OF_BOUNDS;
		return false;
	}

	val = *pos;

	pos += sizeof(uint8_t);
	return true;
}

bool wkb_reader::read_u8(bool &val) {
	uint8_t tmp;
	if (!read_u8(tmp)) {
		return false;
	}
	val = tmp;
	return true;
}

bool wkb_reader::read_u32(uint32_t &val) {
	if (pos + sizeof(uint32_t) > end) {
		error = wkb_reader_error::OUT_OF_BOUNDS;
		return false;
	}

	if (le) {
		memcpy(&val, pos, sizeof(uint32_t));
	} else {
		char ibuf[sizeof(uint32_t)];
		char obuf[sizeof(uint32_t)];
		memcpy(ibuf, pos, sizeof(uint32_t));
		for (size_t i = 0; i < sizeof(uint32_t); i++) {
			obuf[i] = ibuf[sizeof(uint32_t) - i - 1];
		}
		memcpy(&val, obuf, sizeof(uint32_t));
	}

	pos += sizeof(uint32_t);

	return true;
}

bool wkb_reader::read_f64(double &val) {
	if (pos + sizeof(double) > end) {
		error = wkb_reader_error::OUT_OF_BOUNDS;
		return false;
	}
	if (le) {
		memcpy(&val, pos, sizeof(double));
	} else {
		char ibuf[sizeof(double)];
		char obuf[sizeof(double)];
		memcpy(ibuf, pos, sizeof(double));
		for (size_t i = 0; i < sizeof(double); i++) {
			obuf[i] = ibuf[sizeof(double) - i - 1];
		}
		memcpy(&val, obuf, sizeof(double));
	}

	pos += sizeof(double);

	return true;
}

bool wkb_reader::read_point(geometry *geom) {
	const size_t dims = 2 + geom->has_z() + geom->has_m();

	bool all_nan = true;
	double coords[4];

	const auto ptr = pos;
	for (size_t i = 0; i < dims; i++) {
		if (!read_f64(coords[i])) {
			return false;
		}
		if (!std::isnan(coords[i])) {
			all_nan = false;
		}
	}

	if (nan_as_empty && all_nan) {
		geom->set_vertex_array(nullptr, 0);
		return true;
	}
	if (le && !copy_vertices) {
		geom->set_vertex_array(ptr, 1);
		return true;
	}

	const auto data = static_cast<char *>(alloc.alloc(sizeof(double) * dims));
	memcpy(data, coords, sizeof(double) * dims);
	geom->set_vertex_array(data, 1);
	return true;
}

bool wkb_reader::read_line(geometry *geom) {
	uint32_t vertex_count;
	if (!read_u32(vertex_count)) {
		return false;
	}

	const auto vertex_width = geom->get_vertex_width();
	const auto byte_size = vertex_count * vertex_width;

	if (pos + byte_size > end) {
		error = wkb_reader_error::OUT_OF_BOUNDS;
		return false;
	}

	const auto ptr = pos;
	pos += byte_size;

	// If this is LE encoded, and we dont want to copy the vertices, we can just return the pointer
	if (le) {
		if (copy_vertices) {
			const auto mem = static_cast<char *>(alloc.alloc(byte_size));
			memcpy(mem, ptr, byte_size);
			geom->set_vertex_array(mem, vertex_count);
		} else {
			geom->set_vertex_array(ptr, vertex_count);
		}
	} else {
		// Otherwise, we need to allocate and swap the bytes
		const auto mem = static_cast<char *>(alloc.alloc(byte_size));
		for (size_t i = 0; i < vertex_count; i++) {
			const auto src = ptr + i * vertex_width;
			const auto dst = mem + i * vertex_width;

			// Swap doubles within the vertex
			for (size_t j = 0; j < vertex_width; j += sizeof(double)) {
				for (size_t k = 0; k < sizeof(double); k++) {
					dst[j + k] = src[j + sizeof(double) - k - 1];
				}
			}
		}

		geom->set_vertex_array(mem, vertex_count);
	}
	return true;
}

bool wkb_reader::try_parse(geometry &out, const char *buf_ptr, const char *end_ptr) {

	// Setup state
	buf = buf_ptr;
	pos = buf_ptr;
	end = end_ptr;

	error = wkb_reader_error::OK;
	stack_depth = 0;

	le = false;
	type_id = 0;
	has_mixed_zm = false;
	has_any_m = false;
	has_any_z = false;

	geometry *geom = &out;

	while (true) {
		if (!read_u8(le)) {
			return false;
		}
		if (!read_u32(type_id)) {
			return false;
		}

		const auto type = static_cast<geometry_type>((type_id & 0xffff) % 1000);
		const auto flags = (type_id & 0xffff) / 1000;
		const auto has_z = (flags == 1) || (flags == 3) || ((type_id & 0x80000000) != 0);
		const auto has_m = (flags == 2) || (flags == 3) || ((type_id & 0x40000000) != 0);
		const auto has_srid = (type_id & 0x20000000) != 0;

		if (has_srid) {
			// Parse the SRID, but we don't use it
			if (!read_u32(srid)) {
				return false;
			}
		}

		geom->set_type(type);
		geom->set_z(has_z);
		geom->set_m(has_m);

		has_any_z |= has_z;
		has_any_m |= has_m;

		// Compare with root
		if (!has_mixed_zm && (out.has_m() != has_m || out.has_z() != has_z)) {
			has_mixed_zm = true;
			if (!allow_mixed_zm) {
				// Error out!
				error = wkb_reader_error::MIXED_ZM;
				return false;
			}
		}

		switch (geom->get_type()) {
		case geometry_type::POINT: {
			// Read the point data
			if (!read_point(geom)) {
				return false;
			}
		} break;
		case geometry_type::LINESTRING: {
			if (!read_line(geom)) {
				return false;
			}
		} break;
		case geometry_type::POLYGON: {
			// Read the ring count
			uint32_t ring_count;
			if (!read_u32(ring_count)) {
				return false;
			}

			// Read the point data;
			for (size_t i = 0; i < ring_count; i++) {
				const auto ring = static_cast<geometry *>(alloc.alloc(sizeof(geometry)));
				new (ring) geometry(geometry_type::LINESTRING, has_z, has_m);
				if (!read_line(ring)) {
					return false;
				}
				geom->append_part(ring);
			}
		} break;
		case geometry_type::MULTI_POINT:
		case geometry_type::MULTI_LINESTRING:
		case geometry_type::MULTI_POLYGON:
		case geometry_type::GEOMETRY_COLLECTION: {

			// Check stack depth
			if (stack_depth >= MAX_STACK_DEPTH) {
				error = wkb_reader_error::RECURSION_LIMIT;
				return false;
			}

			// Read the count
			uint32_t count;
			if (!read_u32(count)) {
				return false;
			}

			if (count == 0) {
				break;
			}

			stack_buf[stack_depth++] = count;

			// Make a new child
			const auto part_mem = alloc.alloc(sizeof(geometry));
			const auto part_ptr = new (part_mem) geometry(geometry_type::INVALID, has_z, has_m);

			geom->append_part(part_ptr);

			// Set the new child as the current geometry
			geom = part_ptr;

			// Continue to the next iteration in the outer loop
			continue;
		}
		default:
			error = wkb_reader_error::UNSUPPORTED_TYPE;
			return false;
		}

		// Inner loop
		while (true) {
			const auto parent = geom->get_parent();

			if (stack_depth == 0) {
				D_ASSERT(!parent);
				if (pos == end) {
					return true;
				}
				error = wkb_reader_error::TRAILING_DATA;
				return false;
			}

			D_ASSERT(parent);

			// Check that we are of the right type
			const auto ptype = parent->get_type();
			const auto ctype = geom->get_type();

			if (ptype == geometry_type::MULTI_POINT && ctype != geometry_type::POINT) {
				error = wkb_reader_error::INVALID_CHILD_TYPE;
				return false;
			}
			if (ptype == geometry_type::MULTI_LINESTRING && ctype != geometry_type::LINESTRING) {
				error = wkb_reader_error::INVALID_CHILD_TYPE;
				return false;
			}
			if (ptype == geometry_type::MULTI_POLYGON && ctype != geometry_type::POLYGON) {
				error = wkb_reader_error::INVALID_CHILD_TYPE;
				return false;
			}

			// Check if we are done with the current part
			stack_buf[stack_depth - 1]--;

			if (stack_buf[stack_depth - 1] > 0) {
				// There are still more parts to read
				// Create a new part and append it to the parent
				const auto part_mem = alloc.alloc(sizeof(geometry));
				const auto part_ptr = new (part_mem) geometry(geometry_type::INVALID, has_z, has_m);

				parent->append_part(part_ptr);

				// Go "sideways" to the new part
				geom = part_ptr;
				break;
			}

			// Go upwards
			geom = parent;
			stack_depth--;
		}
	}
}

bool wkb_reader::try_parse_stats(extent_xy &out_extent, size_t &out_vertex_count, const char *buf_ptr,
                                 const char *end_ptr) {

	// Setup state
	buf = buf_ptr;
	pos = buf_ptr;
	end = end_ptr;

	error = wkb_reader_error::OK;
	stack_depth = 0;

	le = false;
	type_id = 0;
	has_mixed_zm = false;
	has_any_m = false;
	has_any_z = false;

	uint32_t vertex_count = 0;
	extent_xy extent = extent_xy::smallest();

	while (true) {
		if (!read_u8(le)) {
			return false;
		}
		if (!read_u32(type_id)) {
			return false;
		}

		const auto type = static_cast<geometry_type>((type_id & 0xffff) % 1000);
		const auto flags = (type_id & 0xffff) / 1000;
		const auto has_z = (flags == 1) || (flags == 3) || ((type_id & 0x80000000) != 0);
		const auto has_m = (flags == 2) || (flags == 3) || ((type_id & 0x40000000) != 0);
		const auto has_srid = (type_id & 0x20000000) != 0;

		if (has_srid) {
			// Parse the SRID, but we don't use it
			if (!read_u32(srid)) {
				return false;
			}
		}

		switch (type) {
		case geometry_type::POINT: {
			bool all_nan = true;
			double x;
			double y;

			if (!read_f64(x)) {
				return false;
			}
			if (!read_f64(y)) {
				return false;
			}

			all_nan = std::isnan(x) && std::isnan(y);

			if (has_z) {
				double z;
				if (!read_f64(z)) {
					return false;
				}
				all_nan = all_nan && std::isnan(z);
			}
			if (has_m) {
				double m;
				if (!read_f64(m)) {
					return false;
				}
				all_nan = all_nan && std::isnan(m);
			}
			// For points, all NaN is usually interpreted as an empty point
			if (nan_as_empty && all_nan) {
				break;
			}
			extent.min.x = std::min(extent.min.x, x);
			extent.min.y = std::min(extent.min.y, y);
			extent.max.x = std::max(extent.max.x, x);
			extent.max.y = std::max(extent.max.y, y);
			vertex_count++;
		} break;
		case geometry_type::LINESTRING: {
			uint32_t num_points;
			if (!read_u32(num_points)) {
				return false;
			}
			for (uint32_t i = 0; i < num_points; i++) {
				double x;
				double y;
				if (!read_f64(x)) {
					return false;
				}
				if (!read_f64(y)) {
					return false;
				}
				if (has_z) {
					if (!skip(sizeof(double))) {
						return false;
					}
				}
				if (has_m) {
					if (!skip(sizeof(double))) {
						return false;
					}
				}
				extent.min.x = std::min(extent.min.x, x);
				extent.min.y = std::min(extent.min.y, y);
				extent.max.x = std::max(extent.max.x, x);
				extent.max.y = std::max(extent.max.y, y);
			}
			vertex_count += num_points;
		} break;
		case geometry_type::POLYGON: {
			uint32_t num_rings;
			if (!read_u32(num_rings)) {
				return false;
			}
			for (uint32_t i = 0; i < num_rings; i++) {
				uint32_t num_points;
				if (!read_u32(num_points)) {
					return false;
				}
				for (uint32_t j = 0; j < num_points; j++) {
					double x;
					double y;
					if (!read_f64(x)) {
						return false;
					}
					if (!read_f64(y)) {
						return false;
					}
					if (has_z) {
						if (!skip(sizeof(double))) {
							return false;
						}
					}
					if (has_m) {
						if (!skip(sizeof(double))) {
							return false;
						}
					}
					extent.min.x = std::min(extent.min.x, x);
					extent.min.y = std::min(extent.min.y, y);
					extent.max.x = std::max(extent.max.x, x);
					extent.max.y = std::max(extent.max.y, y);
				}
				vertex_count += num_points;
			}
		} break;
		case geometry_type::MULTI_POINT:
		case geometry_type::MULTI_LINESTRING:
		case geometry_type::MULTI_POLYGON:
		case geometry_type::GEOMETRY_COLLECTION: {
			// Check stack depth
			if (stack_depth >= MAX_STACK_DEPTH) {
				error = wkb_reader_error::RECURSION_LIMIT;
				return false;
			}

			// Read the count
			uint32_t count;
			if (!read_u32(count)) {
				return false;
			}
			if (count == 0) {
				break;
			}

			// Push the count to the stack, go downwards and continue
			stack_buf[stack_depth++] = count;
			continue;
		}
		default:
			error = wkb_reader_error::UNSUPPORTED_TYPE;
			return false;
		}

		while (true) {
			if (stack_depth == 0) {
				if (pos != end) {
					error = wkb_reader_error::TRAILING_DATA;
					return false;
				}
				out_vertex_count = vertex_count;
				out_extent = extent;
				return true;
			}

			// Decrement current remaining count
			stack_buf[stack_depth - 1]--;

			// Are there still more parts to read, then break out and continue
			if (stack_buf[stack_depth - 1] > 0) {
				break;
			}

			// Otherwise, go upwards
			stack_depth--;
		}
	}
}

const char *wkb_reader::get_error_message() const {
	if (error == wkb_reader_error::OK) {
		return nullptr;
	}
	switch (error) {
	case wkb_reader_error::OUT_OF_BOUNDS: {
		return "Out of bounds read (is the WKB corrupt?)";
	}
	case wkb_reader_error::MIXED_ZM: {
		return "Mixed Z and M values are not allowed";
	}
	case wkb_reader_error::TRAILING_DATA: {
		return "Unexpected trailing data after WKB geometry";
	}
	case wkb_reader_error::RECURSION_LIMIT: {
		const auto msg = absl::StrCat("Recursion limit '", MAX_STACK_DEPTH, "' reached");
		auto msg_buf = static_cast<char *>(alloc.alloc(msg.size() + 1));
		memcpy(msg_buf, msg.c_str(), msg.size() + 1);
		return msg_buf;
	}
	case wkb_reader_error::UNSUPPORTED_TYPE: {
		// Try to fish out the type anyway
		const auto type = ((type_id & 0xffff) % 1000);
		const auto flags = (type_id & 0xffff) / 1000;
		const auto has_z = (flags == 1) || (flags == 3) || ((type_id & 0x80000000) != 0);
		const auto has_m = (flags == 2) || (flags == 3) || ((type_id & 0x40000000) != 0);
		const auto has_srid = (type_id & 0x20000000) != 0;

		auto guessed_type = "UNKNOWN";
		switch (type) {
		case 1:
			guessed_type = "POINT";
			break;
		case 2:
			guessed_type = "LINESTRING";
			break;
		case 3:
			guessed_type = "POLYGON";
			break;
		case 4:
			guessed_type = "MULTIPOINT";
			break;
		case 5:
			guessed_type = "MULTILINESTRING";
			break;
		case 6:
			guessed_type = "MULTIPOLYGON";
			break;
		case 7:
			guessed_type = "GEOMETRYCOLLECTION";
			break;
		case 8:
			guessed_type = "CIRCULARSTRING";
			break;
		case 9:
			guessed_type = "COMPOUNDCURVE";
			break;
		case 10:
			guessed_type = "CURVEPOLYGON";
			break;
		case 11:
			guessed_type = "MULTICURVE";
			break;
		case 12:
			guessed_type = "MULTISURFACE";
			break;
		case 13:
			guessed_type = "CURVE";
			break;
		case 14:
			guessed_type = "SURFACE";
			break;
		case 15:
			guessed_type = "POLYHEDRALSURFACE";
			break;
		case 16:
			guessed_type = "TIN";
			break;
		case 17:
			guessed_type = "TRIANGLE";
			break;
		case 18:
			guessed_type = "CIRCLE";
			break;
		case 19:
			guessed_type = "GEODESICSTRING";
			break;
		case 20:
			guessed_type = "ELLIPTICALCURVE";
			break;
		case 21:
			guessed_type = "NURBSCURVE";
			break;
		case 22:
			guessed_type = "CLOTHOID";
			break;
		case 23:
			guessed_type = "SPIRALCURVE";
			break;
		case 24:
			guessed_type = "COMPOUNDSURFACE";
			break;
		case 25:
			guessed_type = "ORIENTABLESURFACE";
			break;
		case 102:
			guessed_type = "AFFINEPLACEMENT";
			break;
		default:
			break;
		}

		std::string_view zm_suffix;
		if (has_z && !has_m) {
			zm_suffix = " Z";
		} else if (!has_z && has_m) {
			zm_suffix = " M";
		} else if (has_z && has_m) {
			zm_suffix = " ZM";
		}

		const auto msg = absl::StrCat("WKB type '", guessed_type, zm_suffix, "' is not supported! (type id: ", type_id,
		                              ", SRID: ", has_srid ? srid : 0, ")");
		const auto msg_buf = static_cast<char *>(alloc.alloc(msg.size() + 1));
		memcpy(msg_buf, msg.c_str(), msg.size() + 1);
		return msg_buf;
	}
	case wkb_reader_error::INVALID_CHILD_TYPE: {
		return "Invalid child type";
	}
	default: {
		return "Unknown error";
	}
	}
}

} // namespace sgl
