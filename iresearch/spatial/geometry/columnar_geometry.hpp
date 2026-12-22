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

#include "iresearch/common/vector_operations/generic_executor.hpp"
#include "iresearch/spatial/sgl/vertices.hpp"

#include <absl/algorithm/container.h>
#include <absl/types/span.h>

#include <array>

namespace duckdb {

struct PointType : sgl::vertex_xy {
	using STRUCT_STATE = StructTypeState<double, double>;
	using RESULT_STATE = StructTypeResult<double, double>;

	static bool ConstructType(STRUCT_STATE &state, idx_t i, PointType &result) {
		return state.Read(i, result.x, result.y);
	}

	static void AssignResult(RESULT_STATE &state, idx_t i, const sgl::vertex_xy &point) {
		state.Write(i, point.x, point.y);
	}
};

template <size_t AXES>
class VertexReader {
public:
	void PrepareVector(const Vector &vertices) {
		vertices.Flatten();
		validity[AXES] = &FlatVector::Validity(vertices);
		const auto &entries = StructVector::GetEntries(vertices);
		for (size_t axis = 0; axis < AXES; axis++) {
			axes[axis] = FlatVector::GetData<double>(entries[axis]);
			validity[axis] = &FlatVector::Validity(entries[axis]);
		}
	}

	bool IsValid(const list_entry_t &line) const {
		return absl::c_all_of(validity, [&](const ValidityMask *mask) {
			return mask->CheckAllValid(line.offset + line.length, line.offset);
		});
	}

	void CombineValidity(ValidityMask &result, idx_t count) const {
		for (const auto *mask : validity) {
			result.Combine(*mask, count);
		}
	}

	sgl::vertex_columns<AXES> Get(const list_entry_t &line) const {
		sgl::vertex_columns<AXES> vertices {axes, line.length};
		for (auto &axis : vertices.axes) {
			axis += line.offset;
		}
		return vertices;
	}

private:
	std::array<const double *, AXES> axes;
	std::array<const ValidityMask *, AXES + 1> validity;
};

template <size_t AXES>
class VertexWriter {
public:
	explicit VertexWriter(Vector &lines) : lines(lines) {
		FetchAxes();
	}

	~VertexWriter() {
		ListVector::SetListSize(lines, count);
	}

	template <typename VERTICES>
	list_entry_t Append(const VERTICES &vertices) {
		if (count + vertices.size() > capacity) {
			ListVector::Reserve(lines, count + vertices.size());
			FetchAxes();
		}
		const auto offset = count;
		auto target = axes;
		for (auto &axis : target) {
			axis += offset;
		}
		count += vertices.copy_to(target);
		return {offset, count - offset};
	}

private:
	void FetchAxes() {
		capacity = ListVector::GetListCapacity(lines);
		auto &entries = StructVector::GetEntries(ListVector::GetChildMutable(lines));
		for (size_t axis = 0; axis < AXES; axis++) {
			axes[axis] = FlatVector::GetDataMutable<double>(entries[axis]);
		}
	}

	Vector &lines;
	std::array<double *, AXES> axes;
	idx_t capacity;
	idx_t count = 0;
};

template <size_t AXES>
struct LineStringType : sgl::vertex_columns<AXES> {
	struct STRUCT_STATE {
		UnifiedVectorFormat main_data;
		VertexReader<AXES> vertices;

		void PrepareVector(const Vector &lines) {
			lines.ToUnifiedFormat(main_data);
			vertices.PrepareVector(ListVector::GetChild(lines));
		}
	};

	struct RESULT_STATE {
		explicit RESULT_STATE(Vector &result)
		    : lines(FlatVector::GetDataMutable<list_entry_t>(result)), vertices(result) {
		}

		list_entry_t *lines;
		VertexWriter<AXES> vertices;
	};

	static bool ConstructType(STRUCT_STATE &state, idx_t i, LineStringType &result) {
		const auto &line =
		    UnifiedVectorFormat::GetData<list_entry_t>(state.main_data)[state.main_data.sel->get_index(i)];
		if (!state.vertices.IsValid(line)) {
			return false;
		}
		static_cast<sgl::vertex_columns<AXES> &>(result) = state.vertices.Get(line);
		return true;
	}

	template <typename VERTICES>
	static void AssignResult(RESULT_STATE &state, idx_t i, const VERTICES &vertices) {
		state.lines[i] = state.vertices.Append(vertices);
	}
};

template <size_t AXES>
struct PolygonType {
	absl::Span<const list_entry_t> rings;
	const VertexReader<AXES> *vertices;

	struct STRUCT_STATE {
		UnifiedVectorFormat main_data;
		const list_entry_t *rings;
		const ValidityMask *ring_validity;
		VertexReader<AXES> vertices;

		void PrepareVector(const Vector &polygons) {
			polygons.ToUnifiedFormat(main_data);
			const auto &ring_vector = ListVector::GetChild(polygons);
			ring_vector.Flatten();
			rings = FlatVector::GetData<list_entry_t>(ring_vector);
			ring_validity = &FlatVector::Validity(ring_vector);
			vertices.PrepareVector(ListVector::GetChild(ring_vector));
		}
	};

	struct RESULT_STATE {
		explicit RESULT_STATE(Vector &result)
		    : result(result), polygons(FlatVector::GetDataMutable<list_entry_t>(result)),
		      vertices(ListVector::GetChildMutable(result)) {
		}

		~RESULT_STATE() {
			ListVector::SetListSize(result, ring_count);
		}

		Vector &result;
		list_entry_t *polygons;
		VertexWriter<AXES> vertices;
		idx_t ring_count = 0;
	};

	size_t size() const {
		return rings.size();
	}

	sgl::vertex_columns<AXES> operator[](const size_t ring) const {
		return vertices->Get(rings[ring]);
	}

	template <typename CALLBACK>
	void visit_rings(CALLBACK &&callback) const {
		for (size_t ring = 0; ring < size(); ring++) {
			callback((*this)[ring], ring == 0);
		}
	}

	static bool ConstructType(STRUCT_STATE &state, idx_t i, PolygonType &result) {
		const auto &polygon =
		    UnifiedVectorFormat::GetData<list_entry_t>(state.main_data)[state.main_data.sel->get_index(i)];
		result.rings = {state.rings + polygon.offset, polygon.length};
		result.vertices = &state.vertices;
		return state.ring_validity->CheckAllValid(polygon.offset + polygon.length, polygon.offset) &&
		       absl::c_all_of(result.rings, [&](const list_entry_t &ring) { return state.vertices.IsValid(ring); });
	}

	template <typename POLYGON>
	static void AssignResult(RESULT_STATE &state, idx_t i, const POLYGON &polygon) {
		ListVector::Reserve(state.result, state.ring_count + polygon.size());
		state.polygons[i] = {state.ring_count, polygon.size()};
		auto *rings = FlatVector::GetDataMutable<list_entry_t>(ListVector::GetChildMutable(state.result));
		polygon.visit_rings([&](const auto &ring, bool) { rings[state.ring_count++] = state.vertices.Append(ring); });
	}
};

} // namespace duckdb
