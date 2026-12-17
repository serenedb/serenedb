//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/subquery/column_binding_layout.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/exception.hpp"
#include <string>
#include <vector>
#include "iresearch/planner/column_binding_map.hpp"

namespace duckdb {

struct ColumnBindingLayout {
	explicit ColumnBindingLayout(std::vector<ColumnBinding> bindings_p, std::string error_context_p = "output layout")
	    : bindings(std::move(bindings_p)), error_context(std::move(error_context_p)) {
		for (idx_t i = 0; i < bindings.size(); i++) {
			positions[bindings[i]] = i;
		}
	}

	idx_t GetPosition(const ColumnBinding &binding) const {
		auto entry = positions.find(binding);
		if (entry == positions.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Could not find binding ", binding.ToString(), " in ", error_context));
		}
		return entry->second;
	}

	ProjectionIndex GetProjectionIndex(const ColumnBinding &binding) const {
		return ProjectionIndex(GetPosition(binding));
	}

	std::vector<ProjectionIndex> CreateProjectionMap(const std::vector<ColumnBinding> &projected_bindings) const {
		std::vector<ProjectionIndex> result;
		result.reserve(projected_bindings.size());
		for (auto &binding : projected_bindings) {
			result.push_back(GetProjectionIndex(binding));
		}
		return result;
	}

	bool HasSameLayout(const std::vector<ColumnBinding> &other) const {
		return bindings == other;
	}

	bool HasSameBindings(const std::vector<ColumnBinding> &other) const {
		if (bindings.size() != other.size()) {
			return false;
		}
		column_binding_set_t seen;
		for (auto &binding : other) {
			if (!seen.insert(binding).second || positions.find(binding) == positions.end()) {
				return false;
			}
		}
		return true;
	}

	std::vector<ColumnBinding> ProjectBindings(const std::vector<ProjectionIndex> &projection_map) const {
		if (projection_map.empty()) {
			return bindings;
		}
		std::vector<ColumnBinding> result;
		result.reserve(projection_map.size());
		for (auto &projection_index : projection_map) {
			if (!projection_index.IsValid() || projection_index.GetIndex() >= bindings.size()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Invalid projection index in ", error_context));
			}
			result.push_back(bindings[projection_index.GetIndex()]);
		}
		return result;
	}

	std::vector<ColumnBinding> bindings;
	column_binding_map_t<idx_t> positions;
	std::string error_context;
};

} // namespace duckdb
