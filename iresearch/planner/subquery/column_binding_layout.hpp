////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>

#include <span>
#include <string>
#include <vector>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/planner/column_binding_map.hpp"

namespace duckdb {

struct ColumnBindingLayout {
  explicit ColumnBindingLayout(std::vector<ColumnBinding> bindings_p,
                               std::string error_context_p = "output layout")
    : bindings(std::move(bindings_p)),
      error_context(std::move(error_context_p)) {
    for (idx_t i = 0; i < bindings.size(); i++) {
      positions[bindings[i]] = i;
    }
  }

  optional_idx TryGetPosition(const ColumnBinding& binding) const {
    const auto entry = positions.find(binding);
    return entry == positions.end() ? optional_idx()
                                    : optional_idx(entry->second);
  }

  idx_t GetPosition(const ColumnBinding& binding) const {
    const auto position = TryGetPosition(binding);
    if (!position.IsValid()) {
      throw InternalException("Could not find binding %s in %s",
                              binding.ToString(), error_context);
    }
    return position.GetIndex();
  }

  ProjectionIndex GetProjectionIndex(const ColumnBinding& binding) const {
    return ProjectionIndex(GetPosition(binding));
  }

  std::vector<ProjectionIndex> CreateProjectionMap(
    std::span<const ColumnBinding> projected_bindings) const {
    std::vector<ProjectionIndex> result;
    result.reserve(projected_bindings.size());
    for (auto& binding : projected_bindings) {
      result.push_back(GetProjectionIndex(binding));
    }
    return result;
  }

  bool HasSameLayout(std::span<const ColumnBinding> other) const {
    return absl::c_equal(bindings, other);
  }

  bool HasSameBindings(std::span<const ColumnBinding> other) const {
    if (bindings.size() != other.size()) {
      return false;
    }
    column_binding_set_t seen;
    for (auto& binding : other) {
      if (!seen.insert(binding).second ||
          positions.find(binding) == positions.end()) {
        return false;
      }
    }
    return true;
  }

  std::vector<ColumnBinding> ProjectBindings(
    std::span<const ProjectionIndex> projection_map) const {
    if (projection_map.empty()) {
      return bindings;
    }
    std::vector<ColumnBinding> result;
    result.reserve(projection_map.size());
    for (auto& projection_index : projection_map) {
      if (!projection_index.IsValid() ||
          projection_index.GetIndex() >= bindings.size()) {
        throw InternalException("Invalid projection index in %s",
                                error_context);
      }
      result.push_back(bindings[projection_index.GetIndex()]);
    }
    return result;
  }

  std::vector<ColumnBinding> bindings;
  column_binding_map_t<idx_t> positions;
  std::string error_context;
};

}  // namespace duckdb
