//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/graph_table_resolution.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parsed_data/create_property_graph_info.hpp"
#include "iresearch/parser/tableref/graph_table_ref.hpp"

#include <optional>

namespace duckdb {

enum class GraphObjectKind : uint8_t {
	LABEL = 1,
	PROPERTY = 2,
};

struct UnresolvedGraphObject {
	GraphObjectKind kind;
	Identifier name;
};

std::optional<UnresolvedGraphObject> FindUnresolvedGraphObject(ClientContext &context, GraphTableRef &ref,
                                                               const Identifier &graph,
                                                               const std::vector<PropertyGraphElement> &elements);

} // namespace duckdb
