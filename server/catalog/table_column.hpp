//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/table_column.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

struct TableColumn {
	TableColumn() = default;
	TableColumn(Identifier name_p, LogicalType type_p) : name(std::move(name_p)), type(std::move(type_p)) {
	}

	Identifier name;
	LogicalType type;

	void Serialize(Serializer &serializer) const;
	static TableColumn Deserialize(Deserializer &deserializer);
};

using virtual_column_map_t = irs::containers::NodeHashMap<column_t, TableColumn>;

} // namespace duckdb
