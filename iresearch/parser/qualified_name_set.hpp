//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/qualified_name_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

struct QualifiedColumnEquality {
	bool operator()(const QualifiedColumnName &a, const QualifiedColumnName &b) const {
		// qualified column names follow a prefix comparison
		// so "tbl.i"  and "i" are equivalent, as are "schema.tbl.i" and "i"
		// but "tbl.i" and "tbl2.i" are not equivalent
		if (!a.catalog.empty() && !b.catalog.empty() && a.catalog != b.catalog) {
			return false;
		}
		if (!a.schema.empty() && !b.schema.empty() && a.schema != b.schema) {
			return false;
		}
		if (!a.table.empty() && !b.table.empty() && a.table != b.table) {
			return false;
		}
		return a.column == b.column;
	}
};

using qualified_column_set_t =
    irs::containers::NodeHashSet<QualifiedColumnName, absl::Hash<QualifiedColumnName>, QualifiedColumnEquality>;

template <class T>
using qualified_name_map_t = irs::containers::NodeHashMap<QualifiedName, T>;

template <class T>
using qualified_column_map_t =
    irs::containers::NodeHashMap<QualifiedColumnName, T, absl::Hash<QualifiedColumnName>, QualifiedColumnEquality>;

} // namespace duckdb
