//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_order/relation_index.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/typed_index.hpp"

namespace duckdb {
struct RelationIndex : public TypedIndex<RelationIndex> {
	using TypedIndex::TypedIndex;
};
} // namespace duckdb

namespace std {
template <>
struct hash<duckdb::RelationIndex> {
	size_t operator()(const duckdb::RelationIndex &rel_index) const {
		return std::hash<uint64_t> {}(rel_index.index);
	}
};
} // namespace std
