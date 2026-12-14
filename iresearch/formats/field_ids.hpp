//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/field_ids.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/unique_ptr.hpp"
#include "iresearch/common/vector.hpp"

namespace duckdb {

struct FieldID;
class Deserializer;
class Serializer;

struct ChildFieldIDs {
	ChildFieldIDs();
	ChildFieldIDs Copy() const;
	optional_ptr<const FieldID> Find(const Identifier &name) const;
	unique_ptr<identifier_map_t<FieldID>> ids;

	void Serialize(Serializer &serializer) const;
	static ChildFieldIDs Deserialize(Deserializer &source);
};

struct FieldID {
public:
	static constexpr const auto DUCKDB_FIELD_ID = "__duckdb_field_id";
	static constexpr const auto DUCKDB_NULLABLE = "__duckdb_nullable";

	FieldID();
	explicit FieldID(int32_t field_id, bool nullable = true);
	FieldID Copy() const;
	bool set;
	int32_t field_id = 0;
	bool nullable = true;
	ChildFieldIDs child_field_ids;

	void Serialize(Serializer &serializer) const;
	static FieldID Deserialize(Deserializer &source);

public:
	static ChildFieldIDs Parse(const Value &input, const vector<Identifier> &names, const vector<LogicalType> &types,
	                           const char *element = "element");
};

} // namespace duckdb
