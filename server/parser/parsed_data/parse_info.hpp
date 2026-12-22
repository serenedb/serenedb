//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/parse_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/tree_delete.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb {
class Value;

//! Render a statement's `(k v, ...)` option list, quoting each name, from the unbound and bound maps
//! alike. Empty string when there is nothing to render, so callers can append it unconditionally.
std::string RenderOptionList(const case_insensitive_map_t<std::unique_ptr<ParsedExpression>> &parsed_options,
                        const irs::containers::NodeHashMap<std::string, Value> &options);
std::string RenderSubscriptionOptions(const case_insensitive_map_t<Value> &options);

enum class CatalogType : uint8_t;

enum class ParseInfoType : uint8_t {
	ALTER_INFO,
	ATTACH_INFO,
	COPY_INFO,
	CREATE_INFO,
	CREATE_SECRET_INFO,
	DETACH_INFO,
	DROP_INFO,
	BOUND_EXPORT_DATA,
	PRAGMA_INFO,
	TRANSACTION_INFO,
	VACUUM_INFO,
	COMMENT_ON_INFO,
	COMMENT_ON_COLUMN_INFO,
	COPY_DATABASE_INFO,
	CONNECT_INFO,
	DISCONNECT_INFO
};

struct RoutineReference {
	std::vector<LogicalType> func_parameters;
	bool has_func_args = false;
	bool include_functions = true;
	bool include_procedures = true;
	idx_t overload_oid = 0;
};

struct ObjectReference : public RoutineReference {
	ObjectReference() = default;
	explicit ObjectReference(QualifiedName name_p) : name(std::move(name_p)) {
	}

	QualifiedName name;
	CatalogType type = CatalogType::INVALID;

	void Serialize(Serializer &serializer) const;
	static ObjectReference Deserialize(Deserializer &deserializer);
};

struct ParseInfo {
	explicit ParseInfo(ParseInfoType info_type) : info_type(info_type) {
	}
	virtual ~ParseInfo() {
	}

	ParseInfoType info_type;

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}

	virtual void Serialize(Serializer &serializer) const;
	static std::unique_ptr<ParseInfo> Deserialize(Deserializer &deserializer);
	static std::string_view TypeToString(CatalogType type);
	static std::string_view RoutineKeyword(bool include_functions, bool include_procedures);
};

} // namespace duckdb
