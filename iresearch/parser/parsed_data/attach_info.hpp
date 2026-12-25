//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/attach_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_data/parse_info.hpp"
#include "iresearch/parser/parsed_data/external_resource_options.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/enums/on_create_conflict.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct AttachInfo : public ParseInfo {
public:
	static constexpr const ParseInfoType TYPE = ParseInfoType::ATTACH_INFO;

public:
	AttachInfo() : ParseInfo(TYPE) {
	}

	//! What to do on create conflict
	OnCreateConflict on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
	//! The alias of the attached database
	Identifier name;
	//! The path to the attached database
	std::string path;
	//! The path expression to the attached database
	std::unique_ptr<ParsedExpression> parsed_path;
	//! Set of (key, value) options
	case_insensitive_map_t<std::unique_ptr<ParsedExpression>> parsed_options;
	//! Set of bound (key, value) options
	irs::containers::NodeHashMap<std::string, Value> options;
	//! Set iff parsed as `ATTACH TO [NEW TEMPORARY] EXTERNAL RESOURCE ...`: the resource to attach.
	std::unique_ptr<ExternalResourceOptions> external_resource;

public:
	//! Copies this AttachInfo and returns an unique pointer to the new AttachInfo.
	std::unique_ptr<AttachInfo> Copy() const;
	std::string ToString() const;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ParseInfo> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
