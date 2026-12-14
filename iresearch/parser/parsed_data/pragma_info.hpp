//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/pragma_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_data/parse_info.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

enum class PragmaType : uint8_t { PRAGMA_STATEMENT, PRAGMA_CALL };

struct PragmaInfo : public ParseInfo {
public:
	static constexpr const ParseInfoType TYPE = ParseInfoType::PRAGMA_INFO;

public:
	PragmaInfo() : ParseInfo(TYPE) {
	}

	//! Name of the PRAGMA statement
	Identifier name;
	//! Parameter list (if any)
	std::vector<std::unique_ptr<ParsedExpression>> parameters;
	//! Named parameter list (if any)
	case_insensitive_map_t<std::unique_ptr<ParsedExpression>> named_parameters;

public:
	std::unique_ptr<PragmaInfo> Copy() const;
	std::string ToString() const;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ParseInfo> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
