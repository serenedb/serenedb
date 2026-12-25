//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_collation_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/create_info.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {

struct CreateCoordinateSystemInfo : public CreateInfo {
	DUCKDB_API CreateCoordinateSystemInfo(Identifier name_p, std::string authority, std::string code, std::string projjson,
	                                      std::string wkt2_2019);

	//! The name of the coordinate system
	//! This is typically in the format "AUTH:CODE", e.g. "OGC:CRS84"
	const Identifier &GetCoordinateSystemName() const {
		return qualified_name.Name();
	}
	void SetCoordinateSystemName(Identifier name) {
		qualified_name = qualified_name.WithName(std::move(name));
	}

	//! The authority identifier of the coordinate system (e.g. "EPSG")
	std::string authority;

	//! The code identifier of the coordinate system (e.g. "4326")
	std::string code;

	//! The PROJJSON definition of the coordinate system
	std::string projjson_definition;

	//! The WKT2:2019 definition of the coordinate system
	std::string wkt2_2019_definition;

public:
	std::unique_ptr<CreateInfo> Copy() const override;
};

} // namespace duckdb
