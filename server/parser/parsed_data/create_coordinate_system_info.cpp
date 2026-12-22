#include "iresearch/parser/parsed_data/create_coordinate_system_info.hpp"

namespace duckdb {

CreateCoordinateSystemInfo::CreateCoordinateSystemInfo(Identifier name_p, std::string authority, std::string code,
                                                       std::string projjson, std::string wkt2_2019)
    : CreateInfo(CatalogType::COORDINATE_SYSTEM_ENTRY), authority(std::move(authority)), code(std::move(code)),
      projjson_definition(std::move(projjson)), wkt2_2019_definition(std::move(wkt2_2019)) {
	SetCoordinateSystemName(std::move(name_p));
	internal = true;
}

std::unique_ptr<CreateInfo> CreateCoordinateSystemInfo::Copy() const {
	auto result = std::make_unique<CreateCoordinateSystemInfo>(GetCoordinateSystemName(), authority, code, projjson_definition,
	                                                    wkt2_2019_definition);
	CopyProperties(*result);
	return std::move(result);
}

} // namespace duckdb
