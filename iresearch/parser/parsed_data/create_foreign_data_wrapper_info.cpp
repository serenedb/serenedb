#include "iresearch/parser/parsed_data/create_foreign_data_wrapper_info.hpp"

namespace duckdb {

CreateForeignDataWrapperInfo::CreateForeignDataWrapperInfo()
    : CreateInfo(CatalogType::FOREIGN_DATA_WRAPPER_ENTRY, Identifier::InvalidSchema()) {
}

std::unique_ptr<CreateInfo> CreateForeignDataWrapperInfo::Copy() const {
	auto result = std::make_unique<CreateForeignDataWrapperInfo>();
	CopyProperties(*result);
	return std::move(result);
}

} // namespace duckdb
