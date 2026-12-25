#include "iresearch/parser/parsed_data/create_copy_function_info.hpp"

namespace duckdb {

CreateCopyFunctionInfo::CreateCopyFunctionInfo(CopyFunction function_p)
    : CreateInfo(CatalogType::COPY_FUNCTION_ENTRY), function(std::move(function_p)) {
	this->SetCopyFunctionName(function.name);
	internal = true;
}

std::unique_ptr<CreateInfo> CreateCopyFunctionInfo::Copy() const {
	auto result = std::make_unique<CreateCopyFunctionInfo>(function);
	CopyProperties(*result);
	return std::move(result);
}

} // namespace duckdb
