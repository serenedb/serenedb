#include "iresearch/function/compression/compression.hpp"
#include "iresearch/storage/compression/empty_validity.hpp"

namespace duckdb {

CompressionFunction EmptyValidityCompressionFun::GetFunction(PhysicalType type) {
	return EmptyValidityCompression::CreateFunction();
}

bool EmptyValidityCompressionFun::TypeIsSupported(const PhysicalType physical_type) {
	return physical_type == PhysicalType::BIT;
}

} // namespace duckdb
