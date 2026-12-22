#include "server/function/scalar/string/crypto_hash.hpp"

#include "iresearch/function/scalar/string_functions.hpp"

namespace duckdb {

ScalarFunctionSet SHA1Fun::GetFunctions() {
	return crypto_hash_scalar::HashFunctions<irs::Sha1>("sha1", "value", LogicalType::VARCHAR,
	                                                    crypto_hash_scalar::HexFunction<irs::Sha1>);
}

} // namespace duckdb
