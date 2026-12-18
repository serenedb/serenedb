#include "iresearch/function/scalar/crypto_hash.hpp"

#include "iresearch/function/scalar/string_functions.hpp"

namespace duckdb {

ScalarFunctionSet SHA1Fun::GetFunctions() {
	return crypto_hash_scalar::HashFunctions<irs::CryptoHash::Algorithm::Sha1>("sha1", "value", LogicalType::VARCHAR,
	                                                                           crypto_hash_scalar::HexFunction);
}

} // namespace duckdb
