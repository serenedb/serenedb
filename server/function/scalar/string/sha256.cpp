#include "server/function/scalar/string/crypto_hash.hpp"

#include "iresearch/function/scalar/string_functions.hpp"

namespace duckdb {

ScalarFunctionSet SHA256Fun::GetFunctions() {
	return crypto_hash_scalar::HashFunctions<irs::Sha256>("sha256", "value", LogicalType::VARCHAR,
	                                                      crypto_hash_scalar::HexFunction<irs::Sha256>);
}

} // namespace duckdb
