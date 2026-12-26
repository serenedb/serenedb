////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/function/scalar/crypto_hash.hpp"

#include "iresearch/function/scalar/string_functions.hpp"

namespace duckdb {

ScalarFunctionSet SHA1Fun::GetFunctions() {
	return crypto_hash_scalar::HashFunctions<irs::Sha1>("sha1", "value", LogicalType::VARCHAR,
	                                                    crypto_hash_scalar::HexFunction<irs::Sha1>);
}

} // namespace duckdb
