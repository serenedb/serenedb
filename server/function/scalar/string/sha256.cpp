////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/function/scalar/string/crypto_hash.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {

ScalarFunctionSet SHA256Fun::GetFunctions() {
  ScalarFunctionSet set("sha256");
  set.AddFunction(crypto_hash_scalar::HashFunction<irs::Sha256>(
    "sha256", "value", LogicalType::VARCHAR, LogicalType::VARCHAR,
    crypto_hash_scalar::HexFunction<irs::Sha256>));
  set.AddFunction(crypto_hash_scalar::HashFunction<irs::Sha256>(
    "sha256", "blob", LogicalType::BLOB, LogicalType::BLOB,
    crypto_hash_scalar::DigestFunction<irs::Sha256>));
  return set;
}

}  // namespace duckdb
