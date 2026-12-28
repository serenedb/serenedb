#include "iresearch/function/scalar/crypto_hash.hpp"

#include "iresearch/function/scalar/string_functions.hpp"

#include <absl/base/internal/endian.h>

namespace duckdb {

namespace {

void MD5NumberFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	crypto_hash_scalar::Execute<irs::Md5, uhugeint_t>(
	    args, state, result, [](Vector &, const irs::Digest<irs::Md5::kDigestSize> &digest) {
		    uhugeint_t number;
		    static_assert(sizeof(digest) == sizeof(number));
		    memcpy(&number, digest.data(), sizeof(number));
		    return absl::little_endian::ToHost(number);
	    });
}

} // namespace

ScalarFunctionSet MD5Fun::GetFunctions() {
	return crypto_hash_scalar::HashFunctions<irs::Md5>("md5", "string", LogicalType::VARCHAR,
	                                                   crypto_hash_scalar::HexFunction<irs::Md5>);
}

ScalarFunctionSet MD5NumberFun::GetFunctions() {
	return crypto_hash_scalar::HashFunctions<irs::Md5>("md5_number", "string", LogicalType::UHUGEINT,
	                                                   MD5NumberFunction);
}

} // namespace duckdb
