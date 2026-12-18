#include "iresearch/function/scalar/crypto_hash.hpp"

#include "iresearch/common/bswap.hpp"
#include "iresearch/function/scalar/string_functions.hpp"

namespace duckdb {

namespace {

void MD5NumberFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &hash = crypto_hash_scalar::GetHash(state);
	UnaryExecutor::Execute<string_t, uhugeint_t>(args.data[0], result, [&](string_t input) {
		hash.Update(input.AsView());
		const auto digest = hash.Finish();
		uhugeint_t number;
		D_ASSERT(digest.size() == sizeof(number));
		memcpy(&number, digest.data(), sizeof(number));
		return BSwapIfBE(number);
	});
}

} // namespace

ScalarFunctionSet MD5Fun::GetFunctions() {
	return crypto_hash_scalar::HashFunctions<irs::CryptoHash::Algorithm::Md5>("md5", "string", LogicalType::VARCHAR,
	                                                                          crypto_hash_scalar::HexFunction);
}

ScalarFunctionSet MD5NumberFun::GetFunctions() {
	return crypto_hash_scalar::HashFunctions<irs::CryptoHash::Algorithm::Md5>("md5_number", "string",
	                                                                          LogicalType::UHUGEINT, MD5NumberFunction);
}

} // namespace duckdb
