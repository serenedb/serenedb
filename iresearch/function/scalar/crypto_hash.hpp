//===----------------------------------------------------------------------===//
//                         DuckDB
//
// crypto_hash.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/strings/escaping.h>

#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/utils/crypto_hash.hpp"

namespace duckdb {
namespace crypto_hash_scalar {

struct LocalState : public FunctionLocalState {
	explicit LocalState(irs::CryptoHash::Algorithm algorithm) : hash(algorithm) {
	}

	irs::CryptoHash hash;
};

template <irs::CryptoHash::Algorithm ALGORITHM>
std::unique_ptr<FunctionLocalState> InitLocalState(ExpressionState &, const BoundFunctionExpression &, FunctionData *) {
	return std::make_unique<LocalState>(ALGORITHM);
}

inline irs::CryptoHash &GetHash(ExpressionState &state) {
	return ExecuteFunctionState::GetFunctionState(state)->Cast<LocalState>().hash;
}

inline void HexFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &hash = GetHash(state);
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, [&](string_t input) {
		hash.Update(input.AsView());
		const auto digest = hash.Finish();
		auto hex = StringVector::EmptyString(result, digest.size() * 2);
		absl::BytesToHexStringInternal(digest.data(), hex.GetDataWriteable(), digest.size());
		hex.Finalize();
		return hex;
	});
}

template <irs::CryptoHash::Algorithm ALGORITHM>
ScalarFunctionSet HashFunctions(Identifier name, const Identifier &string_parameter, const LogicalType &result_type,
                                scalar_function_t function) {
	ScalarFunctionSet set(std::move(name));
	ScalarFunction string_fun({}, result_type, function, nullptr, nullptr, InitLocalState<ALGORITHM>);
	string_fun.GetSignature().AddParameter(string_parameter, LogicalType::VARCHAR);
	set.AddFunction(string_fun);
	ScalarFunction blob_fun({}, result_type, function, nullptr, nullptr, InitLocalState<ALGORITHM>);
	blob_fun.GetSignature().AddParameter("blob", LogicalType::BLOB);
	set.AddFunction(blob_fun);
	return set;
}

} // namespace crypto_hash_scalar
} // namespace duckdb
