//===----------------------------------------------------------------------===//
//                         DuckDB
//
// crypto_hash.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/encryption_state.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/main/database.hpp"

namespace duckdb {
namespace crypto_hash_scalar {

struct LocalState : public FunctionLocalState {
	LocalState(std::shared_ptr<EncryptionUtil> encryption_util_p, CryptoHashFunction function)
	    : encryption_util(std::move(encryption_util_p)) {
		D_ASSERT(encryption_util);
		hash_state = encryption_util->CreateHashState(function);
		D_ASSERT(hash_state);
	}

	std::shared_ptr<EncryptionUtil> encryption_util;
	std::unique_ptr<CryptoHashState> hash_state;
};

template <CryptoHashFunction FUNCTION>
std::unique_ptr<FunctionLocalState> InitLocalState(ExpressionState &state, const BoundFunctionExpression &, FunctionData *) {
	auto &context = state.GetContext();
	auto &config = DBConfig::GetConfig(context);
	const bool force_mbedtls = [] {
		SDB_IF_FAILURE("force_mbedtls") {
			return true;
		}
		return false;
	}();
	if (!force_mbedtls && config.encryption_util && config.encryption_util->SupportsHash(FUNCTION)) {
		return std::make_unique<LocalState>(config.encryption_util, FUNCTION);
	}
	return std::make_unique<LocalState>(context.db->GetMbedTLSUtil(force_mbedtls), FUNCTION);
}

struct StringData {
	StringData(CryptoHashState &hash_state, StringHeap &heap) : hash_state(hash_state), heap(heap) {
	}

	CryptoHashState &hash_state;
	StringHeap &heap;
};

struct NumberData {
	explicit NumberData(CryptoHashState &hash_state) : hash_state(hash_state) {
	}

	CryptoHashState &hash_state;
};

template <CryptoHashFunction FUNCTION>
struct StringOperator {
	template <class INPUT_TYPE, class RESULT_TYPE>
	static RESULT_TYPE Operation(INPUT_TYPE input, ValidityMask &, idx_t, StringData &data) {
		auto hash = data.heap.EmptyString(CryptoHash::GetHexDigestSize(FUNCTION));
		data.hash_state.HashHex(const_data_ptr_cast(input.GetData()), input.GetSize(), hash.GetDataWriteable());
		hash.Finalize();
		return hash;
	}
};

inline LocalState &GetLocalState(ExpressionState &state) {
	return ExecuteFunctionState::GetFunctionState(state)->Cast<LocalState>();
}

} // namespace crypto_hash_scalar
} // namespace duckdb
