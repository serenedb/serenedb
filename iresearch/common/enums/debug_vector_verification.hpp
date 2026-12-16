//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/debug_vector_verification.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/fault_points.hpp"

namespace duckdb {

enum class DebugVectorVerification : uint8_t {
	NONE,
	DICTIONARY_EXPRESSION,
	DICTIONARY_OPERATOR,
	CONSTANT_OPERATOR,
	SEQUENCE_OPERATOR,
	NESTED_SHUFFLE,
	VARIANT_VECTOR,
	SHREDDED_VECTOR
};

inline DebugVectorVerification ArmedDebugVectorVerification() {
	SDB_IF_FAILURE("verify_vector_dictionary_expression") {
		return DebugVectorVerification::DICTIONARY_EXPRESSION;
	}
	SDB_IF_FAILURE("verify_vector_dictionary_operator") {
		return DebugVectorVerification::DICTIONARY_OPERATOR;
	}
	SDB_IF_FAILURE("verify_vector_constant_operator") {
		return DebugVectorVerification::CONSTANT_OPERATOR;
	}
	SDB_IF_FAILURE("verify_vector_sequence_operator") {
		return DebugVectorVerification::SEQUENCE_OPERATOR;
	}
	SDB_IF_FAILURE("verify_vector_nested_shuffle") {
		return DebugVectorVerification::NESTED_SHUFFLE;
	}
	SDB_IF_FAILURE("verify_vector_variant_vector") {
		return DebugVectorVerification::VARIANT_VECTOR;
	}
	SDB_IF_FAILURE("verify_vector_shredded_vector") {
		return DebugVectorVerification::SHREDDED_VECTOR;
	}
	return DebugVectorVerification::NONE;
}

} // namespace duckdb
