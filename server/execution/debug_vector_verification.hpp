////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/fault_points.hpp"

namespace duckdb {

enum class DebugVectorVerification : uint8_t {
  NONE,
  DICTIONARY_EXPRESSION,
  DICTIONARY_OPERATOR,
  CONSTANT_OPERATOR,
  SEQUENCE_OPERATOR,
  NESTED_SHUFFLE,
  VARIANT_VECTOR,
  SHREDDED_VECTOR,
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

}  // namespace duckdb
