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

#pragma once

#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/cast/default_casts.hpp"

namespace duckdb {

struct VectorTryCastData {
  VectorTryCastData(Vector& result_p, CastParameters& parameters)
    : result(result_p), parameters(parameters) {}

  Vector& result;
  CastParameters& parameters;
  bool all_converted = true;
};

struct HandleVectorCastError {
  static bool NeedsMessage(const VectorTryCastData& cast_data) {
    return !cast_data.parameters.error_message ||
           cast_data.parameters.error_message->empty();
  }

  template<typename RESULT_TYPE, typename MASK_TYPE>
  static RESULT_TYPE Operation(
    const std::string& error_message, MASK_TYPE& mask, idx_t idx,
    VectorTryCastData& cast_data,
    std::string_view error_subtype = std::string_view()) {
    if (NeedsMessage(cast_data)) {
      HandleCastError::AssignError(error_message, cast_data.parameters,
                                   error_subtype);
    }
    cast_data.all_converted = false;
    mask.SetInvalid(idx);
    return NullValue<RESULT_TYPE>();
  }
};

}  // namespace duckdb
