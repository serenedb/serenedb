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

#pragma once

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/string/util.hpp"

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
  static RESULT_TYPE Operation(const std::string& error_message,
                               MASK_TYPE& mask, idx_t idx,
                               VectorTryCastData& cast_data, int errcode) {
    if (NeedsMessage(cast_data)) {
      HandleCastError::AssignError(error_message, cast_data.parameters,
                                   errcode);
    }
    cast_data.all_converted = false;
    mask.SetInvalid(idx);
    return NullValue<RESULT_TYPE>();
  }
};

}  // namespace duckdb
