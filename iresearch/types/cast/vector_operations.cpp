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

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/local_state.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {

bool VectorOperations::TryCast(CastFunctionSet& set,
                               GetCastFunctionInput& input, Vector& source,
                               Vector& result, idx_t count,
                               std::string* error_message, bool strict,
                               const bool nullify_parent) {
  auto cast_function =
    set.GetCastFunction(source.GetType(), result.GetType(), input);
  std::unique_ptr<FunctionLocalState> local_state;
  if (cast_function.HasInitLocalState()) {
    CastLocalStateParameters lparameters(input.context,
                                         cast_function.GetCastData());
    local_state = cast_function.InitLocalState(lparameters);
  }
  CastParameters parameters(cast_function.GetCastData().get(), strict,
                            error_message, local_state.get(), nullify_parent);
  return cast_function.Cast(source, result, count, parameters);
}

bool VectorOperations::DefaultTryCast(Vector& source, Vector& result,
                                      idx_t count, std::string* error_message,
                                      bool strict) {
  CastFunctionSet set;
  GetCastFunctionInput input;
  return VectorOperations::TryCast(set, input, source, result, count,
                                   error_message, strict);
}

void VectorOperations::DefaultCast(Vector& source, Vector& result, idx_t count,
                                   bool strict) {
  VectorOperations::DefaultTryCast(source, result, count, nullptr, strict);
}

bool VectorOperations::TryCast(ClientContext& context, Vector& source,
                               Vector& result, idx_t count,
                               std::string* error_message, bool strict,
                               const bool nullify_parent) {
  GetCastFunctionInput get_input(context);
  return VectorOperations::TryCast(CastFunctionSet::Get(), get_input, source,
                                   result, count, error_message, strict,
                                   nullify_parent);
}

void VectorOperations::Cast(ClientContext& context, Vector& source,
                            Vector& result, idx_t count, bool strict) {
  VectorOperations::TryCast(context, source, result, count, nullptr, strict);
}

}  // namespace duckdb
