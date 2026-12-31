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

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/executor/unary.hpp"

namespace irs::pg {

struct InputState : duckdb::FunctionLocalState {
  std::optional<irs::pg::SqlErrorData> error;
};

std::unique_ptr<duckdb::FunctionLocalState> InitInput(
  duckdb::CastLocalStateParameters& parameters);

void InputError(irs::pg::SqlErrorData&& error,
                duckdb::CastParameters& parameters);

template<typename Input, typename T, typename Convert>
bool ConvertValues(duckdb::Vector& source, duckdb::Vector& result,
                   duckdb::idx_t count, duckdb::CastParameters& parameters,
                   Convert&& convert) {
  bool converted = true;
  duckdb::UnaryExecutor::Execute<Input, T>(
    source, result, count, [&](const Input& input) -> std::optional<T> {
      T value;
      auto error = convert(input, value);
      if (!error) [[likely]] {
        return value;
      }
      InputError(std::move(*error), parameters);
      converted = false;
      return std::nullopt;
    });
  return converted;
}

template<typename Convert>
bool ConvertRows(duckdb::Vector& result, duckdb::idx_t count,
                 duckdb::CastParameters& parameters, Convert&& convert) {
  bool converted = true;
  std::optional<irs::pg::SqlErrorData> error;
  for (duckdb::idx_t row = 0; row < count; ++row) {
    if (convert(row, error)) {
      continue;
    }
    if (error) {
      InputError(std::move(*error), parameters);
      error.reset();
      converted = false;
    }
    duckdb::FlatVector::SetNull(result, row, true);
  }
  return converted;
}

template<typename T, auto Parse>
bool TextInputCast(duckdb::Vector& source, duckdb::Vector& result,
                   duckdb::idx_t count, duckdb::CastParameters& parameters) {
  return ConvertValues<duckdb::string_t, T>(
    source, result, count, parameters,
    [](const duckdb::string_t& text, T& value) {
      return Parse(text.AsView(), value);
    });
}

class TextInput final {
 public:
  TextInput(duckdb::ClientContext& context, const duckdb::LogicalType& type);

  bool Valid(duckdb::string_t text);
  std::optional<irs::pg::SqlErrorData> Error(duckdb::string_t text);

 private:
  bool Cast(duckdb::string_t text, std::string* message);

  bool _reports;
  duckdb::BoundCastInfo _cast;
  std::unique_ptr<duckdb::FunctionLocalState> _state;
  duckdb::VectorCache _cache;
  duckdb::Vector _source;
  duckdb::Vector _result;
};

void RegisterTextInput(duckdb::CastFunctionSet& casts,
                       const duckdb::LogicalType& type,
                       duckdb::cast_function_t input,
                       duckdb::init_cast_local_state_t init_local_state);

void RegisterTextInput(duckdb::CastFunctionSet& casts,
                       const duckdb::LogicalType& type,
                       duckdb::bind_cast_function_t bind);

void ReplaceTextInput(duckdb::CastFunctionSet& casts,
                      const duckdb::LogicalType& type,
                      duckdb::cast_function_t input);

duckdb::BoundCastInfo BindStorageCast(duckdb::BindCastInput& input,
                                      const duckdb::LogicalType& source,
                                      duckdb::LogicalType storage,
                                      duckdb::BoundCastInfo check);

void RegisterStorageCasts(duckdb::CastFunctionSet& casts,
                          const duckdb::LogicalType& storage,
                          const duckdb::LogicalType& type,
                          duckdb::cast_function_t check,
                          duckdb::bind_cast_function_t bind);

template<duckdb::cast_function_t Check>
void RegisterStorageCast(duckdb::CastFunctionSet& casts,
                         const duckdb::LogicalType& storage,
                         const duckdb::LogicalType& type) {
  RegisterStorageCasts(
    casts, storage, type, Check,
    [](duckdb::BindCastInput& input, const duckdb::LogicalType& source,
       const duckdb::LogicalType& target) {
      return BindStorageCast(input, source, target.WithoutName(), Check);
    });
}

}  // namespace irs::pg
