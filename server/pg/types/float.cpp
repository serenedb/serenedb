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

#include "pg/types/float.h"

#include <cstdlib>
#include <duckdb/common/number_text.hpp>
#include <duckdb/common/vector_operations/unary_executor.hpp>

#include "query/config.h"

namespace sdb::pg {
namespace {

struct FloatTextCastData final : duckdb::BoundCastData {
  explicit FloatTextCastData(int8_t extra_float_digits)
    : extra_float_digits{extra_float_digits} {}

  duckdb::unique_ptr<duckdb::BoundCastData> Copy() const final {
    return duckdb::make_uniq<FloatTextCastData>(extra_float_digits);
  }

  int8_t extra_float_digits;
};

template<typename T, bool Precise>
bool FloatToText(duckdb::Vector& source, duckdb::Vector& result,
                 duckdb::idx_t count, duckdb::CastParameters& parameters) {
  const auto extra_float_digits =
    parameters.cast_data->Cast<FloatTextCastData>().extra_float_digits;
  auto& heap = duckdb::StringVector::GetStringHeap(result);
  duckdb::UnaryExecutor::Execute<T, duckdb::string_t>(
    source, result, count, [&](T value) {
      char buffer[kNumberStrMaxLen];
      return heap.AddString(
        buffer, WriteFloat<Precise>(value, extra_float_digits, buffer));
    });
  return true;
}

template<typename T>
duckdb::BoundCastInfo BindFloatToText(duckdb::BindCastInput& input,
                                      const duckdb::LogicalType&,
                                      const duckdb::LogicalType&) {
  const auto extra_float_digits = static_cast<int8_t>(
    GetSignedIntSetting(*input.context, "extra_float_digits"));
  return {extra_float_digits > 0 ? FloatToText<T, true> : FloatToText<T, false>,
          duckdb::make_uniq<FloatTextCastData>(extra_float_digits)};
}

}  // namespace

void RegisterFloat(duckdb::CastFunctionSet& casts) {
  const duckdb::LogicalType text{duckdb::LogicalType::VARCHAR};
  const duckdb::LogicalType real{duckdb::LogicalType::FLOAT};
  const duckdb::LogicalType precise{duckdb::LogicalType::DOUBLE};
  casts.RegisterCastFunction(real, text, BindFloatToText<float>,
                             casts.ImplicitCastCost(nullptr, real, text));
  casts.RegisterCastFunction(precise, text, BindFloatToText<double>,
                             casts.ImplicitCastCost(nullptr, precise, text));
}

char* WriteShortestFloat(float value, char* buffer) {
  return duckdb::NumberText::WriteFloat<duckdb::NumberText::Postgres>(value,
                                                                      buffer);
}

char* WriteShortestFloat(double value, char* buffer) {
  return duckdb::NumberText::WriteFloat<duckdb::NumberText::Postgres>(value,
                                                                      buffer);
}

}  // namespace sdb::pg
