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

#include "server/function/types/float.hpp"

#include <cstdlib>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/formats/values/text.hpp"
#include "server/session/settings/settings.hpp"

namespace irs::pg {
namespace {

struct FloatTextCastData final : duckdb::BoundCastData {
  explicit FloatTextCastData(int digits) : digits{digits} {}

  std::unique_ptr<duckdb::BoundCastData> Copy() const final {
    return std::make_unique<FloatTextCastData>(digits);
  }

  int digits;
};

template<typename T, bool kShortest>
bool FloatToText(duckdb::Vector& source, duckdb::Vector& result,
                 duckdb::idx_t count, duckdb::CastParameters& parameters) {
  const auto digits =
    irs::utils::downCast<FloatTextCastData>(*parameters.cast_data).digits;
  auto& heap = duckdb::StringVector::GetStringHeap(result);
  duckdb::UnaryExecutor::Execute<T, duckdb::string_t>(
    source, result, count, [&](T value) {
      char buffer[kNumberStrMaxLen];
      const char* end;
      if constexpr (kShortest) {
        end = duckdb::NumberText::WriteFloat<duckdb::NumberText::Postgres>(
          value, buffer);
      } else {
        end = duckdb::WritePostgresFloatDigits(value, digits, buffer);
      }
      return heap.AddString(buffer, static_cast<size_t>(end - buffer));
    });
  return true;
}

template<typename T>
duckdb::BoundCastInfo BindFloatToText(duckdb::BindCastInput& input,
                                      const duckdb::LogicalType&,
                                      const duckdb::LogicalType&) {
  const auto extra_float_digits =
    duckdb::Settings::Get<duckdb::ExtraFloatDigitsSetting>(*input.context);
  auto data = std::make_unique<FloatTextCastData>(
    duckdb::PostgresFloatDigits<T>(extra_float_digits));
  duckdb::BoundCastInfo cast{duckdb::PostgresFloatShortest(extra_float_digits)
                               ? FloatToText<T, true>
                               : FloatToText<T, false>,
                             std::move(data)};
  cast.SetTextForm(duckdb::CastTextForm::POSTGRES, extra_float_digits);
  return cast;
}

}  // namespace

void RegisterFloat(duckdb::CastFunctionSet& casts) {
  const duckdb::LogicalType text{duckdb::LogicalType::VARCHAR};
  const duckdb::LogicalType real{duckdb::LogicalType::FLOAT};
  const duckdb::LogicalType precise{duckdb::LogicalType::DOUBLE};
  casts.RegisterCastFunction(real, text, BindFloatToText<float>,
                             casts.ImplicitCastCost(real, text));
  casts.RegisterCastFunction(precise, text, BindFloatToText<double>,
                             casts.ImplicitCastCost(precise, text));
}

}  // namespace irs::pg
