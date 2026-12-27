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

#include <absl/numeric/int128.h>

#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/function/function.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <optional>
#include <span>
#include <variant>

#include "connector/cartesian_covering.hpp"

namespace sdb::connector {

inline constexpr std::string_view kCurveFunction = "sdb_curve";
inline constexpr std::string_view kCartesianFunction = "sdb_cartesian";

struct CartesianSpec final : public duckdb::FunctionData {
  CartesianOptions options;

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    return std::make_unique<CartesianSpec>(*this);
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    return options == irs::utils::downCast<CartesianSpec>(other).options;
  }
};

std::unique_ptr<CartesianSpec> BindCartesianSpec(
  duckdb::ClientContext& context, const duckdb::FunctionSignature& signature,
  std::vector<std::unique_ptr<duckdb::Expression>>& args);

const CartesianSpec* TryGetCartesianSpec(const duckdb::Expression& expression);

enum class CurveFamily : uint8_t {
  Null,
  Signed,
  Unsigned,
  Float,
  Date,
  Timestamp,
  TimestampTz,
  Inet,
};

struct CurveKey {
  uint64_t key = 0;
  uint64_t step = 1;
  bool exact = false;
};

struct CurveKeyRange {
  uint64_t lo = 0;
  uint64_t hi = 0;

  bool operator==(const CurveKeyRange&) const = default;
};

struct CurveDoubleRange {
  double lo = 0;
  double hi = 0;

  bool operator==(const CurveDoubleRange&) const = default;
};

struct CurveIpv6Range {
  absl::uint128 lo = 0;
  absl::uint128 hi = 0;

  bool operator==(const CurveIpv6Range&) const = default;
};

struct CurveAxis {
  duckdb::LogicalType type;
  CurveFamily family = CurveFamily::Null;
  std::variant<std::monostate, CurveKeyRange, CurveDoubleRange, CurveIpv6Range>
    range;

  bool operator==(const CurveAxis&) const = default;
};

std::optional<CurveKey> CurveBoundKey(const CurveAxis& axis,
                                      const duckdb::Value& bound);
uint64_t CurveKeyPadding(const CurveAxis& axis);

struct CurveSpec final : public duckdb::FunctionData {
  curve::Options options;
  std::array<CurveAxis, curve::kMaxDimensions> axes;

  std::unique_ptr<duckdb::FunctionData> Copy() const final;
  bool Equals(const duckdb::FunctionData& other) const final;
};

std::unique_ptr<CurveSpec> BindCurveSpec(
  duckdb::ClientContext& context, const duckdb::FunctionSignature& signature,
  std::vector<std::unique_ptr<duckdb::Expression>>& args);

const CurveSpec* TryGetCurveSpec(const duckdb::Expression& expression);

std::span<const std::unique_ptr<duckdb::Expression>> CurveCoordinates(
  const duckdb::Expression& curve);

void EncodeCurveCodes(const CurveSpec& spec, duckdb::DataChunk& args,
                      duckdb::Vector& result);

class CurveTokenizer final
  : public irs::analysis::TypedTokenizer<CurveTokenizer> {
 public:
  explicit CurveTokenizer(uint32_t code_size)
    : TypedTokenizer{irs::TokenTraits{}}, _code_size{code_size} {}

  static constexpr std::string_view type_name() noexcept { return "curve"; }

  template<irs::TokenLayout Layout>
  bool DoFill(duckdb::string_t value, irs::TokenSink& sink) {
    const auto bytes = value.AsBytesView();
    SDB_ASSERT(bytes.size() == _code_size);
    const auto size = curve::TermSize(_code_size);
    if (bytes.size() == size) {
      sink.Emit<Layout>(value);
    } else {
      const auto term = curve::PadTerm({bytes.data(), bytes.size()});
      sink.Emit<Layout>(term.data(), size);
    }
    return true;
  }

 private:
  uint32_t _code_size;
};

}  // namespace sdb::connector
