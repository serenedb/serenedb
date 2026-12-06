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

#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/function/function.hpp>
#include <duckdb/planner/expression.hpp>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/utils/assert.hpp>
#include <optional>
#include <span>
#include <variant>

#include "connector/space_filling_curve.hpp"

namespace sdb::connector {

inline constexpr std::string_view kCurveFunction = "sdb_curve";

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
  irs::curve::Options options;
  std::array<CurveAxis, irs::curve::kMaxDimensions> axes;

  duckdb::unique_ptr<duckdb::FunctionData> Copy() const final;
  bool Equals(const duckdb::FunctionData& other) const final;
};

duckdb::unique_ptr<CurveSpec> BindCurveSpec(
  duckdb::ClientContext& context, const duckdb::FunctionSignature& signature,
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>& args);

const CurveSpec* TryGetCurveSpec(const duckdb::Expression& expression);

std::span<const duckdb::unique_ptr<duckdb::Expression>> CurveCoordinates(
  const duckdb::Expression& curve);

void EncodeCurveCodes(const CurveSpec& spec, duckdb::DataChunk& args,
                      duckdb::Vector& result);

class CurveTokenizer final
  : public irs::analysis::TypedTokenizer<CurveTokenizer> {
 public:
  explicit CurveTokenizer(irs::curve::Options options)
    : TypedTokenizer{irs::TokenTraits{}}, _options{options} {
    irs::curve::Validate(options);
  }

  static constexpr std::string_view type_name() noexcept { return "curve"; }

  template<irs::TokenLayout Layout>
  bool DoFill(duckdb::string_t value, irs::TokenSink& sink) {
    const auto bytes = value.AsBytesView();
    SDB_ASSERT(bytes.size() ==
               irs::curve::CodeSize(_options.dimensions, _options.max_level));
    const auto size = irs::curve::TermSize(_options);
    if (bytes.size() == size) {
      sink.Emit<Layout>(value);
    } else {
      const auto term = irs::curve::PadTerm({bytes.data(), bytes.size()});
      sink.Emit<Layout>(term.data(), size);
    }
    return true;
  }

 private:
  irs::curve::Options _options;
};

}  // namespace sdb::connector
