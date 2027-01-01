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

#include <absl/strings/match.h>

#include <optional>
#include <string_view>

#include "iresearch/utils/string/url.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/formats/multi_file/hive_partitioning.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {
namespace {

void HivePartitionComponentFunction(DataChunk& args, ExpressionState& state,
                                    Vector& result) {
  using irs::url::kUnreserved;
  constexpr std::string_view kNullName =
    HivePartitioning::DEFAULT_PARTITION_NAME;
  const auto count = args.size();
  auto& input = args.data[1];
  std::optional<Vector> cast;
  if (input.GetType() != LogicalType::VARCHAR) {
    cast.emplace(LogicalType::VARCHAR, count);
    VectorOperations::DefaultCast(input, *cast, count);
  }
  const auto names = args.data[0].Values<string_t>();
  const auto values = (cast ? *cast : input).Values<string_t>();
  auto writer = FlatVector::Writer<string_t>(result, count);
  for (idx_t row = 0; row < count; row++) {
    const auto name = names[row];
    if (!name.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto key = name.GetValue().AsView();
    const auto value = values[row];
    auto text = value.IsValid() ? value.GetValue().AsView() : kNullName;
    const bool reserved =
      value.IsValid() && (HivePartitioning::IsNull(text) ||
                          absl::EqualsIgnoreCase(text, kNullName));
    auto& component = writer.WriteEmptyString(
      irs::url::EncodedSize(key, kUnreserved) + 1 +
      irs::url::EncodedSize(text, kUnreserved) + (reserved ? 2 : 0));
    auto* out =
      irs::url::Encode(key, kUnreserved, component.GetDataWriteable());
    *out++ = '=';
    if (reserved) {
      out = irs::url::Encode(text.substr(0, 1), {}, out);
      text.remove_prefix(1);
    }
    irs::url::Encode(text, kUnreserved, out);
    component.Finalize();
  }
}

}  // namespace

ScalarFunction HivePartitionComponentFun::GetFunction() {
  ScalarFunction component(HivePartitionComponentFun::Name, {},
                           LogicalType::VARCHAR,
                           HivePartitionComponentFunction);
  component.GetSignature()
    .AddParameter("name", LogicalType::VARCHAR)
    .AddParameter("value", LogicalType::ANY);
  // a NULL partition value has a directory of its own
  component.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return component;
}

}  // namespace duckdb
