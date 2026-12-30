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

#include <absl/strings/escaping.h>
#include <absl/strings/match.h>

#include <cstring>
#include <optional>

#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/formats/multi_file/hive_partitioning.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {
namespace {

void HivePartitionComponentFunction(DataChunk& args, ExpressionState& state,
                                    Vector& result) {
  const auto count = args.size();
  auto& input = args.data[1];
  std::optional<Vector> cast;
  if (input.GetType() != LogicalType::VARCHAR) {
    cast.emplace(LogicalType::VARCHAR, count);
    VectorOperations::DefaultCast(input, *cast, count);
  }
  auto names = args.data[0].Values<string_t>();
  auto values = (cast ? *cast : input).Values<string_t>();
  auto writer = FlatVector::Writer<string_t>(result, count);
  constexpr std::string_view null_name =
    HivePartitioning::DEFAULT_PARTITION_NAME;
  for (idx_t row = 0; row < count; row++) {
    auto name = names[row];
    if (!name.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto key = name.GetValue().AsView();
    const auto key_size = StringUtil::URLEncodeSize(key.data(), key.size());
    const auto value = values[row];
    const auto text = value.IsValid() ? value.GetValue().AsView() : null_name;
    const bool escape_first =
      value.IsValid() && (HivePartitioning::IsNull(text) ||
                          absl::EqualsIgnoreCase(text, null_name));
    const auto value_size =
      !value.IsValid() ? null_name.size()
      : escape_first   ? text.size() + 2
                       : StringUtil::URLEncodeSize(text.data(), text.size());
    auto& component = writer.WriteEmptyString(key_size + 1 + value_size);
    auto* out = component.GetDataWriteable();
    StringUtil::URLEncodeBuffer(key.data(), key.size(), out);
    out[key_size] = '=';
    out += key_size + 1;
    if (!value.IsValid()) {
      std::memcpy(out, null_name.data(), null_name.size());
    } else if (escape_first) {
      *out = '%';
      const auto first = static_cast<unsigned char>(text.front());
      absl::BytesToHexStringInternal<true>(&first, out + 1, 1);
      std::memcpy(out + 3, text.data() + 1, text.size() - 1);
    } else {
      StringUtil::URLEncodeBuffer(text.data(), text.size(), out);
    }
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
