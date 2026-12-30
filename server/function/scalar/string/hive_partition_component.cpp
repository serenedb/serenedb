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

#include <absl/strings/str_cat.h>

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
  Vector value_text(LogicalType::VARCHAR, count);
  VectorOperations::DefaultCast(args.data[1], value_text, count);
  auto names = args.data[0].Values<string_t>();
  auto values = value_text.Values<string_t>();
  auto writer = FlatVector::Writer<string_t>(result, count);
  for (idx_t row = 0; row < count; row++) {
    auto name = names[row];
    if (!name.IsValid()) {
      writer.WriteNull();
      continue;
    }
    auto value = values[row];
    // the name and the value are escaped the same way url_encode does
    const auto escaped_name =
      HivePartitioning::Escape(name.GetValue().AsView());
    const auto component =
      value.IsValid()
        ? absl::StrCat(escaped_name, "=",
                       HivePartitioning::EscapeValue(value.GetValue().AsView()))
        : absl::StrCat(escaped_name, "=",
                       HivePartitioning::DEFAULT_PARTITION_NAME);
    writer.WriteValue(string_t::Safe(component));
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
