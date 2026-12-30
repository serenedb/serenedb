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

#include <absl/container/fixed_array.h>

#include <span>

#include "iresearch/io/files/path.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {
namespace {

void JoinRow(std::span<const VectorIterator<string_t>> inputs, idx_t row,
             Path::JoinedView& path, VectorWriter<string_t>& writer) {
  const auto first = inputs.front()[row];
  if (!first.IsValid()) {
    writer.WriteNull();
    return;
  }
  path.Reset(first.GetValue().AsView());
  for (const auto& input : inputs.subspan(1)) {
    const auto part = input[row];
    if (!part.IsValid()) {
      writer.WriteNull();
      return;
    }
    path.Append(part.GetValue().AsView());
  }
  auto& value = writer.WriteEmptyString(path.Size());
  path.Write({value.GetDataWriteable(), value.GetSize()});
  value.Finalize();
}

void PathJoinFunction(DataChunk& args, ExpressionState&, Vector& result) {
  const auto count = args.size();
  const absl::FixedArray<VectorIterator<string_t>, 4> inputs{args.data.begin(),
                                                             args.data.end()};

  Path::JoinedView path;
  auto writer = FlatVector::Writer<string_t>(result, count);
  for (idx_t row = 0; row < count; ++row) {
    JoinRow(inputs, row, path, writer);
  }
}

}  // namespace

ScalarFunction PathJoinFun::GetFunction() {
  ScalarFunction path_join(PathJoinFun::Name, {}, LogicalType::VARCHAR,
                           PathJoinFunction);
  path_join.GetSignature().AddParameter("path", LogicalType::VARCHAR);
  path_join.GetSignature().AddArgs("args", LogicalType::VARCHAR);
  path_join.SetNullHandling(FunctionNullHandling::DEFAULT_NULL_HANDLING);
  // throws if the paths that are joined are incompatible
  path_join.SetFallible();
  return path_join;
}

}  // namespace duckdb
