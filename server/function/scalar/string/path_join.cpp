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

#include <cstddef>
#include <span>
#include <vector>

#include "iresearch/io/files/path.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {
namespace {

bool JoinRow(std::span<const VectorIterator<string_t>> inputs, idx_t row,
             Path::JoinedView& path) {
  for (size_t i = 0; i < inputs.size(); ++i) {
    const auto part = inputs[i][row];
    if (!part.IsValid()) {
      return false;
    }
    const auto text = part.GetValue().AsView();
    if (i == 0) {
      path.Reset(text);
    } else {
      path.Append(text);
    }
  }
  return true;
}

void PathJoinFunction(DataChunk& args, ExpressionState&, Vector& result) {
  const auto count = args.size();
  const std::vector<VectorIterator<string_t>> inputs(args.data.begin(),
                                                     args.data.end());
  Path::JoinedView path;
  auto writer = FlatVector::Writer<string_t>(result, count);
  for (idx_t row = 0; row < count; ++row) {
    if (!JoinRow(inputs, row, path)) {
      writer.WriteNull();
      continue;
    }
    auto& text = writer.WriteEmptyString(path.Size());
    path.Write({text.GetDataWriteable(), text.GetSize()});
    text.Finalize();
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
