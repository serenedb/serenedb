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

#pragma once

#include "iresearch/types/interval.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

struct GlobTableFunction {
  static void RegisterFunction(BuiltinFunctions& set);
};

struct RangeTableFunction {
  static void RegisterFunction(BuiltinFunctions& set);
  static optional_idx EstimateRows(int64_t start, int64_t end, interval_t step);
};

struct RepeatTableFunction {
  static void RegisterFunction(BuiltinFunctions& set);
};

struct RepeatRowTableFunction {
  static void RegisterFunction(BuiltinFunctions& set);
};

struct UnnestTableFunction {
  static void RegisterFunction(BuiltinFunctions& set);
};

struct CSVSnifferFunction {
  static void RegisterFunction(BuiltinFunctions& set);
};

struct ReadBlobFunction {
  static void RegisterFunction(BuiltinFunctions& set);
};

struct ReadTextFunction {
  static void RegisterFunction(BuiltinFunctions& set);
};

struct QueryTableFunction {
  static void RegisterFunction(BuiltinFunctions& set);
};

}  // namespace duckdb
