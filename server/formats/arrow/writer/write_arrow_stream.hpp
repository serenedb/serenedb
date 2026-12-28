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

#include "server/function/builtin/loader.hpp"
#include "server/function/copy_function.hpp"

namespace duckdb {
namespace ext_arrow {

void RegisterArrowStreamCopyFunction(BuiltinFunctions& loader);

}  // namespace ext_arrow
}  // namespace duckdb
