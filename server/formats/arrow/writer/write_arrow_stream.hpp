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

namespace duckdb::ext_arrow {

std::optional<LogicalType> ArrowWrittenType(ClientContext& context,
                                            const LogicalType& type,
                                            CopyToType copy_to_type);

void RegisterArrowStreamCopyFunction(BuiltinFunctions& loader);

}  // namespace duckdb::ext_arrow
