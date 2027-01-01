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

#include <span>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/formats/arrow/wrapper.hpp"
#include "server/session/client_properties.hpp"

namespace duckdb {

//! The schema of record batches with these columns, it owns all of its parts
ArrowSchemaWrapper ToArrowSchema(std::span<const LogicalType> types,
                                 std::span<const Identifier> names,
                                 const ClientProperties& options);

}  // namespace duckdb
