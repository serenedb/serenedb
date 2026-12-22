#pragma once

#include "iresearch/utils/basics.hpp"
#include "server/session/client_context.hpp"
#include "server/parser/qualified_name.hpp"

namespace duckdb {

struct IcebergTable;

//! Load metadata into a new table-information instance instead of reusing an
//! already-filled catalog entry.
std::shared_ptr<IcebergTable> ReloadIcebergTableShared(ClientContext &context, const QualifiedName &table_name,
                                                  const std::string &function_name);

} // namespace duckdb
