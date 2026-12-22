#pragma once

#include "server/planner/operator/extension_operator.hpp"

namespace duckdb {

std::unique_ptr<LogicalExtensionOperator> DeserializeSpatialOperator(Deserializer &reader);

} // namespace duckdb
