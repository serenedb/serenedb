#pragma once

#include "iresearch/planner/operator/logical_extension_operator.hpp"

namespace duckdb {

std::unique_ptr<LogicalExtensionOperator> DeserializeSpatialOperator(Deserializer &reader);

} // namespace duckdb
