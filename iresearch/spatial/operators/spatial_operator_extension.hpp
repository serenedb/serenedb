#pragma once

#include "iresearch/planner/operator/logical_extension_operator.hpp"

namespace duckdb {

unique_ptr<LogicalExtensionOperator> DeserializeSpatialOperator(Deserializer &reader);

} // namespace duckdb
