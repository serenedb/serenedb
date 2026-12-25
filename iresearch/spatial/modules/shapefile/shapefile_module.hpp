#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterShapefileModule(BuiltinFunctions &loader);

} // namespace duckdb
