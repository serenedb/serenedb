#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterBoostModule(BuiltinFunctions &loader);

} // namespace duckdb
