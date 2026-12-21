#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterGEOSModule(BuiltinFunctions &loader);

} // namespace duckdb
