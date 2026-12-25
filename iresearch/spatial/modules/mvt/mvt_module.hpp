#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterMapboxVectorTileModule(BuiltinFunctions &loader);

} // namespace duckdb
