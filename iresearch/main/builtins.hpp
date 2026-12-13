#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterArrow(BuiltinFunctions &loader);
void RegisterAutocomplete(BuiltinFunctions &loader);
void RegisterAvro(BuiltinFunctions &loader);
void RegisterAzure(BuiltinFunctions &loader);
void RegisterClickhouseScanner(BuiltinFunctions &loader);
void RegisterCoreFunctions(BuiltinFunctions &loader);
void RegisterHttpfs(BuiltinFunctions &loader);
void RegisterIceberg(BuiltinFunctions &loader);
void RegisterIcu(BuiltinFunctions &loader);
void RegisterInet(BuiltinFunctions &loader);
void RegisterJson(BuiltinFunctions &loader);
void RegisterMarkdown(BuiltinFunctions &loader);
void RegisterParquet(BuiltinFunctions &loader);
void RegisterPostgresScanner(BuiltinFunctions &loader);
void RegisterSpatial(BuiltinFunctions &loader);
void RegisterTpcds(BuiltinFunctions &loader);
void RegisterTpch(BuiltinFunctions &loader);

} // namespace duckdb
