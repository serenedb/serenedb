#pragma once

#include "iresearch/common/unique_ptr.hpp"

namespace duckdb {

class BuiltinFunctions;
class ClientContext;
class TableRef;
struct ReplacementScanInput;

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

unique_ptr<TableRef> ReplaceTableRef(ClientContext &context, ReplacementScanInput &input);

unique_ptr<TableRef> ReadCSVReplacement(ClientContext &context, ReplacementScanInput &input);
unique_ptr<TableRef> ParquetScanReplacement(ClientContext &context, ReplacementScanInput &input);
unique_ptr<TableRef> ReadArrowReplacement(ClientContext &context, ReplacementScanInput &input);
unique_ptr<TableRef> ReadShapefileReplacement(ClientContext &context, ReplacementScanInput &input);
unique_ptr<TableRef> ReadOsmReplacement(ClientContext &context, ReplacementScanInput &input);
unique_ptr<TableRef> ShellScanLastResult(ClientContext &context, ReplacementScanInput &input);
unique_ptr<TableRef> ScanSearchIndex(ClientContext &context, ReplacementScanInput &input);
unique_ptr<TableRef> ScanDocsTable(ClientContext &context, ReplacementScanInput &input);

} // namespace duckdb
