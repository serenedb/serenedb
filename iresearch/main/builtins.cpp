#include "iresearch/main/builtins.hpp"

#include "iresearch/main/database.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/replacement_scan.hpp"
#include "iresearch/parser/tableref.hpp"

#ifndef IRESEARCH_BENCH
#include "iresearch/avro/read_avro.hpp"
#include "iresearch/json/json_functions.hpp"
#include "iresearch/markdown/markdown_reader.hpp"
#endif

namespace duckdb {

void DatabaseInstance::RegisterBuiltins() {
	BuiltinFunctions builtins(*this);
#ifdef IRESEARCH_BENCH
	RegisterIcu(builtins);
#else
	RegisterCoreFunctions(builtins);
	RegisterParquet(builtins);
#ifdef SDB_TPC_EXTENSIONS
	RegisterTpch(builtins);
	RegisterTpcds(builtins);
#endif
	RegisterJson(builtins);
	RegisterHttpfs(builtins);
	RegisterAvro(builtins);
	RegisterIceberg(builtins);
	RegisterPostgresScanner(builtins);
	RegisterAutocomplete(builtins);
	RegisterIcu(builtins);
	RegisterInet(builtins);
	RegisterAzure(builtins);
	RegisterSpatial(builtins);
	RegisterMarkdown(builtins);
	RegisterClickhouseScanner(builtins);
	RegisterArrow(builtins);
#endif
}

unique_ptr<TableRef> ReplaceTableRef(ClientContext &context, ReplacementScanInput &input) {
	static constexpr replacement_scan_t SCANS[] = {
#ifndef IRESEARCH_BENCH
	    ScanSearchIndex,
#endif
	    ReadCSVReplacement,
#ifndef IRESEARCH_BENCH
	    ParquetScanReplacement,
	    JSONFunctions::ReadJSONReplacement,
	    ReadAvro::Replacement,
	    ReadShapefileReplacement,
	    ReadOsmReplacement,
	    MarkdownReader::ReadMarkdownReplacement,
	    ReadArrowReplacement,
	    ScanDocsTable,
	    ShellScanLastResult,
#endif
	};
	for (auto scan : SCANS) {
		if (auto ref = scan(context, input)) {
			return ref;
		}
	}
	return nullptr;
}

} // namespace duckdb
