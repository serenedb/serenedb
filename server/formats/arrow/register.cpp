#include "server/database/engine.hpp"

#include "server/function/built_in_functions.hpp"
#include "server/formats/arrow/scanner/kv_metadata.hpp"
#include "server/formats/arrow/scanner/read_arrow.hpp"
#include "server/formats/arrow/scanner/scan_arrow_ipc.hpp"
#include "server/formats/arrow/writer/write_arrow_stream.hpp"
#include "server/formats/arrow/writer/to_arrow_ipc.hpp"
#include "server/database/builtins.hpp"

namespace duckdb {

void RegisterArrow(BuiltinFunctions &loader) {
	ext_arrow::RegisterReadArrowStream(loader);
	ext_arrow::RegisterArrowKvMetadata(loader);
	ext_arrow::RegisterArrowStreamCopyFunction(loader);
	ext_arrow::ScanArrowIPC::RegisterReadArrowStream(loader);
	ext_arrow::ToArrowIPCFunction::RegisterToIPCFunction(loader);
}

} // namespace duckdb
