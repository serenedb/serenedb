#include "iresearch/duckdb.hpp"

#include "iresearch/main/extension/extension_loader.hpp"
#include "iresearch/arrow/table_function/arrow_kv_metadata.hpp"
#include "iresearch/arrow/table_function/read_arrow.hpp"
#include "iresearch/arrow/table_function/scan_arrow_ipc.hpp"
#include "iresearch/arrow/write_arrow_stream.hpp"
#include "iresearch/arrow/writer/to_arrow_ipc.hpp"

namespace duckdb {

namespace {

void LoadInternal(ExtensionLoader &loader) {
	ext_arrow::RegisterReadArrowStream(loader);
	ext_arrow::RegisterArrowKvMetadata(loader);
	ext_arrow::RegisterArrowStreamCopyFunction(loader);
	ext_arrow::ScanArrowIPC::RegisterReadArrowStream(loader);
	ext_arrow::ToArrowIPCFunction::RegisterToIPCFunction(loader);
}

} // namespace

} // namespace duckdb

extern "C" {
DUCKDB_CPP_EXTENSION_ENTRY(arrow, loader) {
	duckdb::LoadInternal(loader);
}
}
