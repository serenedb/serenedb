//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// table_function/scan_arrow_ipc.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/table/arrow.hpp"
#include "iresearch/function/built_in_functions.hpp"

#include "iresearch/duckdb.hpp"

namespace duckdb {
namespace ext_arrow {

//! Arrow IPC Buffer, basically a pointer to the buffer and its size
struct ArrowIPCBuffer {
	ArrowIPCBuffer(const uint64_t ptr, const uint64_t size) : ptr(ptr), size(size) {};
	uint64_t ptr;
	uint64_t size;
};

//! IPC Table scan is identical to ArrowTableFunction arrow scan except instead
//! of CDataInterface header pointers, it takes a bunch of pointers pointing to
//! buffers containing data in Arrow IPC format
struct ScanArrowIPC {
	static void RegisterReadArrowStream(BuiltinFunctions &loader);
};
} // namespace ext_arrow
} // namespace duckdb
