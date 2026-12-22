//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// table_function/arrow_ipc_function_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/ipc/stream_factory.hpp"

namespace duckdb {
namespace ext_arrow {
//! Our FunctionData is the same as the ArrowScanFunctionData, which keeps the
//! ArrowIPCStreamFactory alive, with typed access to it
struct ArrowIPCFunctionData : public ArrowScanFunctionData {
	explicit ArrowIPCFunctionData(std::shared_ptr<ArrowIPCStreamFactory> factory)
	    : ArrowScanFunctionData(std::move(factory)) {
	}

	ArrowIPCStreamFactory &IPCFactory() const {
		return factory->Cast<ArrowIPCStreamFactory>();
	}
};
} // namespace ext_arrow
} // namespace duckdb
