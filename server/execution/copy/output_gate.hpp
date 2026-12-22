//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/persistent/copy_output_gate.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parallel/interrupt.hpp"

namespace duckdb {

class CopyOutputGate {
public:
	virtual ~CopyOutputGate() = default;

	virtual bool BlockSink(const InterruptState &interrupt_state) = 0;
	virtual bool Backlogged() const = 0;
};

} // namespace duckdb
