//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/query_context.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/optional_ptr.hpp"

#include <atomic>

namespace duckdb {

class ClientContext;

//! What a query reads, writes and spills, counted whether or not it is profiled
struct QueryIO {
	std::atomic<idx_t> bytes_read {0};
	std::atomic<idx_t> read_operations {0};
	std::atomic<idx_t> read_time_us {0};
	std::atomic<idx_t> bytes_written {0};
	std::atomic<idx_t> write_operations {0};
	std::atomic<idx_t> write_time_us {0};
	//! Bytes written to the temporary (spill) directory
	std::atomic<idx_t> bytes_spilled {0};

	void UpdateBytesRead(idx_t n, idx_t elapsed_us) {
		bytes_read += n;
		read_operations++;
		read_time_us += elapsed_us;
	}

	void UpdateBytesWritten(idx_t n, idx_t elapsed_us) {
		bytes_written += n;
		write_operations++;
		write_time_us += elapsed_us;
	}

	void UpdateBytesSpilled(idx_t n) {
		bytes_spilled += n;
	}
};

//! The query an operation belongs to, if any.
class QueryContext {
public:
	QueryContext() = default;
	QueryContext(ClientContext &context); // NOLINT: allow implicit construction
	QueryContext(optional_ptr<ClientContext> context) // NOLINT: allow implicit construction
	    : QueryContext(context ? QueryContext(*context) : QueryContext()) {
	}

public:
	bool Valid() const {
		return context != nullptr;
	}
	optional_ptr<ClientContext> GetClientContext() const {
		return context;
	}
	//! The counters of the query's I/O
	optional_ptr<QueryIO> GetIO() const {
		return io;
	}

private:
	optional_ptr<ClientContext> context;
	optional_ptr<QueryIO> io;
};

} // namespace duckdb
