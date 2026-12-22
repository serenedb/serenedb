//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/query_context.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

#include <atomic>

namespace duckdb {

class ClientContext;

struct QueryIO {
	std::atomic<idx_t> bytes_read {0};
	std::atomic<idx_t> read_operations {0};
	std::atomic<idx_t> read_time_us {0};
	std::atomic<idx_t> bytes_written {0};
	std::atomic<idx_t> write_operations {0};
	std::atomic<idx_t> write_time_us {0};
	//! Cumulative bytes written to the temporary (spill) directory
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

//! The QueryContext wraps an optional client context.
//! It makes query-related information available to operations.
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
	optional_ptr<QueryIO> GetIO() const {
		return io;
	}

private:
	optional_ptr<ClientContext> context;
	optional_ptr<QueryIO> io;
};

} // namespace duckdb
