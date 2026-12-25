//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_version.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"

#include <compare>
#include <tuple>

namespace duckdb {

enum class PostgresInstanceType { UNKNOWN, POSTGRES, AURORA, REDSHIFT };

//! How scans decide between the binary COPY protocol and the text protocol.
//! AUTO derives it from the server (the binary COPY protocol is not supported by Redshift).
enum class PostgresTextProtocolMode { AUTO, TEXT, BINARY };

//! Whether the server counts as remote when choosing late materialization.
//! AUTO derives it from the address the connection uses (loopback and unix sockets are local).
enum class PostgresRemoteMode { AUTO, LOCAL, REMOTE };

struct PostgresVersion {
	PostgresVersion() {
	}
	PostgresVersion(idx_t major_v, idx_t minor_v, idx_t patch_v = 0)
	    : major_v(major_v), minor_v(minor_v), patch_v(patch_v) {
	}

	idx_t major_v = 0;
	idx_t minor_v = 0;
	idx_t patch_v = 0;
	PostgresInstanceType type_v = PostgresInstanceType::POSTGRES;

	auto operator<=>(const PostgresVersion &rhs) const {
		return std::tie(major_v, minor_v, patch_v) <=> std::tie(rhs.major_v, rhs.minor_v, rhs.patch_v);
	}
};

} // namespace duckdb
