//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/checkpoint_abort.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"

#include <magic_enum/magic_enum.hpp>

namespace duckdb {

enum class CheckpointAbort : uint8_t {
	NO_ABORT = 0,
	DEBUG_ABORT_BEFORE_TRUNCATE = 1,
	DEBUG_ABORT_BEFORE_HEADER = 2,
	DEBUG_ABORT_AFTER_FREE_LIST_WRITE = 3,
	DEBUG_ABORT_BEFORE_WAL_FINISH = 4,
	DEBUG_ABORT_BEFORE_MOVING_RECOVERY = 5,
	DEBUG_ABORT_BEFORE_DELETING_CHECKPOINT_WAL = 6,
	DEBUG_ABORT_BEFORE_HEADER_NON_FATAL = 7,
	DEBUG_ABORT_IN_MEMORY_CHECKPOINT = 8,
	DEBUG_ABORT_BEFORE_WAL_FLUSH = 9
};

} // namespace duckdb

namespace magic_enum {

template <>
constexpr customize::customize_t
customize::enum_name<duckdb::CheckpointAbort>(duckdb::CheckpointAbort value) noexcept {
	switch (value) {
	case duckdb::CheckpointAbort::NO_ABORT:
		return "NONE";
	case duckdb::CheckpointAbort::DEBUG_ABORT_BEFORE_TRUNCATE:
		return "BEFORE_TRUNCATE";
	case duckdb::CheckpointAbort::DEBUG_ABORT_BEFORE_HEADER:
		return "BEFORE_HEADER";
	case duckdb::CheckpointAbort::DEBUG_ABORT_AFTER_FREE_LIST_WRITE:
		return "AFTER_FREE_LIST_WRITE";
	case duckdb::CheckpointAbort::DEBUG_ABORT_BEFORE_WAL_FINISH:
		return "BEFORE_WAL_FINISH";
	case duckdb::CheckpointAbort::DEBUG_ABORT_BEFORE_MOVING_RECOVERY:
		return "BEFORE_MOVING_RECOVERY";
	case duckdb::CheckpointAbort::DEBUG_ABORT_BEFORE_DELETING_CHECKPOINT_WAL:
		return "BEFORE_DELETING_CHECKPOINT_WAL";
	case duckdb::CheckpointAbort::DEBUG_ABORT_BEFORE_HEADER_NON_FATAL:
		return "BEFORE_HEADER_NON_FATAL";
	case duckdb::CheckpointAbort::DEBUG_ABORT_IN_MEMORY_CHECKPOINT:
		return "IN_MEMORY_CHECKPOINT";
	case duckdb::CheckpointAbort::DEBUG_ABORT_BEFORE_WAL_FLUSH:
		return "BEFORE_WAL_FLUSH";
	}
	return default_tag;
}

} // namespace magic_enum
