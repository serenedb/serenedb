////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/constants.hpp"

namespace duckdb {
class FileSystem;

//! What the operating system can tell us about processes: who we are, who is still alive, and
//! who to name in an error message.
struct ProcessUtil {
	//! The id of the process this code is running in
	DUCKDB_API static int64_t CurrentProcessId();
	//! Whether a process with this id exists. Answers true whenever it cannot tell, so a process
	//! we may not inspect is never taken for a dead one.
	DUCKDB_API static bool ProcessIsRunning(int64_t pid);
	//! Best-effort description of a process - its name, and its owner where we can get it - for
	//! error messages. Empty when the platform cannot say.
	DUCKDB_API static std::string GetProcessDescription(FileSystem &fs, int64_t pid);
};

} // namespace duckdb
