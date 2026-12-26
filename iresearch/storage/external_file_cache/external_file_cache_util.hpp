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

#include "iresearch/common/enums/cache_validation_mode.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/storage/external_file_cache/cache_validation.hpp"

namespace duckdb {

struct OpenFileInfo;
struct FileHandle;
class ClientContext;

struct ExternalFileCacheUtil {
	//! What tells the versions of an open file apart, from one stat of its handle: every way into the cache records
	//! it, so that a later open of the same version asks the store nothing
	DUCKDB_API static CacheValidationInfo GetValidationInfo(FileHandle &handle);

	//! Get the cache validation mode in order of file open info, client context (for client-local settings), or
	//! database config.
	DUCKDB_API static CacheValidationMode
	GetCacheValidationMode(const OpenFileInfo &info, optional_ptr<ClientContext> client_context);
};

} // namespace duckdb
