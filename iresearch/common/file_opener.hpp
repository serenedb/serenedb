//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/file_opener.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <string>
#include "iresearch/common/winapi.hpp"
#include "iresearch/main/setting_info.hpp"

namespace duckdb {

class ClientContext;
class Value;
class Logger;

struct FileOpenerInfo {
	std::string file_path;
};

//! Abstract type that provide client-specific context to FileSystem.
class FileOpener {
public:
	FileOpener() {
	}
	virtual ~FileOpener() {};

	virtual SettingLookupResult TryGetCurrentSetting(const Identifier &key, Value &result, FileOpenerInfo &info);
	virtual SettingLookupResult TryGetCurrentSetting(const Identifier &key, Value &result) = 0;
	virtual optional_ptr<ClientContext> TryGetClientContext() = 0;

	DUCKDB_API virtual Logger &GetLogger() const = 0;
	DUCKDB_API static optional_ptr<ClientContext> TryGetClientContext(optional_ptr<FileOpener> opener);
	DUCKDB_API static SettingLookupResult TryGetCurrentSetting(optional_ptr<FileOpener> opener, const Identifier &key,
	                                                           Value &result);
};

} // namespace duckdb
