#include "iresearch/main/database_path_and_type.hpp"

#include "iresearch/storage/magic_bytes.hpp"
#include "iresearch/main/client_context.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

std::string DBPathAndType::ExtensionPrefix(const std::string &path) {
	auto first_colon = path.find(':');
	if (first_colon == std::string::npos || first_colon < 2) { // needs to be at least two characters because windows c: ...
		return "";
	}
	if (path.substr(first_colon, 3) == "://") {
		return "";
	}
	auto prefix = path.substr(0, first_colon);
	for (auto &ch : prefix) {
		if (!isalnum(static_cast<unsigned char>(ch)) && ch != '_') {
			return "";
		}
	}
	return prefix;
}

void DBPathAndType::ExtractExtensionPrefix(std::string &path, std::string &db_type) {
	auto extension = ExtensionPrefix(path);
	if (!extension.empty()) {
		// path is prefixed with an extension - remove the first occurrence of it
		path = path.substr(extension.length() + 1);
		// Store the raw user prefix normalized to lowercase. The alias is
		// applied only at lookup/comparison sites — symmetric with how the
		// `TYPE 'xxx'` option preserves the user-supplied value.
		db_type = absl::AsciiStrToLower(extension);
	}
}

void DBPathAndType::CheckMagicBytes(QueryContext context, FileSystem &fs, std::string &path, std::string &db_type) {
	// if there isn't - check the magic bytes of the file (if any)
	auto file_type = MagicBytes::CheckMagicBytes(context, fs, path);
	db_type.clear();
	if (file_type == DataFileType::SQLITE_FILE) {
		db_type = "sqlite";
	}
}

void DBPathAndType::ResolveDatabaseType(FileSystem &fs, std::string &path, std::string &db_type) {
	if (!db_type.empty()) {
		// database type specified explicitly - no need to check
		return;
	}
	// check for an extension prefix
	ExtractExtensionPrefix(path, db_type);
	if (!db_type.empty()) {
		// extension prefix was provided (e.g. sqlite:/path/to/file.db) - we are done
		return;
	}
	// check database type by reading the magic bytes of a file
	DBPathAndType::CheckMagicBytes(QueryContext(), fs, path, db_type);
}

} // namespace duckdb
