//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/external_file_cache_util.cpp
//
//
//===----------------------------------------------------------------------===//

#include "iresearch/storage/external_file_cache/external_file_cache_util.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/enums/cache_validation_mode.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/open_file_info.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/settings.hpp"

namespace duckdb {

CacheValidationInfo ExternalFileCacheUtil::GetValidationInfo(FileMetadata stats) {
	CacheValidationInfo result;
	result.file_size = NumericCast<idx_t>(stats.file_size);
	result.last_modified = stats.last_modification_time;
	result.cache_valid_until = stats.cache_valid_until;
	result.version_tag = std::move(stats.version_tag);
	return result;
}

CacheValidationInfo ExternalFileCacheUtil::GetValidationInfo(const ExtendedOpenFileInfo &listed) {
	CacheValidationInfo result;
	result.file_size = listed.file_size;
	result.last_modified = listed.last_modified.value_or(timestamp_t(0));
	result.version_tag = listed.etag.value_or(std::string());
	return result;
}

bool ExternalFileCacheUtil::ChangedSinceIndexed(const ExtendedOpenFileInfo &indexed,
                                                const CacheValidationInfo &current) {
	return CacheValidation::Compare(GetValidationInfo(indexed), current) == FileVersionMatch::CHANGED;
}

void ExternalFileCacheUtil::ThrowChangedSinceIndexed(const std::string &path, const std::string &index) {
	ThrowIndexOutOfDate(index, absl::StrCat("file \"", path, "\" changed"));
}

void ExternalFileCacheUtil::ThrowIndexOutOfDate(const std::string &index, std::string_view reason) {
	throw IOException({{"sqlstate", "55000"}, {"hint", absl::StrCat("Run REINDEX INDEX \"", index, "\".")}},
	                  absl::StrCat("index \"", index, "\" is out of date: ", reason));
}

CacheValidationMode ExternalFileCacheUtil::GetCacheValidationMode(const OpenFileInfo &info,
                                                                  optional_ptr<ClientContext> client_context,
                                                                  DatabaseInstance &db) {
	// First check if explicitly set in OpenFileInfo options (per-file override).
	bool validate_cache;
	if (info.extended_info != nullptr &&
	    info.extended_info->TryGetOption("validate_external_file_cache", validate_cache)) {
		return validate_cache ? CacheValidationMode::VALIDATE_ALL : CacheValidationMode::NO_VALIDATION;
	}

	// If client context is available, check client-local settings first, then fall back to database config.
	if (client_context) {
		return Settings::Get<ValidateExternalFileCacheSetting>(*client_context);
	}

	// No client context, fall back to database config.
	return Settings::Get<ValidateExternalFileCacheSetting>(db);
}

} // namespace duckdb
