////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/io/cache/external_file_cache_util.hpp"

#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <string_view>

#include "iresearch/io/cache/validation_mode.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

CacheValidationInfo ExternalFileCacheUtil::GetValidationInfo(
  FileMetadata stats) {
  CacheValidationInfo result;
  result.file_size = NumericCast<idx_t>(stats.file_size);
  result.last_modified = stats.last_modification_time;
  result.cache_valid_until = stats.cache_valid_until;
  result.version_tag = std::move(stats.version_tag);
  return result;
}

CacheValidationInfo ExternalFileCacheUtil::GetValidationInfo(
  const ExtendedOpenFileInfo& listed) {
  CacheValidationInfo result;
  result.file_size = listed.file_size;
  result.last_modified = listed.last_modified.value_or(timestamp_t(0));
  result.version_tag = listed.etag.value_or(std::string());
  return result;
}

bool ExternalFileCacheUtil::ChangedSinceIndexed(
  const ExtendedOpenFileInfo& indexed, const CacheValidationInfo& current) {
  return CacheValidation::Compare(GetValidationInfo(indexed), current) ==
         FileVersionMatch::CHANGED;
}

bool ExternalFileCacheUtil::OnlyGrewSinceIndexed(
  const ExtendedOpenFileInfo& indexed, const CacheValidationInfo& current,
  FileHandle& handle) {
  return indexed.indexed_tail && current.file_size.IsValid() &&
         current.file_size.GetIndex() > indexed.file_size.GetIndex() &&
         TailChecksum(handle, indexed.file_size.GetIndex()) ==
           *indexed.indexed_tail;
}

uint32_t ExternalFileCacheUtil::TailChecksum(FileHandle& handle, idx_t size) {
  std::array<char, 4096> tail;
  const auto count = std::min<idx_t>(size, tail.size());
  handle.Read(tail.data(), count, size - count);
  return static_cast<uint32_t>(absl::ComputeCrc32c({tail.data(), count}));
}

void ExternalFileCacheUtil::ThrowChangedSinceIndexed(const std::string& path,
                                                     const std::string& index) {
  ThrowIndexOutOfDate(index, absl::StrCat("file \"", path, "\" changed"));
}

void ExternalFileCacheUtil::ThrowIndexOutOfDate(const std::string& index,
                                                std::string_view reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                  ERR_MSG("index \"", index, "\" is out of date: ", reason),
                  ERR_HINT("Run REINDEX INDEX \"", index, "\"."));
}

CacheValidationMode ExternalFileCacheUtil::GetCacheValidationMode(
  const OpenFileInfo& info, optional_ptr<ClientContext> client_context) {
  // First check if explicitly set in OpenFileInfo options (per-file override).
  bool validate_cache;
  if (info.extended_info != nullptr &&
      info.extended_info->TryGetOption("validate_external_file_cache",
                                       validate_cache)) {
    return validate_cache ? CacheValidationMode::VALIDATE_ALL
                          : CacheValidationMode::NO_VALIDATION;
  }

  // If client context is available, check client-local settings first, then
  // fall back to database config.
  if (client_context) {
    return Settings::Get<ValidateExternalFileCacheSetting>(*client_context);
  }

  // No client context, fall back to database config.
  return Settings::Get<ValidateExternalFileCacheSetting>(
    irs::Runtime::Get().Config());
}

}  // namespace duckdb
