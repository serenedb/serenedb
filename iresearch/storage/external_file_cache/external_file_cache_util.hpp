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

#include <string_view>

#include "iresearch/common/enums/cache_validation_mode.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/storage/external_file_cache/cache_validation.hpp"

namespace duckdb {

struct ExtendedOpenFileInfo;
struct FileHandle;
struct FileMetadata;
struct OpenFileInfo;
class ClientContext;

struct ExternalFileCacheUtil {
  //! What tells the versions of an open file apart, from one stat of its
  //! handle: every way into the cache records it, so that a later open of the
  //! same version asks the store nothing
  static CacheValidationInfo GetValidationInfo(FileMetadata stats);
  static CacheValidationInfo GetValidationInfo(
    const ExtendedOpenFileInfo& listed);

  static bool ChangedSinceIndexed(const ExtendedOpenFileInfo& indexed,
                                  const CacheValidationInfo& current);
  static bool OnlyGrewSinceIndexed(const ExtendedOpenFileInfo& indexed,
                                   const CacheValidationInfo& current,
                                   FileHandle& handle);
  static uint32_t TailChecksum(FileHandle& handle, idx_t size);
  [[noreturn]] static void ThrowChangedSinceIndexed(const std::string& path,
                                                    const std::string& index);
  [[noreturn]] static void ThrowIndexOutOfDate(const std::string& index,
                                               std::string_view reason);

  //! Get the cache validation mode in order of file open info, client context
  //! (for client-local settings), or database config.
  static CacheValidationMode GetCacheValidationMode(
    const OpenFileInfo& info, optional_ptr<ClientContext> client_context);
};

}  // namespace duckdb
