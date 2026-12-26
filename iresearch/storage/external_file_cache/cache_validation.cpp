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

#include "iresearch/storage/external_file_cache/cache_validation.hpp"

#include "iresearch/common/operator/subtract.hpp"

namespace duckdb {

bool CacheValidationInfo::IsCacheReuseProhibited() const {
  return cache_valid_until && *cache_valid_until == timestamp_t::ninfinity();
}

bool CacheValidationInfo::IsExpired() const {
  return cache_valid_until &&
         Timestamp::GetCurrentTimestamp() >= *cache_valid_until;
}

//! Whether the last modified timestamp is usable as a cache validator
static bool HasUsableLastModified(timestamp_t last_modified) {
  return last_modified.IsFinite() && last_modified != timestamp_t(0);
}

//! Whether the version tags, or else the last modified times, of [cached] and
//! [current] name one version
static bool ValidatorsMatch(const CacheValidationInfo& cached,
                            const CacheValidationInfo& current) {
  if (!current.version_tag.empty() || !cached.version_tag.empty()) {
    return cached.version_tag ==
           current.version_tag;  // Validity checked by version tag
  }
  if (cached.last_modified != current.last_modified) {
    return false;  // The file has certainly been modified
  }

  // If the modified time is not assigned, we can't validate it.
  if (!current.last_modified.IsFinite() || !cached.last_modified.IsFinite()) {
    return false;
  }

  // The last modified time matches. However, we cannot blindly trust this,
  // because some file systems use a low resolution clock to set the last
  // modified time. So, we will require that the last modified time is more than
  // 10 seconds ago.
  static constexpr int64_t LAST_MODIFIED_THRESHOLD = 10LL * 1000LL * 1000LL;
  const auto access_time = Timestamp::GetCurrentTimestamp();
  if (access_time < current.last_modified) {
    return false;  // Last modified in the future?
  }
  int64_t last_modified_time;
  if (!TrySubtractOperator::Operation(access_time, current.last_modified,
                                      last_modified_time)) {
    // out of range
    return false;
  }
  return last_modified_time > LAST_MODIFIED_THRESHOLD;
}

bool CacheValidation::HasValidationMetadata(const CacheValidationInfo& info) {
  return !info.version_tag.empty() || HasUsableLastModified(info.last_modified);
}

bool CacheValidation::IsValid(const CacheValidationInfo& cached,
                              const CacheValidationInfo& current) {
  if (cached.IsCacheReuseProhibited() || current.IsCacheReuseProhibited()) {
    return false;
  }
  if (cached.file_size.IsValid() && current.file_size.IsValid() &&
      cached.file_size != current.file_size) {
    return false;  // The file has certainly been modified
  }
  if (HasValidationMetadata(cached) || HasValidationMetadata(current)) {
    return ValidatorsMatch(cached, current);
  }
  // No validators at all: cached data may be served within the freshness
  // deadline the storage backend granted when the cache entry was created
  // (e.g., HTTP Cache-Control).
  if (!cached.cache_valid_until) {
    return false;  // The backend does not provide expiry information, so we
                   // cannot validate at all
  }
  return Timestamp::GetCurrentTimestamp() < *cached.cache_valid_until;
}

void CacheValidation::TightenDeadline(
  std::optional<timestamp_t>& cached,
  const std::optional<timestamp_t>& current) {
  if (current && (!cached || *current < *cached)) {
    cached = current;
  }
}

}  // namespace duckdb
