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

#include <absl/strings/strip.h>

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

bool CacheValidation::HasValidationMetadata(const FileVersion& version) {
  return !version.version_tag.empty() ||
         HasUsableLastModified(version.last_modified);
}

static std::string_view Unquoted(std::string_view tag) {
  return absl::StripPrefix(absl::StripSuffix(tag, "\""), "\"");
}

FileVersionMatch CacheValidation::CompareTags(std::string_view recorded,
                                              std::string_view current) {
  if (Unquoted(recorded) == Unquoted(current)) {
    return FileVersionMatch::SAME;
  }
  return recorded.starts_with(GCS_GENERATION_TAG) ==
             current.starts_with(GCS_GENERATION_TAG)
           ? FileVersionMatch::CHANGED
           : FileVersionMatch::UNKNOWN;
}

FileVersionMatch CacheValidation::Compare(const FileVersion& recorded,
                                          const FileVersion& current) {
  if (recorded.file_size.IsValid() && current.file_size.IsValid() &&
      recorded.file_size != current.file_size) {
    return FileVersionMatch::CHANGED;
  }
  if (!recorded.version_tag.empty() && !current.version_tag.empty()) {
    return CompareTags(recorded.version_tag, current.version_tag);
  }
  if (!HasUsableLastModified(recorded.last_modified) ||
      !HasUsableLastModified(current.last_modified)) {
    return FileVersionMatch::UNKNOWN;
  }
  if (recorded.last_modified != current.last_modified) {
    return FileVersionMatch::CHANGED;
  }
  if (recorded.version_tag != current.version_tag) {
    return FileVersionMatch::UNKNOWN;
  }

  // The last modified time matches. However, we cannot blindly trust this,
  // because some file systems use a low resolution clock to set the last
  // modified time. So, we will require that the version was recorded more than
  // 10 seconds after the last modified time.
  static constexpr int64_t LAST_MODIFIED_THRESHOLD = 10LL * 1000LL * 1000LL;
  const bool settled =
    recorded.observed_at > recorded.last_modified &&
    recorded.observed_at.value - recorded.last_modified.value >
      LAST_MODIFIED_THRESHOLD;
  return settled ? FileVersionMatch::SAME : FileVersionMatch::UNKNOWN;
}

bool CacheValidation::IsValid(const CacheValidationInfo& cached,
                              const CacheValidationInfo& current) {
  if (cached.IsCacheReuseProhibited() || current.IsCacheReuseProhibited()) {
    return false;
  }
  const auto match = Compare(cached, current);
  if (match != FileVersionMatch::UNKNOWN || HasValidationMetadata(cached) ||
      HasValidationMetadata(current)) {
    return match == FileVersionMatch::SAME;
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
