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

#include <optional>
#include <string>

#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/timestamp.hpp"

namespace duckdb {

struct CacheValidationInfo {
  //! Whether the backend explicitly prohibits reuse. Validators cannot make
  //! such an entry reusable.
  bool IsCacheReuseProhibited() const;
  //! Whether the freshness deadline has passed, including explicitly stale
  //! entries. An ordinarily expired entry can still be revalidated using
  //! validators.
  bool IsExpired() const;

  //! Version tag (e.g., HTTP ETag). Empty if the storage backend does not
  //! provide one.
  std::string version_tag;
  //! Last modified time. Zero/non-finite if the storage backend does not
  //! provide one.
  timestamp_t last_modified = timestamp_t(0);
  //! Freshness deadline for files without validators (e.g., HTTP
  //! Cache-Control). The deadline is exclusive: cached data may be served only
  //! while the current time is before it. Unset means the storage backend does
  //! not provide expiry information. Positive/negative infinity mean always
  //! valid/invalid.
  std::optional<timestamp_t> cache_valid_until;
  //! File size. Unset if the storage backend does not provide one.
  optional_idx file_size;
};

struct CacheValidation {
  //! Whether what was cached of the version [cached] is that of the version
  //! [current]: another file size is another version whatever the validators
  //! say, and a file without validators is valid within the freshness deadline
  static bool IsValid(const CacheValidationInfo& cached,
                      const CacheValidationInfo& current);
  //! Whether the version tag/last modified time provide any cache validation
  //! metadata
  static bool HasValidationMetadata(const CacheValidationInfo& info);
  //! Moves the freshness deadline [cached] to [current] when that one is
  //! earlier
  static void TightenDeadline(std::optional<timestamp_t>& cached,
                              const std::optional<timestamp_t>& current);
};

}  // namespace duckdb
