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

#pragma once

#include <absl/synchronization/mutex.h>

#include <string>

#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/copy/temp_file.hpp"

namespace duckdb {

class ClientContext;

enum class CopyOutputOwnership : uint8_t {
  //! Preserve the path because this query cannot prove that it created it.
  PRESERVE,
  //! Remove the path if the query fails.
  REMOVE_ON_FAILURE,
};

class CopyOutputFile {
 public:
  CopyOutputFile(ClientContext& context, const std::string& target,
                 CopyTempFile temp_file);

  const std::string& Path() const noexcept {
    return _temporary.empty() ? _target : _temporary;
  }
  void MoveToTarget() const;

 private:
  ClientContext& _context;
  const std::string& _target;
  std::string _temporary;
};

class CopyOutputLifecycle {
 public:
  explicit CopyOutputLifecycle(ClientContext& context_p) : context(context_p) {}
  ~CopyOutputLifecycle();

 public:
  void RegisterFile(std::string path) ABSL_LOCKS_EXCLUDED(lock);
  void RegisterCreatedDirectory(std::string path) ABSL_LOCKS_EXCLUDED(lock);
  void MarkSuccessful() noexcept ABSL_LOCKS_EXCLUDED(lock);

 private:
  struct FileEntry {
    std::string path;
    CopyOutputOwnership ownership = CopyOutputOwnership::PRESERVE;
  };

 private:
  CopyOutputOwnership GetOwnership(const std::string& path) const
    ABSL_LOCKS_EXCLUDED(lock);
  void Cleanup() ABSL_LOCKS_EXCLUDED(lock);

 private:
  ClientContext& context;
  absl::Mutex lock;
  irs::TrackedVector<FileEntry> files ABSL_GUARDED_BY(lock);
  irs::TrackedVector<std::string> created_directories ABSL_GUARDED_BY(lock);
  bool successful ABSL_GUARDED_BY(lock) = false;
};

}  // namespace duckdb
