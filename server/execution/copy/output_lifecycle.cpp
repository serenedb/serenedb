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

#include "server/execution/copy/output_lifecycle.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <span>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/network/http/client.hpp"

namespace duckdb {

CopyOutputFile::CopyOutputFile(ClientContext& context,
                               const std::string& target,
                               CopyTempFile temp_file)
  : _context(context), _target(target) {
  auto& fs = FileSystem::GetFileSystem(context);
  if (temp_file == CopyTempFile::Always ||
      (temp_file == CopyTempFile::IfFileExists && fs.FileExists(target))) {
    _temporary =
      fs.JoinPath(StringUtil::GetFilePath(target),
                  absl::StrCat("tmp_", StringUtil::GetFileName(target)));
  }
}

void CopyOutputFile::MoveToTarget() const {
  if (!_temporary.empty()) {
    FileSystem::GetFileSystem(_context).MoveFile(_temporary, _target);
  }
}

static void RemoveWhileAnswered(
  std::span<const std::string> paths,
  absl::FunctionRef<void(const std::string&)> remove) {
  for (const auto& path : paths) {
    try {
      remove(path);
    } catch (const std::exception& ex) {
      if (FileSystem::IsRemoteFile(path) &&
          !irs::http::IsRefusal(irs::pg::ToSqlError(ex))) {
        return;
      }
    }
  }
}

CopyOutputLifecycle::~CopyOutputLifecycle() {
  try {
    Cleanup();
  } catch (...) {  // NOLINT
  }
}

CopyOutputOwnership CopyOutputLifecycle::GetOwnership(
  const std::string& path) const {
  auto& fs = FileSystem::GetFileSystem(context);
  if (fs.TryFileExists(path) != FileExistence::MISSING ||
      (!FileSystem::IsRemoteFile(path) &&
       fs.TryDirectoryExists(path) != FileExistence::MISSING) ||
      fs.IsPipe(path)) {
    return CopyOutputOwnership::PRESERVE;
  }
  return CopyOutputOwnership::REMOVE_ON_FAILURE;
}

void CopyOutputLifecycle::Cleanup() {
  irs::TrackedVector<std::string> files_to_remove;
  irs::TrackedVector<std::string> directories_to_remove;
  {
    absl::MutexLock guard(lock);
    if (successful) {
      return;
    }
    for (auto& file : files) {
      if (file.ownership == CopyOutputOwnership::REMOVE_ON_FAILURE) {
        files_to_remove.push_back(std::move(file.path));
      }
    }
    directories_to_remove = std::move(created_directories);
  }

  TaskScheduler::InterruptScope held;
  auto& fs = FileSystem::GetFileSystem(context);
  if (!files_to_remove.empty()) {
    try {
      fs.RemoveFiles(files_to_remove);
    } catch (...) {  // NOLINT
      RemoveWhileAnswered(files_to_remove, [&](const std::string& file) {
        fs.TryRemoveFile(file);
      });
    }
  }

  irs::containers::SortUnique(
    directories_to_remove,
    [](const std::string& left, const std::string& right) {
      if (left.size() != right.size()) {
        return left.size() > right.size();
      }
      return left < right;
    });
  RemoveWhileAnswered(directories_to_remove, [&](const std::string& directory) {
    fs.RemoveDirectoryExtended(directory, {RemoveDirectoryMode::SINGLE});
  });
}

void CopyOutputLifecycle::RegisterFile(std::string path) {
  auto ownership = GetOwnership(path);
  absl::MutexLock guard(lock);
  files.push_back({std::move(path), ownership});
}

void CopyOutputLifecycle::RegisterCreatedDirectory(std::string path) {
  absl::MutexLock guard(lock);
  created_directories.push_back(std::move(path));
}

void CopyOutputLifecycle::MarkSuccessful() noexcept {
  absl::MutexLock guard(lock);
  successful = true;
}

}  // namespace duckdb
