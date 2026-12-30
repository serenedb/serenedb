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

#include "iresearch/io/files/file_list.hpp"

#include <mutex>
#include <utility>

#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/sql_exception.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// MultiFileListIterator
//===--------------------------------------------------------------------===//
MultiFileListIterationHelper::MultiFileListIterator::MultiFileListIterator(
  optional_ptr<const MultiFileList> file_list_p)
  : file_list(file_list_p) {
  if (!file_list) {
    return;
  }

  file_list->InitializeScan(file_scan_data);
  if (!file_list->Scan(file_scan_data, current_file)) {
    // There is no first file: move iterator to nop state
    file_list = nullptr;
    file_scan_data.current_file_idx = DConstants::INVALID_INDEX;
  }
}

void MultiFileListIterationHelper::MultiFileListIterator::Next() {
  if (!file_list) {
    return;
  }

  if (!file_list->Scan(file_scan_data, current_file)) {
    // exhausted collection: move iterator to nop state
    file_list = nullptr;
    file_scan_data.current_file_idx = DConstants::INVALID_INDEX;
  }
}

//===--------------------------------------------------------------------===//
// MultiFileList
//===--------------------------------------------------------------------===//
std::vector<OpenFileInfo> MultiFileList::GetDisplayFileList(
  optional_idx max_files) const {
  std::vector<OpenFileInfo> files;
  for (idx_t i = 0;; i++) {
    if (max_files.IsValid() && files.size() >= max_files.GetIndex()) {
      break;
    }
    auto file = GetFile(i);
    if (file.path.empty()) {
      break;
    }
    files.push_back(std::move(file));
  }
  return files;
}

std::vector<OpenFileInfo> MultiFileList::GetAllFiles() const {
  return MultiFileList::GetDisplayFileList();
}

std::vector<OpenFileInfo> MultiFileList::GetSchemaFiles(ClientContext&,
                                                        idx_t max_files) const {
  std::vector<OpenFileInfo> files;
  MultiFileListScanData scan;
  InitializeScan(scan);
  OpenFileInfo file;
  while (files.size() < max_files && Scan(scan, file)) {
    files.push_back(std::move(file));
  }
  return files;
}

MultiFileCount MultiFileList::GetFileCount(idx_t min_exact_count) const {
  return MultiFileCount(GetTotalFileCount());
}

bool MultiFileList::Scan(MultiFileListScanData& iterator,
                         OpenFileInfo& result_file) const {
  D_ASSERT(iterator.current_file_idx != DConstants::INVALID_INDEX);
  if (iterator.scan_type == MultiFileListScanType::FETCH_IF_AVAILABLE &&
      !FileIsAvailable(iterator.current_file_idx)) {
    return false;
  }
  auto maybe_file = GetFile(iterator.current_file_idx);

  if (maybe_file.path.empty()) {
    D_ASSERT(iterator.current_file_idx >= GetTotalFileCount());
    return false;
  }

  result_file = std::move(maybe_file);
  iterator.current_file_idx++;
  return true;
}

bool MultiFileList::FileIsAvailable(idx_t i) const { return true; }

bool MultiFileList::TakeFiles(MultiFileListScanData& taken,
                              std::vector<OpenFileInfo>& files) {
  OpenFileInfo file;
  while (Scan(taken, file)) {
    files.push_back(std::move(file));
  }
  return !files.empty();
}

//===--------------------------------------------------------------------===//
// SimpleMultiFileList
//===--------------------------------------------------------------------===//
static std::vector<OpenFileInfo> NumberedFiles(
  std::vector<OpenFileInfo> files) {
  for (idx_t i = 0; i < files.size(); i++) {
    if (!files[i].file_index.IsValid()) {
      files[i].file_index = i;
    }
  }
  return files;
}

SimpleMultiFileList::SimpleMultiFileList(std::vector<OpenFileInfo> paths_p)
  : paths(NumberedFiles(std::move(paths_p))) {}

std::vector<OpenFileInfo> SimpleMultiFileList::GetAllFiles() const {
  return paths;
}

FileExpandResult SimpleMultiFileList::GetExpandResult() const {
  if (paths.size() > 1) {
    return FileExpandResult::MULTIPLE_FILES;
  } else if (paths.size() == 1) {
    return FileExpandResult::SINGLE_FILE;
  }

  return FileExpandResult::NO_FILES;
}

OpenFileInfo SimpleMultiFileList::GetFile(idx_t i) const {
  if (paths.empty() || i >= paths.size()) {
    return OpenFileInfo("");
  }

  return paths[i];
}

idx_t SimpleMultiFileList::GetTotalFileCount() const { return paths.size(); }

//===--------------------------------------------------------------------===//
// LazyFileList
//===--------------------------------------------------------------------===//
std::vector<OpenFileInfo> LazyMultiFileList::GetAllFiles() const {
  ExpandUntil(DConstants::INVALID_INDEX);
  absl::MutexLock lck(lock);
  return expanded_files;
}

idx_t LazyMultiFileList::GetTotalFileCount() const {
  ExpandUntil(DConstants::INVALID_INDEX);
  absl::MutexLock lck(lock);
  return expanded_files.size();
}

MultiFileCount LazyMultiFileList::GetFileCount(idx_t min_exact_count) const {
  // expand files so that we get to min_exact_count
  ExpandUntil(min_exact_count);
  absl::MutexLock lck(lock);
  return MultiFileCount(expanded_files.size(),
                        all_files_expanded
                          ? FileExpansionType::ALL_FILES_EXPANDED
                          : FileExpansionType::NOT_ALL_FILES_KNOWN,
                        expanded_share);
}

FileExpandResult LazyMultiFileList::GetExpandResult() const {
  // GetFile(1) will ensure at least the first 2 files are expanded if they are
  // available
  (void)GetFile(1);

  absl::MutexLock lck(lock);
  if (expanded_files.size() > 1) {
    return FileExpandResult::MULTIPLE_FILES;
  } else if (expanded_files.size() == 1) {
    return FileExpandResult::SINGLE_FILE;
  }
  return FileExpandResult::NO_FILES;
}

bool LazyMultiFileList::FileIsAvailable(idx_t i) const {
  absl::MutexLock lck(lock);
  return i < expanded_files.size();
}

OpenFileInfo LazyMultiFileList::GetFile(idx_t i) const {
  for (;; ExpandUntil(i + 1)) {
    absl::MutexLock lck(lock);
    if (i < expanded_files.size()) {
      return expanded_files[i];
    }
    if (all_files_expanded) {
      return OpenFileInfo("");
    }
  }
}

bool LazyMultiFileList::ExpandAhead(idx_t count) const {
  if (IsExpanded(count)) {
    return false;
  }
  const std::unique_lock expansion{expansion_lock, std::try_to_lock};
  if (!expansion || all_files_expanded || error) {
    return false;
  }
  try {
    ExpandPath();
    return true;
  } catch (const irs::QueryCanceled&) {
    throw;
  } catch (...) {
    error = std::current_exception();
    return false;
  }
}

bool LazyMultiFileList::TakeFiles(MultiFileListScanData&,
                                  std::vector<OpenFileInfo>& files) {
  if (!expanded_files.empty()) {
    files = std::exchange(expanded_files, {});
    return true;
  }
  if (all_files_expanded) {
    return false;
  }
  all_files_expanded = !ExpandNextPath(files);
  return true;
}

bool LazyMultiFileList::IsExpanded(idx_t count) const {
  absl::MutexLock lck(lock);
  return all_files_expanded || expanded_files.size() >= count;
}

void LazyMultiFileList::ExpandUntil(idx_t count) const {
  if (IsExpanded(count)) {
    return;
  }
  absl::MutexLock expansion(expansion_lock);
  while (!IsExpanded(count)) {
    ExpandPath();
  }
}

void LazyMultiFileList::ExpandPath() const {
  if (error) {
    std::rethrow_exception(std::exchange(error, nullptr));
  }
  if (context) {
    context->InterruptCheck();
  }
  std::vector<OpenFileInfo> files;
  const bool expanded = ExpandNextPath(files);
  const auto share = expanded ? ListedShare() : 1;

  absl::MutexLock lck(lock);
  for (auto& file : files) {
    file.file_index = expanded_files.size();
    expanded_files.push_back(std::move(file));
  }
  expanded_share = share;
  all_files_expanded = !expanded;
}

}  // namespace duckdb
