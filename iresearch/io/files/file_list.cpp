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

#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/exception.hpp"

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
MultiFileList::MultiFileList() {}

MultiFileList::~MultiFileList() = default;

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
LazyMultiFileList::LazyMultiFileList(optional_ptr<ClientContext> context_p)
  : context(context_p) {}

std::vector<OpenFileInfo> LazyMultiFileList::GetAllFiles() const {
  absl::MutexLock lck(lock);
  while (ExpandNextPathInternal()) {
  }
  return expanded_files;
}

idx_t LazyMultiFileList::GetTotalFileCount() const {
  absl::MutexLock lck(lock);
  while (ExpandNextPathInternal()) {
  }
  return expanded_files.size();
}

MultiFileCount LazyMultiFileList::GetFileCount(idx_t min_exact_count) const {
  absl::MutexLock lck(lock);
  // expand files so that we get to min_exact_count
  while (!all_files_expanded && expanded_files.size() < min_exact_count &&
         ExpandNextPathInternal()) {
  }
  if (all_files_expanded) {
    return MultiFileCount(expanded_files.size());
  }
  return MultiFileCount(expanded_files.size(),
                        FileExpansionType::NOT_ALL_FILES_KNOWN, ListedShare());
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
  absl::MutexLock lck(lock);
  while (expanded_files.size() <= i) {
    if (!ExpandNextPathInternal()) {
      return OpenFileInfo("");
    }
  }
  D_ASSERT(expanded_files.size() > i);
  return expanded_files[i];
}

bool LazyMultiFileList::ExpandNextPathInternal() const {
  if (all_files_expanded) {
    return false;
  }
  if (context && context->IsInterrupted()) {
    throw InterruptException();
  }
  auto file_index = expanded_files.size();
  if (!ExpandNextPath()) {
    all_files_expanded = true;
    return false;
  }
  for (; file_index < expanded_files.size(); file_index++) {
    expanded_files[file_index].file_index = file_index;
  }
  return true;
}

}  // namespace duckdb
