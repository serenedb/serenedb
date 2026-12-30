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

#include <exception>
#include <memory>
#include <string>
#include <vector>

#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

class MultiFileList;

enum class FileExpandResult : uint8_t {
  NO_FILES,
  SINGLE_FILE,
  MULTIPLE_FILES,
};
enum class MultiFileListScanType {
  ALWAYS_FETCH,
  FETCH_IF_AVAILABLE,
};

enum class FileExpansionType {
  ALL_FILES_EXPANDED,
  NOT_ALL_FILES_KNOWN,
};

struct MultiFileListScanData {
  idx_t current_file_idx = DConstants::INVALID_INDEX;
  MultiFileListScanType scan_type = MultiFileListScanType::ALWAYS_FETCH;
};

struct MultiFileCount {
  explicit MultiFileCount(
    idx_t count, FileExpansionType type = FileExpansionType::ALL_FILES_EXPANDED,
    double listed_share = 1)
    : count(count), type(type), listed_share(listed_share) {}

  double EstimateTotal() const {
    return count == 0 ? 0 : static_cast<double>(count) / listed_share;
  }

  idx_t count;
  FileExpansionType type;
  double listed_share;
};

class MultiFileListIterationHelper {
 public:
  explicit MultiFileListIterationHelper(const MultiFileList& collection)
    : file_list(collection) {}

 private:
  const MultiFileList& file_list;

 private:
  class MultiFileListIterator;

  class MultiFileListIterator {
   public:
    explicit MultiFileListIterator(optional_ptr<const MultiFileList> file_list);

    optional_ptr<const MultiFileList> file_list;
    MultiFileListScanData file_scan_data;
    OpenFileInfo current_file;

   public:
    void Next();

    MultiFileListIterator& operator++() {
      Next();
      return *this;
    }
    bool operator==(const MultiFileListIterator& other) const {
      return file_list == other.file_list &&
             file_scan_data.current_file_idx ==
               other.file_scan_data.current_file_idx;
    }
    const OpenFileInfo& operator*() const { return current_file; }
  };

 public:
  inline MultiFileListIterator begin();  // NOLINT: match stl API
  MultiFileListIterator end() {          // NOLINT: match stl API
    return MultiFileListIterator(nullptr);
  }
};

//! Abstract class for lazily generated list of file paths/globs
//! NOTE: subclasses are responsible for ensuring thread-safety
class MultiFileList {
 public:
  MultiFileList() = default;
  virtual ~MultiFileList() = default;

  //! Get Iterator over the files for pretty for loops
  MultiFileListIterationHelper Files() const {
    return MultiFileListIterationHelper(*this);
  }

  //! Initialize a sequential scan over a file list
  void InitializeScan(MultiFileListScanData& iterator) const {
    iterator.current_file_idx = 0;
  }
  //! Scan the next file into result_file, returns false when out of files
  bool Scan(MultiFileListScanData& iterator, OpenFileInfo& result_file) const;

  //! Returns the first file or an empty string if GetTotalFileCount() == 0
  OpenFileInfo GetFirstFile() const { return GetFile(0); }
  //! Syntactic sugar for GetExpandResult() == FileExpandResult::NO_FILES
  bool IsEmpty() const {
    return GetExpandResult() == FileExpandResult::NO_FILES;
  }

  //! Virtual functions for subclasses
 public:
  virtual irs::TrackedVector<OpenFileInfo> GetAllFiles() const {
    return MultiFileList::GetDisplayFileList();
  }
  virtual irs::TrackedVector<OpenFileInfo> GetSchemaFiles(
    ClientContext& context, idx_t max_files) const;
  virtual FileExpandResult GetExpandResult() const = 0;
  //! Get the total file count - forces all files to be expanded / known so the
  //! exact count can be computed
  virtual idx_t GetTotalFileCount() const = 0;
  //! Get the file count - anything under "min_exact_count" is allowed to be
  //! incomplete (i.e. `NOT_ALL_FILES_KNOWN`) This allows us to get a rough idea
  //! of the file count
  virtual MultiFileCount GetFileCount(idx_t min_exact_count = 0) const {
    return MultiFileCount(GetTotalFileCount());
  }
  virtual irs::TrackedVector<OpenFileInfo> GetDisplayFileList(
    optional_idx max_files = optional_idx()) const;
  //! Expands one more path if fewer than count files are known and no other
  //! thread expands one, returns whether it did
  virtual bool ExpandAhead(idx_t count) const { return false; }
  //! For the owner of a list who reads it once: moves out the files found since
  //! the last call, after expanding a path if there are none, and returns false
  //! when nothing is left
  virtual bool TakeFiles(MultiFileListScanData& taken,
                         irs::TrackedVector<OpenFileInfo>& files);
  virtual double ListedShare() const { return 1; }

 protected:
  //! Whether or not the file at the index is available instantly - or if this
  //! requires additional I/O
  virtual bool FileIsAvailable(idx_t i) const { return true; }
  //! Get the i-th expanded file
  virtual OpenFileInfo GetFile(idx_t i) const = 0;
};

inline MultiFileListIterationHelper::MultiFileListIterator
MultiFileListIterationHelper::begin() {
  return MultiFileListIterator(file_list.IsEmpty() ? nullptr : &file_list);
}

//! MultiFileList that takes a list of files and produces the same list of
//! paths. Useful for quickly wrapping existing vectors of paths in a
//! MultiFileList without changing any code
class SimpleMultiFileList : public MultiFileList {
 public:
  //! Construct a SimpleMultiFileList from a list of already expanded files
  explicit SimpleMultiFileList(irs::TrackedVector<OpenFileInfo> paths);

  //! Main MultiFileList API
  irs::TrackedVector<OpenFileInfo> GetAllFiles() const override {
    return paths;
  }
  FileExpandResult GetExpandResult() const override;
  idx_t GetTotalFileCount() const override { return paths.size(); }

 protected:
  //! Main MultiFileList API
  OpenFileInfo GetFile(idx_t i) const override;

 protected:
  //! The list of input paths
  const irs::TrackedVector<OpenFileInfo> paths;
};

//! Lazily expanded MultiFileList
class LazyMultiFileList : public MultiFileList {
 public:
  explicit LazyMultiFileList(optional_ptr<ClientContext> context_p)
    : context(context_p) {}

  irs::TrackedVector<OpenFileInfo> GetAllFiles() const override;
  FileExpandResult GetExpandResult() const override;
  idx_t GetTotalFileCount() const override;
  MultiFileCount GetFileCount(idx_t min_exact_count = 0) const override;
  bool ExpandAhead(idx_t count) const override;
  bool TakeFiles(MultiFileListScanData& taken,
                 irs::TrackedVector<OpenFileInfo>& files) override;

 protected:
  bool FileIsAvailable(idx_t i) const override;
  OpenFileInfo GetFile(idx_t i) const override;

  //! Grabs the next path and adds the files it expands to: returns false if no
  //! more files to expand
  virtual bool ExpandNextPath(
    irs::TrackedVector<OpenFileInfo>& files) const = 0;
  double ListedShare() const override = 0;

  optional_ptr<ClientContext> context;

 private:
  bool IsExpanded(idx_t count) const;
  void ExpandUntil(idx_t count) const;
  void ExpandPath() const;

  //! Held by the thread that expands a path
  mutable absl::Mutex expansion_lock;
  //! The error of a path that was expanded ahead, for the first reader that
  //! needs it
  mutable std::exception_ptr error;
  mutable absl::Mutex lock;
  //! The expanded files
  mutable irs::TrackedVector<OpenFileInfo> expanded_files;
  mutable double expanded_share = 0;
  //! Whether or not all files have been expanded
  mutable bool all_files_expanded = false;
};

}  // namespace duckdb
