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

#include "iresearch/common/column_index.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/file_glob_options.hpp"
#include "iresearch/common/extra_operator_info.hpp"
#include "iresearch/common/multi_file/multi_file_options.hpp"
#include "iresearch/common/open_file_info.hpp"

namespace duckdb {

class MultiFileList;
class NodeStatistics;
class LogicalGet;
class TableFilterSet;
struct MultiFileDynamicPushdownInfo;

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
    idx_t count, FileExpansionType type = FileExpansionType::ALL_FILES_EXPANDED)
    : count(count), type(type) {}

  idx_t count;
  FileExpansionType type;
};

class MultiFileListIterationHelper {
 public:
  explicit MultiFileListIterationHelper(const MultiFileList& collection);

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

    MultiFileListIterator& operator++();
    bool operator==(const MultiFileListIterator& other) const;
    const OpenFileInfo& operator*() const;
  };

 public:
  MultiFileListIterator begin();  // NOLINT: match stl API
  MultiFileListIterator end();    // NOLINT: match stl API
};

struct MultiFilePushdownInfo {
  MultiFilePushdownInfo(TableIndex table_index,
                        const std::vector<Identifier>& column_names,
                        const std::vector<ColumnIndex>& column_indexes,
                        ExtraOperatorInfo& extra_info);

  TableIndex table_index;
  const std::vector<Identifier>& column_names;
  std::vector<column_t> column_ids;
  std::vector<ColumnIndex> column_indexes;
  ExtraOperatorInfo& extra_info;
};

//! Abstract class for lazily generated list of file paths/globs
//! NOTE: subclasses are responsible for ensuring thread-safety
class MultiFileList {
 public:
  MultiFileList();
  virtual ~MultiFileList();

  //! Get Iterator over the files for pretty for loops
  MultiFileListIterationHelper Files() const;

  //! Initialize a sequential scan over a file list
  void InitializeScan(MultiFileListScanData& iterator) const;
  //! Scan the next file into result_file, returns false when out of files
  bool Scan(MultiFileListScanData& iterator, OpenFileInfo& result_file) const;

  //! Returns the first file or an empty string if GetTotalFileCount() == 0
  OpenFileInfo GetFirstFile() const;
  //! Syntactic sugar for GetExpandResult() == FileExpandResult::NO_FILES
  bool IsEmpty() const;

  //! Virtual functions for subclasses
 public:
  virtual std::unique_ptr<MultiFileList> ComplexFilterPushdown(
    ClientContext& context, const MultiFileOptions& options,
    MultiFilePushdownInfo& info,
    std::vector<std::unique_ptr<Expression>>& filters) const;
  virtual std::unique_ptr<MultiFileList> DynamicFilterPushdown(
    MultiFileDynamicPushdownInfo& dynamic_pushdown_info) const;

  virtual std::vector<OpenFileInfo> GetAllFiles() const;
  virtual std::vector<OpenFileInfo> GetSchemaFiles(ClientContext& context,
                                                   idx_t max_files) const;
  virtual FileExpandResult GetExpandResult() const = 0;
  //! Get the total file count - forces all files to be expanded / known so the
  //! exact count can be computed
  virtual idx_t GetTotalFileCount() const = 0;
  //! Get the file count - anything under "min_exact_count" is allowed to be
  //! incomplete (i.e. `NOT_ALL_FILES_KNOWN`) This allows us to get a rough idea
  //! of the file count
  virtual MultiFileCount GetFileCount(idx_t min_exact_count = 0) const;
  virtual std::vector<OpenFileInfo> GetDisplayFileList(
    optional_idx max_files = optional_idx()) const;

  virtual std::unique_ptr<NodeStatistics> GetCardinality(
    ClientContext& context) const;

 protected:
  //! Whether or not the file at the index is available instantly - or if this
  //! requires additional I/O
  virtual bool FileIsAvailable(idx_t i) const;
  //! Get the i-th expanded file
  virtual OpenFileInfo GetFile(idx_t i) const = 0;

 public:
  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }
};

//! MultiFileList that takes a list of files and produces the same list of
//! paths. Useful for quickly wrapping existing vectors of paths in a
//! MultiFileList without changing any code
class SimpleMultiFileList : public MultiFileList {
 public:
  //! Construct a SimpleMultiFileList from a list of already expanded files
  explicit SimpleMultiFileList(std::vector<OpenFileInfo> paths);

  //! Main MultiFileList API
  std::vector<OpenFileInfo> GetAllFiles() const override;
  FileExpandResult GetExpandResult() const override;
  idx_t GetTotalFileCount() const override;

 protected:
  //! Main MultiFileList API
  OpenFileInfo GetFile(idx_t i) const override;

 protected:
  //! The list of input paths
  const std::vector<OpenFileInfo> paths;
};

//! Lazily expanded MultiFileList
class LazyMultiFileList : public MultiFileList {
 public:
  explicit LazyMultiFileList(optional_ptr<ClientContext> context);

  std::vector<OpenFileInfo> GetAllFiles() const override;
  FileExpandResult GetExpandResult() const override;
  idx_t GetTotalFileCount() const override;
  MultiFileCount GetFileCount(idx_t min_exact_count = 0) const override;

 protected:
  bool FileIsAvailable(idx_t i) const override;
  OpenFileInfo GetFile(idx_t i) const override;

  //! Grabs the next path and expands it into Expanded paths: returns false if
  //! no more files to expand
  virtual bool ExpandNextPath() const = 0;

 private:
  bool ExpandNextPathInternal() const;

 protected:
  mutable absl::Mutex lock;
  //! The expanded files
  mutable std::vector<OpenFileInfo> expanded_files;
  //! Whether or not all files have been expanded
  mutable bool all_files_expanded = false;
  optional_ptr<ClientContext> context;
};

//! MultiFileList that takes a list of globs and resolves all of the globs
//! lazily into files
class GlobMultiFileList : public LazyMultiFileList {
 public:
  GlobMultiFileList(ClientContext& context, std::vector<std::string> globs,
                    FileGlobInput input);
  //! Entries that carry explicit open options (i.e. an ExtendedOpenFileInfo)
  //! are emitted as-is instead of being glob-expanded - they refer to a file
  //! the caller already knows the exact identity of
  GlobMultiFileList(ClientContext& context, std::vector<OpenFileInfo> globs,
                    FileGlobInput input);

  std::vector<OpenFileInfo> GetDisplayFileList(
    optional_idx max_files = optional_idx()) const override;

 protected:
  bool ExpandNextPath() const override;

 protected:
  //! The ClientContext for globbing
  ClientContext& context;
  //! The list of globs to expand
  const std::vector<OpenFileInfo> globs;
  //! Glob input
  const FileGlobInput glob_input;
  //! The current glob to expand
  mutable idx_t current_glob;
  //! File lists for the underlying globs
  mutable std::vector<std::unique_ptr<MultiFileList>> file_lists;
  //! Current scan state
  mutable MultiFileListScanData scan_state;
};

}  // namespace duckdb
