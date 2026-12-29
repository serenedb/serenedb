////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2024-2026 Teague Sterling
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb-markdown/LICENSE
///
/// Copyright holder is Teague Sterling
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "server/formats/file_readers.hpp"
#include "server/formats/markdown/reader.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/rows/input.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// File Path Resolution
//===--------------------------------------------------------------------===//

namespace {

std::optional<bool> ListedDirectory(const OpenFileInfo& file) {
  return file.extended_info ? file.extended_info->directory : std::nullopt;
}

template<auto Probe>
std::optional<bool> ExistsIfSupported(FileSystem& fs, const std::string& path) {
  irs::pg::SqlErrorData error;
  const auto status = (fs.*Probe)(path, nullptr, &error);
  if (!error.errcode) {
    return status == FileExistence::EXISTS;
  }
  if (error.errcode == ERRCODE_FEATURE_NOT_SUPPORTED) {
    return std::nullopt;
  }
  irs::ThrowSqlError(std::move(error));
}

}  // namespace

std::vector<OpenFileInfo> MarkdownReader::GetFiles(ClientContext& context,
                                                   const Value& path_value,
                                                   bool ignore_errors) {
  auto& fs = FileSystem::GetFileSystem(context);
  std::vector<OpenFileInfo> result;

  // Helper lambda to handle individual file paths
  auto addDirectory = [&](const std::string& directory) {
    auto files = GetGlobFiles(context, fs.JoinPath(directory, "*.md"));
    auto markdown_files =
      GetGlobFiles(context, fs.JoinPath(directory, "*.markdown"));
    files.insert(files.end(), markdown_files.begin(), markdown_files.end());
    absl::c_sort(files);
    result.insert(result.end(), files.begin(), files.end());
  };
  auto processPath = [&](const std::string& markdown_path) {
    // First: attempt to use the path as a glob
    auto glob_files = GetGlobFiles(context, markdown_path);
    if (!glob_files.empty()) {
      result.insert(result.end(), glob_files.begin(), glob_files.end());
      return;
    }

    // Second: check if we're dealing with just a single file that exists
    if (fs.FileExists(markdown_path)) {
      OpenFileInfo file(markdown_path);
      file.extended_info = std::make_shared<ExtendedOpenFileInfo>();
      file.extended_info->directory = false;
      result.push_back(std::move(file));
      return;
    }

    // Third: if it looks like a directory, try to glob out all of the markdown
    // children
    if (absl::EndsWith(markdown_path, "/")) {
      addDirectory(markdown_path);
      return;
    }

    // Fourth: check if it's a directory (without trailing slash)
    if (ExistsIfSupported<&FileSystem::TryDirectoryExists>(fs, markdown_path)
          .value_or(false)) {
      addDirectory(markdown_path);
      return;
    }

    if (ignore_errors) {
      context.WarnUser(
        absl::StrCat("Skipped ", markdown_path, ", it does not exist"));
      return;
    } else if (markdown_path.find("://") != std::string::npos &&
               markdown_path.find("file://") != 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Remote file does not exist or is not accessible: ",
                markdown_path));
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("File or directory does not exist: ", markdown_path));
    }
  };

  for (auto& file : MultiFileReader::CreateDefault("read_markdown")
                      ->ParseFileList(path_value)) {
    if (file.extended_info) {
      result.push_back(std::move(file));
    } else {
      processPath(file.path);
    }
  }

  std::vector<OpenFileInfo> markdown_files;

  for (auto& file : result) {
    file.file_index = optional_idx();
    // Check if the file names a markdown file (tolerating VFS decoration)
    if (!HasExtension(file.path, kMarkdownExtensions) &&
        file.path != "/dev/stdin") {
      if (!ignore_errors) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("File is not a markdown file: ", file.path));
      }
      context.WarnUser(
        absl::StrCat("Skipped ", file.path, ", it is not a markdown file"));
      continue;
    }
    if (ListedDirectory(file) ||
        ExistsIfSupported<&FileSystem::TryFileExists>(fs, file.path)
          .value_or(true)) {
      markdown_files.push_back(std::move(file));
    } else if (!ignore_errors) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("File does not exist: ", file.path));
    } else {
      context.WarnUser(
        absl::StrCat("Skipped ", file.path, ", it does not exist"));
    }
  }
  return markdown_files;
}

//===--------------------------------------------------------------------===//
// Glob File Handling
//===--------------------------------------------------------------------===//

std::vector<OpenFileInfo> MarkdownReader::GetGlobFiles(
  ClientContext& context, const std::string& pattern) {
  auto& fs = FileSystem::GetFileSystem(context);
  std::vector<OpenFileInfo> result;

  // Don't bother if we can't identify a glob pattern
  try {
    if (!fs.HasGlob(pattern)) {
      return result;
    }
  } catch (const irs::FeatureNotSupported&) {
    return result;
  }

  // Given a glob path, add any file results (ignoring directories)
  bool supports_directory_exists = true;
  try {
    for (auto& file : fs.Glob(pattern)) {
      auto directory = ListedDirectory(file);
      if (!directory && supports_directory_exists) {
        directory =
          ExistsIfSupported<&FileSystem::TryDirectoryExists>(fs, file.path);
        supports_directory_exists = static_cast<bool>(directory);
      }
      if (!directory.value_or(false)) {
        result.push_back(std::move(file));
      }
    }
  } catch (const irs::FeatureNotSupported&) {
    // No glob support
  }
  absl::c_sort(result);
  return result;
}

//===--------------------------------------------------------------------===//
// File Reading
//===--------------------------------------------------------------------===//

MarkdownReader::MarkdownText MarkdownReader::ReadMarkdownFile(
  ClientContext& context, const OpenFileInfo& file,
  const MarkdownReadOptions& options) {
  auto& fs = FileSystem::GetFileSystem(context);

  FileOpenFlags flags =
    FileFlags::FILE_FLAGS_READ | FileCompressionType::AUTO_DETECT;
  flags.SetCachingMode(CachingMode::CACHE_REMOTE_ONLY);
  auto file_handle = fs.OpenFile(file, flags);
  auto source = ReadWholeFile(context, *file_handle, file.path);
  const idx_t size = source->End().GetIndex();
  source->Want(0, size);
  source->ReadInPlace(0, size);
  auto memory = source->Memory();
  const std::string_view content(memory.data, size);
  if (!Value::StringIsValid(content.data(), content.size())) {
    irs::utf8_utils::ThrowInvalid(content, "markdown file");
  }

  // Normalize content if requested
  if (options.normalize_content &&
      content.find('\r') != std::string_view::npos) {
    auto normalized = std::make_shared<HeldRowBuffer<std::string>>(
      markdown_utils::NormalizeMarkdown(content));
    const std::string_view text = normalized->held;
    return {std::move(normalized), text};
  }

  return {std::move(memory.buffer), content};
}

//===--------------------------------------------------------------------===//
// Section Processing
//===--------------------------------------------------------------------===//

std::vector<markdown_utils::MarkdownSection> MarkdownReader::ProcessSections(
  std::string_view content, const MarkdownReadOptions& options,
  bool include_content) {
  // Calculate effective max_level based on max_depth
  // max_depth is relative to min_level (depth 1 = only min_level headings)
  int32_t effective_max_level =
    std::min(options.max_level, options.min_level + options.max_depth - 1);

  return markdown_utils::ParseSections(
    content, options.min_level, effective_max_level, include_content,
    options.content_mode, options.max_content_length);
}

}  // namespace duckdb
