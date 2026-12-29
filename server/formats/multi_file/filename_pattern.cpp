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

#include "server/formats/multi_file/filename_pattern.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

FileNameSegment::FileNameSegment(std::string data)
  : type(FileNameSegmentType::LITERAL), data(std::move(data)) {}

FileNameSegment::FileNameSegment(FileNameSegmentType type) : type(type) {}

FilenamePattern::FilenamePattern() {
  segments.emplace_back("data_");
  segments.emplace_back(FileNameSegmentType::OFFSET);
}

FilenamePattern::FilenamePattern(std::vector<FileNameSegment> segments_p)
  : segments(std::move(segments_p)) {}

void FilenamePattern::SetFilenamePattern(const std::string& pattern) {
  struct StringPattern {
    StringPattern(std::string pattern_p, FileNameSegmentType type)
      : pattern(std::move(pattern_p)), type(type) {}

    std::string pattern;
    FileNameSegmentType type;
  };
  std::vector<StringPattern> patterns;
  patterns.emplace_back("{i}", FileNameSegmentType::OFFSET);
  patterns.emplace_back("{uuid}", FileNameSegmentType::UUID_V4);
  patterns.emplace_back("{uuidv4}", FileNameSegmentType::UUID_V4);
  patterns.emplace_back("{uuidv7}", FileNameSegmentType::UUID_V7);

  idx_t current_pos = 0;
  segments.clear();
  for (idx_t i = 0; i < pattern.size(); i++) {
    if (pattern[i] != '{') {
      continue;
    }
    // found a { - check if this is one of the supported pattern
    idx_t remaining_length = pattern.size() - i;
    for (auto& pat : patterns) {
      if (remaining_length < pat.pattern.size()) {
        // cannot match
        continue;
      }
      if (memcmp(pat.pattern.c_str(), pattern.c_str() + i,
                 pat.pattern.size()) != 0) {
        // no match
        continue;
      }
      // found a match!
      if (i > current_pos) {
        // add a literal pattern
        segments.emplace_back(pattern.substr(current_pos, i - current_pos));
      }
      // add the pattern here
      segments.emplace_back(pat.type);

      // advance the search forward
      i += pat.pattern.size() - 1;
      current_pos = i + 1;
      break;
    }
  }
  // add the final pattern (if any)
  if (current_pos < pattern.size()) {
    segments.emplace_back(pattern.substr(current_pos));
  }
  if (segments.size() == 1 &&
      segments[0].type == FileNameSegmentType::LITERAL) {
    // if we have ONLY a literal we add an offset at the end
    segments.emplace_back(FileNameSegmentType::OFFSET);
  }
}

std::string FilenamePattern::CreateFilename(FileSystem& fs,
                                            const std::string& path,
                                            const std::string& extension,
                                            idx_t offset) const {
  const auto name = absl::StrJoin(
    segments, "", [&](std::string* out, const FileNameSegment& segment) {
      switch (segment.type) {
        case FileNameSegmentType::LITERAL:
          out->append(segment.data);
          break;
        case FileNameSegmentType::UUID_V4:
          out->append(UUID::ToString(UUID::GenerateRandomUUID()));
          break;
        case FileNameSegmentType::UUID_V7:
          out->append(UUID::ToString(UUIDv7::GenerateRandomUUID()));
          break;
        case FileNameSegmentType::OFFSET:
          absl::StrAppend(out, offset);
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Unsupported type for Filename Pattern"));
      }
    });
  return fs.JoinPath(path, absl::StrCat(name, ".", extension));
}

bool FilenamePattern::HasUUID() const {
  for (auto& segment : segments) {
    if (segment.type == FileNameSegmentType::UUID_V4 ||
        segment.type == FileNameSegmentType::UUID_V7) {
      return true;
    }
  }
  return false;
}

}  // namespace duckdb
