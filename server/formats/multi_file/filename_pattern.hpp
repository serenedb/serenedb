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

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/uuid.hpp"

namespace duckdb {

class Serializer;

enum class FileNameSegmentType : uint8_t {
  LITERAL,
  UUID_V4,
  UUID_V7,
  OFFSET,
};

struct FileNameSegment {
  FileNameSegment() = default;
  explicit FileNameSegment(std::string data)
    : type(FileNameSegmentType::LITERAL), data(std::move(data)) {}
  explicit FileNameSegment(FileNameSegmentType type) : type(type) {}

  FileNameSegmentType type;
  std::string data;

 public:
  void Serialize(Serializer& serializer) const;
};

class FilenamePattern {
 public:
  FilenamePattern();
  explicit FilenamePattern(std::vector<FileNameSegment> segments_p)
    : segments(std::move(segments_p)) {}

 public:
  void SetFilenamePattern(const std::string& pattern);
  std::string CreateFilename(FileSystem& fs, const std::string& path,
                             const std::string& extension, idx_t offset) const;

  void Serialize(Serializer& serializer) const;

  bool HasUUID() const;

 private:
  std::vector<FileNameSegment> segments;
};

}  // namespace duckdb
