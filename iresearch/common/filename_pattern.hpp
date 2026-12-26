//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/filename_pattern.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/file_system.hpp"
#include "iresearch/common/types/uuid.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

enum class FileNameSegmentType : uint8_t { LITERAL, UUID_V4, UUID_V7, OFFSET };

struct FileNameSegment {
	FileNameSegment() = default;
	explicit FileNameSegment(std::string data);
	explicit FileNameSegment(FileNameSegmentType type);

	FileNameSegmentType type;
	std::string data;

public:
	void Serialize(Serializer &serializer) const;
};

class FilenamePattern {
public:
	FilenamePattern();
	explicit FilenamePattern(std::vector<FileNameSegment> segments);

public:
	void SetFilenamePattern(const std::string &pattern);
	std::string CreateFilename(FileSystem &fs, const std::string &path, const std::string &extension, idx_t offset) const;

	void Serialize(Serializer &serializer) const;

	bool HasUUID() const;

private:
	std::vector<FileNameSegment> segments;
};

} // namespace duckdb
