#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/file_name_extensions.hpp"
#include "iresearch/common/path.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/exception/binder_exception.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

namespace duckdb {

const FileCompressionType FileCompressionType::AUTO_DETECT = FileCompressionType("auto_detect");
const FileCompressionType FileCompressionType::UNCOMPRESSED = FileCompressionType("uncompressed");
const FileCompressionType FileCompressionType::GZIP = FileCompressionType("gzip");
const FileCompressionType FileCompressionType::ZSTD = FileCompressionType("zstd");

// note: the constructors and predicates below use string literals instead of the constants above, as they can run
// during static initialization of globals in other translation units (e.g. FileFlags), before the constants are
// initialized
FileCompressionType::FileCompressionType() : compression("uncompressed") {
}

FileCompressionType::FileCompressionType(std::string compression_p) : compression(std::move(compression_p)) {
	compression = absl::AsciiStrToLower(compression);
	if (compression == "infer" || compression == "auto") {
		compression = "auto_detect";
	} else if (compression == "none" || compression == "null" || compression.empty()) {
		compression = "uncompressed";
	}
}

FileCompressionType FileCompressionType::ParseReadOption(std::string value, std::string_view key) {
	FileCompressionType type(std::move(value));
	if (type.IsCompressed() && type != GZIP && type != ZSTD) {
		throw InvalidInputException("Unknown %s '%s'. Expected auto, none, gzip or zstd", std::string(key), type.ToString());
	}
	return type;
}

void FileCompressionType::SetReadOption(const FileCompressionType &value, bool &specified) {
	if (specified && *this != value) {
		throw InvalidInputException("compression and file_compression must specify the same codec");
	}
	*this = value;
	specified = true;
}

bool FileCompressionType::operator==(const FileCompressionType &other) const {
	return compression == other.compression;
}

bool FileCompressionType::operator!=(const FileCompressionType &other) const {
	return compression != other.compression;
}

bool FileCompressionType::IsCompressed() const {
	return !IsUncompressed() && !IsAutoDetect();
}

bool FileCompressionType::IsUncompressed() const {
	return compression == "uncompressed";
}

bool FileCompressionType::IsAutoDetect() const {
	return compression == "auto_detect";
}

const std::string &FileCompressionType::ToString() const {
	return compression;
}

std::string CompressionExtensionFromType(const FileCompressionType &type) {
	if (type == FileCompressionType::GZIP) {
		return ".gz";
	}
	if (type == FileCompressionType::ZSTD) {
		return ".zst";
	}
	throw NotImplementedException("Compression Extension of file compression type is not implemented");
}

std::string_view FilePathWithoutQuery(std::string_view path) {
	if (path.starts_with("http://") || path.starts_with("https://") || path.starts_with("hf://") ||
	    path.starts_with("file:/") || path.starts_with("git://")) {
		return path.substr(0, path.find_first_of("?#"));
	}
	return path;
}

std::string_view FileNameForRead(std::string_view path, QueryContext context) {
	if (context.Valid() && path.contains('?') && (path.starts_with("s3://") || path.starts_with("gs://") ||
	    path.starts_with("gcs://") || path.starts_with("r2://"))) {
		bool parameters = false;
		bool compatibility = false;
		auto client = context.GetClientContext();
		client->TryGetCurrentSetting("s3_enable_deprecated_url_parameters", parameters);
		client->TryGetCurrentSetting("s3_url_compatibility_mode", compatibility);
		if (parameters && !compatibility) {
			return path.substr(0, path.find('?'));
		}
	}
	return path;
}

FileNameExtensions ParseFileNameExtensions(std::string_view path) {
	path = FilePathWithoutQuery(path);
	auto authority = path.find("://");
	if (authority != std::string::npos && (Path::IsRemote(path) || path.starts_with("file://")) &&
	    path.find('/', authority + 3) == std::string::npos) {
		return {};
	}
	auto name = path.substr(path.find_last_of("/\\") + 1);
	auto dot = name.rfind('.');
	if (dot == std::string::npos) {
		return {};
	}
	auto extension = absl::AsciiStrToLower(name.substr(dot + 1));
	if (extension != "gz" && extension != "zst") {
		return {std::move(extension), FileCompressionType::UNCOMPRESSED};
	}
	auto compression = extension == "gz" ? FileCompressionType::GZIP : FileCompressionType::ZSTD;
	name = name.substr(0, dot);
	dot = name.rfind('.');
	return {dot == std::string::npos ? std::string() : absl::AsciiStrToLower(name.substr(dot + 1)), std::move(compression)};
}

std::string_view FilePathWithoutCompression(std::string_view path) {
	path = FilePathWithoutQuery(path);
	return ParseFileNameExtensions(path).compression.IsCompressed() ? path.substr(0, path.rfind('.')) : path;
}

FileCompressionType DetectFileCompression(std::string_view prefix, bool at_eof) {
	constexpr std::string_view gzip = "\x1f\x8b";
	constexpr std::string_view zstd = "\x28\xb5\x2f\xfd";
	constexpr std::string_view skippable_tail = "\x2a\x4d\x18";
	const bool skippable = !prefix.empty() && (static_cast<uint8_t>(prefix[0]) & 0xf0) == 0x50;
	if (prefix.starts_with(gzip)) {
		return FileCompressionType::GZIP;
	}
	if (prefix.starts_with(zstd) || (skippable && prefix.substr(1).starts_with(skippable_tail))) {
		return FileCompressionType::ZSTD;
	}
	if (!at_eof && (gzip.starts_with(prefix) || zstd.starts_with(prefix) ||
	                (skippable && skippable_tail.starts_with(prefix.substr(1))))) {
		return FileCompressionType::AUTO_DETECT;
	}
	return FileCompressionType::UNCOMPRESSED;
}

bool IsFileCompressed(std::string path, const FileCompressionType &type) {
	return type.IsCompressed() && ParseFileNameExtensions(path).compression == type;
}

void AppendCompressionExtension(std::string &extension, const FileCompressionType &type) {
	if ((type == FileCompressionType::GZIP || type == FileCompressionType::ZSTD) &&
	    !IsFileCompressed(extension, type)) {
		extension += CompressionExtensionFromType(type);
	}
}

} // namespace duckdb
