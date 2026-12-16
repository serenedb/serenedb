#include "iresearch/icu/text/text_unit.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/unique_ptr.hpp"
#include "iresearch/common/unordered_map.hpp"
#include "iresearch/formats/block_codecs.hpp"

namespace duckdb {
namespace text {

namespace {

class UnitCache {
public:
	static UnitCache &Get() {
		static UnitCache cache;
		return cache;
	}

	LoadedUnit Load(const TextUnit &unit) {
		lock_guard<mutex> guard(lock);
		auto &loaded = units[&unit];
		if (!loaded) {
			auto data = unique_ptr<uint8_t[]>(new uint8_t[unit.size]);
			string error;
			if (!decompressor.TryDecompress(BlockCodec::ZSTD, unit.data, unit.compressed_size, data.get(), unit.size,
			                                error)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Failed to decompress the text data"));
			}
			loaded = std::move(data);
		}
		return {loaded.get(), unit.size};
	}

private:
	mutex lock;
	BlockDecompressor decompressor;
	unordered_map<const TextUnit *, unique_ptr<uint8_t[]>> units;
};

} // namespace

LoadedUnit LoadUnit(const TextUnit &unit) {
	return UnitCache::Get().Load(unit);
}

TextUnitReader::TextUnitReader(LoadedUnit unit, uint32_t array_count)
    : counts(reinterpret_cast<const uint32_t *>(unit.data)), position(unit.data), end(unit.data + unit.size), array(0) {
	auto header = array_count * sizeof(uint32_t);
	header += (8 - header % 8) % 8;
	position += header;
	Check();
}

void TextUnitReader::Check() const {
	if (position > end) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Text data is corrupt"));
	}
}

} // namespace text
} // namespace duckdb
