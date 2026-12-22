#include "iresearch/utils/icu/unit.hpp"

#include "iresearch/utils/error/exception.hpp"
#include <absl/synchronization/mutex.h>
#include <memory>
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"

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
		absl::MutexLock guard(lock);
		auto &loaded = units[&unit];
		if (!loaded) {
			auto data = std::unique_ptr<uint8_t[]>(new uint8_t[unit.size]);
			std::string error;
			if (!decompressor.TryDecompress(BlockCodec::ZSTD, unit.data, unit.compressed_size, data.get(), unit.size,
			                                error)) {
				throw InternalException("Failed to decompress the text data");
			}
			loaded = std::move(data);
		}
		return {loaded.get(), unit.size};
	}

private:
	absl::Mutex lock;
	BlockDecompressor decompressor;
	irs::containers::NodeHashMap<const TextUnit *, std::unique_ptr<uint8_t[]>> units;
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
		throw InternalException("Text data is corrupt");
	}
}

} // namespace text
} // namespace duckdb
