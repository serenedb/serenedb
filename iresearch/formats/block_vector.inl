template <template <class> class SIMD8, template <class> class SIMD8X64>
struct BlockVector {
	using Bytes = SIMD8<uint8_t>;
	static constexpr int CHUNKS = static_cast<int>(64 / sizeof(Bytes));

	BlockVector() : chunks {} {
	}

	explicit BlockVector(const char *block) : BlockVector(block, std::make_integer_sequence<int, CHUNKS>()) {
	}

	void Merge(const BlockVector &other) {
		for (int i = 0; i < CHUNKS; i++) {
			chunks[i] = chunks[i] | other.chunks[i];
		}
	}

	void MergeEqual(const BlockVector &block, char byte) {
		static_assert(!std::is_same_v<decltype(block.chunks[0] == block.chunks[0]), uint64_t>);
		const Bytes pattern = Bytes::splat(static_cast<uint8_t>(byte));
		for (int i = 0; i < CHUNKS; i++) {
			chunks[i] = chunks[i] | Bytes(block.chunks[i] == pattern);
		}
	}

	bool Any() const {
		return Reduce().any_bits_set_anywhere();
	}

	uint64_t Equal(char byte) const {
		const Bytes pattern = Bytes::splat(static_cast<uint8_t>(byte));
		return Bits([&](const Bytes &chunk) { return chunk == pattern; });
	}

	template <class... BYTES>
	uint64_t EqualAny(BYTES... bytes) const {
		return Bits([&](const Bytes &chunk) { return Hits(chunk, bytes...); });
	}

	template <class... BYTES>
	bool ContainsAny(BYTES... bytes) const {
		auto hits = Hits(chunks[0], bytes...);
		for (int i = 1; i < CHUNKS; i++) {
			hits = hits | Hits(chunks[i], bytes...);
		}
		if constexpr (std::is_same_v<decltype(hits), uint64_t>) {
			return hits != 0;
		} else {
			return hits.any();
		}
	}

	uint64_t NonAscii() const {
		const Bytes high = Bytes::splat(0x80);
		return Bits([&](const Bytes &chunk) { return chunk >= high; });
	}

	bool HasNonAscii() const {
		return !Reduce().is_ascii();
	}

	uint64_t Lookup(const uint8_t *low_nibbles, const uint8_t *high_nibbles) const {
		const Bytes low = Bytes::repeat_16(low_nibbles);
		const Bytes high = Bytes::repeat_16(high_nibbles);
		const Bytes nibble = Bytes::splat(0x0F);
		return ~Bits([&](const Bytes &chunk) {
			return ((chunk & nibble).lookup_16(low) & chunk.template shr<4>().lookup_16(high)) == Bytes(Bytes::zero());
		});
	}

	Bytes chunks[CHUNKS];

private:
	template <int... I>
	BlockVector(const char *block, std::integer_sequence<int, I...>)
	    : chunks {Bytes(Bytes::load(reinterpret_cast<const uint8_t *>(block) + I * sizeof(Bytes)))...} {
	}

	Bytes Reduce() const {
		Bytes all = chunks[0];
		for (int i = 1; i < CHUNKS; i++) {
			all = all | chunks[i];
		}
		return all;
	}

	template <class... BYTES>
	static auto Hits(const Bytes &chunk, BYTES... bytes) {
		return ((chunk == Bytes(Bytes::splat(static_cast<uint8_t>(bytes)))) | ...);
	}

	template <class F, int... I>
	uint64_t Bits(F &&bits, std::integer_sequence<int, I...>) const {
		if constexpr (CHUNKS == 2) {
			return static_cast<uint32_t>(bits(chunks[0]).to_bitmask()) |
			       (static_cast<uint64_t>(static_cast<uint32_t>(bits(chunks[1]).to_bitmask())) << 32);
		} else {
			return SIMD8X64<bool>(bits(chunks[I])...).to_bitmask();
		}
	}

	template <class F>
	uint64_t Bits(F &&bits) const {
		if constexpr (std::is_same_v<decltype(bits(chunks[0])), uint64_t>) {
			static_assert(CHUNKS == 1);
			return bits(chunks[0]);
		} else {
			return Bits(bits, std::make_integer_sequence<int, CHUNKS>());
		}
	}
};
