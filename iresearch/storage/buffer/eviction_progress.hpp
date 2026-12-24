//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/eviction_progress.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/base/optimization.h>

#include <atomic>
#include <cstdint>

namespace duckdb {

class ABSL_CACHELINE_ALIGNED EvictionProgress {
public:
	class Scope {
	public:
		explicit Scope(EvictionProgress &progress_p) : progress(progress_p) {
			progress.state.fetch_add(1, std::memory_order_relaxed);
		}
		~Scope();
		Scope(const Scope &) = delete;
		Scope &operator=(const Scope &) = delete;

		bool reclaimed = false;

	private:
		EvictionProgress &progress;
	};

	uint64_t Generation() const;
	bool Await(uint64_t generation) const;

private:
	static constexpr uint64_t kGeneration = uint64_t(1) << 32;
	std::atomic<uint64_t> state {0};
};

} // namespace duckdb
