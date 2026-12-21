//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/sequence_catalog_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/standard_entry.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/alter_sequence_info.hpp"
#include <optional>
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {
class SequenceCatalogEntry;

struct SequenceValue {
	SequenceCatalogEntry *entry;
	uint64_t usage_count;
	int64_t counter;
	std::optional<int64_t> last_value;
};

struct SequenceSessionValue {
	int64_t next = 0;
	idx_t remaining = 0;
	int64_t increment = 0;
	uint64_t usage_count = 0;
	int64_t counter = 0;
	std::optional<int64_t> block_last;
	std::optional<int64_t> last;
};

struct SequenceSession {
	static SequenceSession &Get(ClientContext &context);

	absl::Mutex lock;
	irs::containers::NodeHashMap<idx_t, SequenceSessionValue> values;
	optional_idx last_used;
};

struct SequenceRuns {
	int64_t first[2];
	idx_t count[2];
	idx_t size = 0;
};

struct SequenceData {
	explicit SequenceData(const CreateSequenceInfo &info);

	int64_t Successor(int64_t value) const;

	//! The amount of times the sequence has been used
	uint64_t usage_count;
	//! The sequence counter
	int64_t counter;
	//! The most recently returned value
	std::optional<int64_t> last_value;
	//! The increment value
	int64_t increment;
	//! The start_value of the sequence
	int64_t start_value;
	//! The minimum value of the sequence
	int64_t min_value;
	//! The maximum value of the sequence
	int64_t max_value;
	//! Whether or not the sequence cycles
	bool cycle;
	uint64_t cache;
};

struct SequenceState {
	explicit SequenceState(const SequenceData &data);

	mutable absl::Mutex lock;
	absl::Mutex log_lock;
	SequenceData data;
	uint64_t reserved_usage_count;
	int64_t reserved_counter;
	std::optional<int64_t> reserved_last_value;
	idx_t generation = 0;
};

//! A sequence catalog entry
class SequenceCatalogEntry : public StandardEntry {
public:
	static constexpr const CatalogType Type = CatalogType::SEQUENCE_ENTRY;
	static constexpr const char *Name = "sequence";

public:
	//! Create a real TableCatalogEntry and initialize storage for it
	SequenceCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateSequenceInfo &info);
	~SequenceCatalogEntry() override;

public:
	std::unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;
	std::unique_ptr<CreateInfo> GetInfo() const override;
	std::unique_ptr<CatalogEntry> AlterEntry(ClientContext &context, AlterInfo &info) override;
	void SetAsRoot(optional_ptr<CatalogTransaction> transaction, optional_ptr<CatalogEntry> previous) override;
	void Rollback(CatalogEntry &prev_entry) override;

	SequenceData GetData() const;
	int64_t CurrentValue(SequenceSession &session);
	int64_t NextValue(SequenceSession &session);
	void NextValues(SequenceSession &session, idx_t count, SequenceRuns &runs);
	int64_t SetValue(SequenceSession &session, int64_t value, bool is_called);
	int64_t SetValue(int64_t value, bool is_called);
	void ReplayValue(uint64_t usage_count, int64_t counter, std::optional<int64_t> last_value);

	std::string ToSQL() const override;

	optional_idx owner_column;

private:
	bool Committed() const;
	bool LogsValues() const;
	idx_t Block() const;
	void ThrowIfSuperseded() const;
	SequenceData Restarted(RestartSequenceInfo &info) const;
	void Fetch(SequenceSessionValue &cached, idx_t needed);
	void FetchLocked(SequenceSessionValue &cached, idx_t needed);
	void Cover(uint64_t usage_count);
	void RaiseReserved(uint64_t usage_count, int64_t counter, std::optional<int64_t> last_value);
	void AppendReservation(const SequenceData &target);

private:
	std::shared_ptr<SequenceState> state;
	idx_t generation = 0;
	std::shared_ptr<SequenceState> replaced;
	idx_t replaced_generation = 0;
};
} // namespace duckdb
