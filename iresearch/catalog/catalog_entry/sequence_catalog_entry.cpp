#include "iresearch/catalog/catalog_entry/sequence_catalog_entry.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_data.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include "iresearch/utils/down_cast.hpp"
#include <mutex>

namespace duckdb {

constexpr const char *SequenceCatalogEntry::Name;

SequenceSession &SequenceSession::Get(ClientContext &context) {
	return *ClientData::Get(context).sequence_session;
}

SequenceData::SequenceData(const CreateSequenceInfo &info)
    : usage_count(info.usage_count), counter(info.start_value), last_value(info.last_value), increment(info.increment),
      start_value(info.recorded_start.value_or(info.start_value)), min_value(info.min_value), max_value(info.max_value),
      cycle(info.cycle), cache(info.cache) {
}

int64_t SequenceData::Successor(int64_t value) const {
	int64_t next;
	if (!TryAddOperator::Operation(value, increment, next)) {
		return (increment > 0) == cycle ? min_value : max_value;
	}
	if (cycle && next > max_value) {
		return min_value;
	}
	if (cycle && next < min_value) {
		return max_value;
	}
	return next;
}

SequenceState::SequenceState(const SequenceData &data_p)
    : data(data_p), reserved_usage_count(data.usage_count), reserved_counter(data.counter),
      reserved_last_value(data.last_value) {
}

SequenceCatalogEntry::SequenceCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateSequenceInfo &info)
    : StandardEntry(CatalogType::SEQUENCE_ENTRY, schema, catalog, info.GetSequenceName(), info.oid),
      state(std::make_shared<SequenceState>(SequenceData(info))) {
	this->temporary = info.temporary;
	this->dependencies = info.dependencies;
	this->comment = info.comment;
	this->tags = info.tags;
	this->permissions = info.permissions;
	this->owner_column = info.owner_column;
}

SequenceCatalogEntry::~SequenceCatalogEntry() {
	if (replaced) {
		absl::MutexLock seqlock(replaced->lock);
		replaced->generation = replaced_generation;
	}
}

std::unique_ptr<CatalogEntry> SequenceCatalogEntry::Copy(ClientContext &context) const {
	auto info_copy = GetInfo();
	auto &cast_info = info_copy->Cast<CreateSequenceInfo>();

	auto result = std::make_unique<SequenceCatalogEntry>(catalog, ParentSchema(context), cast_info);
	result->state = state;
	result->generation = generation;
	return std::move(result);
}

std::unique_ptr<CatalogEntry> SequenceCatalogEntry::AlterEntry(ClientContext &context, AlterInfo &info) {
	if (info.type == AlterType::CHANGE_OWNERSHIP) {
		return Copy(context);
	}
	const bool restart = info.type == AlterType::ALTER_SEQUENCE &&
	                     info.Cast<AlterSequenceInfo>().alter_sequence_type == AlterSequenceType::RESTART_SEQUENCE;
	if (!restart && !info.GetNewName() && !info.GetNewSchema()) {
		return CatalogEntry::AlterEntry(context, info);
	}
	auto result = irs::utils::downCast<SequenceCatalogEntry>(
	    restart ? Copy(context) : CatalogEntry::AlterEntry(context, info));
	{
		absl::MutexLock writer(state->log_lock);
		absl::MutexLock seqlock(state->lock);
		ThrowIfSuperseded();
		if (restart) {
			result->state = std::make_shared<SequenceState>(Restarted(info.Cast<RestartSequenceInfo>()));
			result->generation = 0;
		} else {
			result->generation = state->generation + 1;
		}
		result->replaced = state;
		result->replaced_generation = state->generation;
		state->generation++;
	}
	if (restart) {
		auto &session = SequenceSession::Get(context);
		absl::MutexLock guard(session.lock);
		auto cached = session.values.find(oid);
		if (cached != session.values.end()) {
			cached->second.remaining = 0;
		}
	}
	return std::move(result);
}

void SequenceCatalogEntry::SetAsRoot(optional_ptr<CatalogTransaction> transaction,
                                     optional_ptr<CatalogEntry> previous) {
	replaced.reset();
	absl::MutexLock seqlock(state->lock);
	state->generation = generation;
}

void SequenceCatalogEntry::Rollback(CatalogEntry &prev_entry) {
	if (prev_entry.type != CatalogType::SEQUENCE_ENTRY) {
		return;
	}
	auto &previous = prev_entry.Cast<SequenceCatalogEntry>();
	absl::MutexLock seqlock(previous.state->lock);
	previous.state->generation = previous.generation;
}

SequenceData SequenceCatalogEntry::Restarted(RestartSequenceInfo &info) const {
	auto result = state->data;
	const auto counter = info.restart_with.value_or(result.start_value);
	if (counter < result.min_value) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("RESTART value (", counter, ") cannot be less than MINVALUE (", result.min_value, ")"));
	}
	if (counter > result.max_value) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		    ERR_MSG("RESTART value (", counter, ") cannot be greater than MAXVALUE (", result.max_value, ")"));
	}
	if (info.bind_mode != AlterBindMode::SKIP_BINDING) {
		info.usage_count = MaxValue<uint64_t>(result.usage_count + Block(), state->reserved_usage_count) + 1;
	}
	result.usage_count = info.usage_count;
	result.counter = counter;
	result.last_value.reset();
	return result;
}

void SequenceCatalogEntry::ThrowIfSuperseded() const {
	if (generation != state->generation) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
		                ERR_MSG("Transaction conflict: sequence ", SQLQuotedIdentifier::ToString(name),
		                        " was altered by another transaction"));
	}
}

SequenceData SequenceCatalogEntry::GetData() const {
	absl::MutexLock seqlock(state->lock);
	return state->data;
}

bool SequenceCatalogEntry::Committed() const {
	return timestamp < TRANSACTION_ID_START;
}

bool SequenceCatalogEntry::LogsValues() const {
	return !temporary && Committed() && catalog.LogsSequences();
}

static SequenceData LogAhead(SequenceData data, idx_t steps) {
	if (!data.cycle) {
		int64_t span;
		int64_t last;
		int64_t next;
		if (steps > 0 && steps <= idx_t(NumericLimits<int64_t>::Maximum()) && data.counter >= data.min_value &&
		    data.counter <= data.max_value &&
		    TryMultiplyOperator::Operation(data.increment, int64_t(steps - 1), span) &&
		    TryAddOperator::Operation(data.counter, span, last) && last >= data.min_value && last <= data.max_value &&
		    TryAddOperator::Operation(last, data.increment, next)) {
			data.counter = next;
			data.usage_count += steps;
			data.last_value = last;
			return data;
		}
		const auto bound = data.increment > 0 ? data.max_value : data.min_value;
		const bool exhausted = data.counter == bound && data.last_value &&
		                       !TryAddOperator::Operation(*data.last_value, data.increment, next);
		auto increment = hugeint_t(data.increment);
		auto counter = hugeint_t(data.counter);
		hugeint_t available = 0;
		if (!exhausted && data.counter >= data.min_value && data.counter <= data.max_value) {
			available = (data.increment > 0 ? hugeint_t(bound) - counter : counter - hugeint_t(bound)) /
			                (data.increment > 0 ? increment : -increment) +
			            1;
		}
		auto taken = MinValue<hugeint_t>(available, Hugeint::Convert(steps));
		if (!Hugeint::TryCast<int64_t>(counter + taken * increment, data.counter)) {
			data.counter = bound;
		}
		data.usage_count += Hugeint::Cast<uint64_t>(taken);
		if (taken > 0) {
			data.last_value = Hugeint::Cast<int64_t>(counter + (taken - 1) * increment);
		}
		return data;
	}
	for (idx_t i = 0; i < steps; i++) {
		data.last_value = data.counter;
		data.counter = data.Successor(data.counter);
		data.usage_count++;
	}
	return data;
}

idx_t SequenceCatalogEntry::Block() const {
	static constexpr idx_t LOG_AHEAD_VALUES = 32;
	static constexpr idx_t MAX_LOG_AHEAD_VALUES = 4096;
	const auto grown = NextPowerOfTwo(state->data.usage_count / 16);
	const auto block = MinValue<idx_t>(MaxValue<idx_t>(LOG_AHEAD_VALUES, grown), MAX_LOG_AHEAD_VALUES);
	return MaxValue<idx_t>(block, state->data.cache);
}

void SequenceCatalogEntry::RaiseReserved(uint64_t usage_count, int64_t counter, std::optional<int64_t> last_value) {
	if (usage_count > state->reserved_usage_count) {
		state->reserved_usage_count = usage_count;
		state->reserved_counter = counter;
		state->reserved_last_value = last_value;
	}
}

void SequenceCatalogEntry::AppendReservation(const SequenceData &target) {
	catalog.LogSequenceValue(SequenceValue {this, target.usage_count, target.counter, target.last_value});
	absl::MutexLock seqlock(state->lock);
	RaiseReserved(target.usage_count, target.counter, target.last_value);
}

void SequenceCatalogEntry::Cover(uint64_t usage_count) {
	std::unique_lock<absl::Mutex> seqlock(state->lock);
	while (usage_count > state->reserved_usage_count) {
		seqlock.unlock();
		absl::MutexLock writer(state->log_lock);
		seqlock.lock();
		if (usage_count > state->reserved_usage_count) {
			const auto target = LogAhead(state->data, Block());
			seqlock.unlock();
			AppendReservation(target);
			seqlock.lock();
		}
	}
}

void SequenceCatalogEntry::Fetch(SequenceSessionValue &cached, idx_t needed) {
	if (!LogsValues()) {
		absl::MutexLock seqlock(state->lock);
		FetchLocked(cached, needed);
		return;
	}
	std::unique_lock<absl::Mutex> writer(state->log_lock, std::defer_lock);
	std::optional<SequenceData> target;
	uint64_t used;
	{
		absl::MutexLock seqlock(state->lock);
		FetchLocked(cached, needed);
		used = state->data.usage_count;
		const auto block = Block();
		if (used + block / 2 > state->reserved_usage_count && writer.try_lock()) {
			target = LogAhead(state->data, block);
		}
	}
	if (target) {
		AppendReservation(*target);
		writer.unlock();
	}
	Cover(used);
}

void SequenceCatalogEntry::FetchLocked(SequenceSessionValue &cached, idx_t needed) {
	ThrowIfSuperseded();
	auto &data = state->data;
	const auto cache = Committed() ? MaxValue<idx_t>(data.cache, 1) : 1;
	const auto count = (needed + cache - 1) / cache * cache;
	const auto first = data.counter;
	idx_t taken = 0;
	if (!data.cycle) {
		auto reserved = LogAhead(data, count);
		taken = reserved.usage_count - data.usage_count;
		if (taken == 0) {
			if (data.increment < 0) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SEQUENCE_GENERATOR_LIMIT_EXCEEDED),
				                ERR_MSG("nextval: reached minimum value of sequence ", SQLQuotedIdentifier::ToString(name),
				                        " (", data.min_value, ")"));
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SEQUENCE_GENERATOR_LIMIT_EXCEEDED),
			                ERR_MSG("nextval: reached maximum value of sequence ", SQLQuotedIdentifier::ToString(name),
			                        " (", data.max_value, ")"));
		}
		data.counter = reserved.counter;
		data.usage_count = reserved.usage_count;
	} else {
		int64_t expected = first;
		while (taken < count && data.counter == expected) {
			const int64_t result = data.counter;
			data.counter = data.Successor(result);
			data.usage_count++;
			taken++;
			if (!TryAddOperator::Operation(result, data.increment, expected)) {
				break;
			}
		}
	}
	data.last_value = Hugeint::Cast<int64_t>(hugeint_t(first) + hugeint_t(taken - 1) * hugeint_t(data.increment));
	cached.next = first;
	cached.remaining = taken;
	cached.increment = data.increment;
	cached.usage_count = data.usage_count;
	cached.counter = data.counter;
	cached.block_last = data.last_value;
}

int64_t SequenceCatalogEntry::CurrentValue(SequenceSession &session) {
	if (catalog.Compatibility() != SqlCompatibility::POSTGRES) {
		absl::MutexLock seqlock(state->lock);
		if (!state->data.last_value) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
			                ERR_MSG("currval: sequence is not yet defined in this session"));
		}
		return state->data.last_value.value();
	}
	absl::MutexLock guard(session.lock);
	auto entry = session.values.find(oid);
	if (entry == session.values.end() || !entry->second.last) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
		                ERR_MSG("currval: sequence is not yet defined in this session"));
	}
	return entry->second.last.value();
}

int64_t SequenceCatalogEntry::NextValue(SequenceSession &session) {
	absl::MutexLock guard(session.lock);
	auto &session_value = session.values[oid];
	SequenceSessionValue uncommitted;
	auto &cached = Committed() ? session_value : uncommitted;
	if (cached.remaining == 0) {
		Fetch(cached, 1);
	}
	const auto result = cached.next;
	if (--cached.remaining) {
		cached.next += cached.increment;
	}
	session_value.last = result;
	session.last_used = oid;
	return result;
}

void SequenceCatalogEntry::NextValues(SequenceSession &session, idx_t count, SequenceRuns &runs) {
	absl::MutexLock guard(session.lock);
	auto &session_value = session.values[oid];
	SequenceSessionValue uncommitted;
	auto &cached = Committed() ? session_value : uncommitted;
	runs.size = 0;
	for (idx_t produced = 0; produced < count;) {
		if (cached.remaining == 0) {
			Fetch(cached, count - produced);
		}
		const auto take = MinValue<idx_t>(cached.remaining, count - produced);
		if (runs.size == 2) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Sequence ", SQLQuotedIdentifier::ToString(name),
			                        " handed out a batch in more than two runs"));
		}
		runs.first[runs.size] = cached.next;
		runs.count[runs.size] = take;
		runs.size++;
		produced += take;
		cached.remaining -= take;
		session_value.last =
		    Hugeint::Cast<int64_t>(hugeint_t(cached.next) + hugeint_t(take - 1) * hugeint_t(cached.increment));
		if (cached.remaining) {
			cached.next =
			    Hugeint::Cast<int64_t>(hugeint_t(cached.next) + hugeint_t(take) * hugeint_t(cached.increment));
		}
	}
	session.last_used = oid;
}

int64_t SequenceCatalogEntry::SetValue(SequenceSession &session, int64_t value, bool is_called) {
	auto result = SetValue(value, is_called);
	absl::MutexLock guard(session.lock);
	auto &cached = session.values[oid];
	cached.remaining = 0;
	if (is_called) {
		cached.last = value;
	}
	return result;
}

int64_t SequenceCatalogEntry::SetValue(int64_t value, bool is_called) {
	const bool logs_values = LogsValues();
	std::unique_lock<absl::Mutex> writer(state->log_lock, std::defer_lock);
	if (logs_values) {
		writer.lock();
	}
	std::unique_lock<absl::Mutex> seqlock(state->lock);
	ThrowIfSuperseded();
	auto &data = state->data;
	if (value < data.min_value || value > data.max_value) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
		                ERR_MSG("setval: value ", value, " is out of bounds for sequence ",
		                        SQLQuotedIdentifier::ToString(name), " (", data.min_value, "..", data.max_value, ")"));
	}
	if (is_called) {
		data.counter = data.Successor(value);
		data.last_value = value;
	} else {
		data.counter = value;
		if (catalog.Compatibility() == SqlCompatibility::POSTGRES) {
			data.last_value.reset();
		}
	}
	data.usage_count = MaxValue(data.usage_count, state->reserved_usage_count) + 1;
	if (logs_values) {
		const auto target = data;
		seqlock.unlock();
		AppendReservation(target);
		return value;
	}
	return value;
}

void SequenceCatalogEntry::ReplayValue(uint64_t v_usage_count, int64_t v_counter, std::optional<int64_t> last_value) {
	auto &data = state->data;
	if (v_usage_count > data.usage_count) {
		data.usage_count = v_usage_count;
		data.counter = v_counter;
		data.last_value = last_value;
		RaiseReserved(v_usage_count, v_counter, last_value);
	}
}

std::unique_ptr<CreateInfo> SequenceCatalogEntry::GetInfo() const {
	auto seq_data = GetData();

	auto result = std::make_unique<CreateSequenceInfo>();
	result->SetQualifiedName(GetQualifiedName(name));
	result->usage_count = seq_data.usage_count;
	result->increment = seq_data.increment;
	result->min_value = seq_data.min_value;
	result->max_value = seq_data.max_value;
	result->start_value = seq_data.counter;
	result->recorded_start = seq_data.start_value;
	result->cycle = seq_data.cycle;
	result->cache = seq_data.cache;
	result->last_value = seq_data.last_value;
	result->dependencies = dependencies;
	result->comment = comment;
	result->tags = tags;
	result->permissions = permissions;
	result->owner_column = owner_column;
	return std::move(result);
}

std::string SequenceCatalogEntry::ToSQL() const {
	auto seq_data = GetData();

	const bool has_cache = seq_data.cache != 1;
	return absl::StrCat("CREATE SEQUENCE ", name.GetIdentifierName(), " INCREMENT BY ", seq_data.increment,
	                    " MINVALUE ", seq_data.min_value, " MAXVALUE ", seq_data.max_value, " START ",
	                    seq_data.counter, has_cache ? " CACHE " : "",
	                    has_cache ? absl::StrCat(seq_data.cache) : std::string_view(),
	                    seq_data.cycle ? " CYCLE;" : " NO CYCLE;");
}
} // namespace duckdb
