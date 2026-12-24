//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/query_result.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/query_result_state.hpp"
#include "iresearch/common/enums/statement_type.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/winapi.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/main/client_properties.hpp"
#include "iresearch/main/result_format.hpp"
#include "iresearch/main/result_unit.hpp"
#include "iresearch/main/retained_result_collection.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

#include <absl/strings/str_cat.h>

#include <functional>
#include <type_traits>

namespace duckdb {

class BoxRendererContext;
struct BoxRendererConfig;
class BufferedData;
class ClientContext;
class ClientContextLock;
class PreparedStatementData;
class QueryResult;

class BaseQueryResult {
public:
	//! Creates a successful query result with the specified names and types
	DUCKDB_API BaseQueryResult(StatementType statement_type, StatementProperties properties, std::vector<LogicalType> types,
	                           std::vector<Identifier> names);
	//! Creates an unsuccessful query result with error condition
	DUCKDB_API explicit BaseQueryResult(ErrorData error);
	DUCKDB_API virtual ~BaseQueryResult();

public:
	//! Returns the type of the statement that created this result
	DUCKDB_API StatementType GetStatementType() const;
	//! Returns the properties of the statement that created this result
	DUCKDB_API const StatementProperties &GetStatementProperties() const;
	//! Returns the SQL types of the result
	DUCKDB_API const std::vector<LogicalType> &GetTypes() const;
	//! Returns the names of the result
	DUCKDB_API const std::vector<Identifier> &GetNames() const;
	//! Returns the number of columns in the result
	DUCKDB_API idx_t ColumnCount() const;

	[[noreturn]] DUCKDB_API void ThrowError(const std::string &prepended_message = "") const;
	DUCKDB_API void ThrowIfError(const std::string &prepended_message = "") const;
	DUCKDB_API void SetError(ErrorData error);
	DUCKDB_API bool HasError() const;
	DUCKDB_API const ExceptionType &GetErrorType() const;
	DUCKDB_API const std::string &GetError() const;
	DUCKDB_API ErrorData &GetErrorObject();

private:
	//! The type of the statement that created this result
	StatementType statement_type;
	//! Properties of the statement
	StatementProperties properties;
	//! The SQL types of the result
	std::vector<LogicalType> types;
	//! The names of the result
	std::vector<Identifier> names;
	//! Whether or not execution was successful
	bool success;
	//! The error (in case execution was not successful)
	ErrorData error;
};

//! A query result. The format is fixed at submission; calling Materialize, Collection, TakeCollection, Fetch or
//! RowCount will materialize the result's data into that format's collection. If instead the caller wants a
//! streaming interface, it can be moved into a QueryResultStream<FORMAT>.
//! An accessor taking FORMAT throws InvalidInputException when FORMAT is not the result's format
class QueryResult : public BaseQueryResult {
	friend class BufferedData;
	friend class ClientContext;
	friend class ResultStreamBase;

public:
	//! Creates the handle of a freshly submitted query
	DUCKDB_API QueryResult(std::shared_ptr<ClientContext> context, PreparedStatementData &statement,
	                       std::vector<LogicalType> types, ClientProperties client_properties,
	                       std::shared_ptr<BufferedData> buffer);
	//! Creates a detached result over an existing, finalized collection
	DUCKDB_API QueryResult(StatementType statement_type, StatementProperties properties, std::vector<Identifier> names,
	                       std::unique_ptr<ColumnDataCollection> collection, ClientProperties client_properties);
	//! Creates a detached result over an existing, finalized retained collection of any format
	DUCKDB_API QueryResult(StatementType statement_type, StatementProperties properties, std::vector<LogicalType> types,
	                       std::vector<Identifier> names, std::unique_ptr<RetainedResultCollection> collection,
	                       std::shared_ptr<ResultFormat> format, std::shared_ptr<ResultFormatGlobalState> format_state,
	                       ClientProperties client_properties);
	//! Creates an unsuccessful query result with error condition
	DUCKDB_API explicit QueryResult(ErrorData error);
	DUCKDB_API ~QueryResult() override;

	//! Properties from the client context
	ClientProperties client_properties;
	//! The next result (if any)
	std::unique_ptr<QueryResult> next;

public:
	//! Deduplicate column names for interop with external libraries: a repeated name becomes the name, `separator`
	//! and the lowest repetition number no column has. `can_rename` restricts which repeated names may be renamed -
	//! a repeated name it rejects is left alone
	static bool DeduplicateColumns(std::vector<Identifier> &names,
	                               const std::function<bool(const Identifier &)> &can_rename = nullptr,
	                               const std::string &separator = ":");
	static bool DeduplicateColumns(std::vector<std::string> &names, const std::string &separator = ":");
	template <class NAME_OF, class RENAME, class CAN_RENAME>
	static bool DeduplicateNames(idx_t count, NAME_OF &&name_of, RENAME &&rename, CAN_RENAME &&can_rename,
	                             const std::string &separator) {
		irs::containers::FlatHashSet<std::string> taken;
		taken.reserve(count);
		for (idx_t i = 0; i < count; i++) {
			taken.insert(name_of(i));
		}
		if (taken.size() == count) {
			return false;
		}
		irs::containers::FlatHashMap<std::string, idx_t> numbers;
		numbers.reserve(count);
		bool any_renamed = false;
		for (idx_t i = 0; i < count; i++) {
			const std::string &name = name_of(i);
			const auto [number, is_first] = numbers.try_emplace(name, 0);
			if (is_first || !can_rename(i)) {
				continue;
			}
			std::string renamed;
			do {
				renamed = absl::StrCat(name, separator, ++number->second);
			} while (!taken.insert(renamed).second);
			rename(i, std::move(renamed));
			any_renamed = true;
		}
		return any_renamed;
	}

public:
	//! Executes a single task of the query on the calling thread. Decides nothing: READY means the engine is
	//! waiting for the retention decision, and every further call returns READY, running nothing, until a
	//! stream is opened or a retained-side call (Materialize, Complete, Collection, ...) is made.
	DUCKDB_API QueryResultState ExecuteTask(std::function<void()> on_reschedule_arg = {});
	DUCKDB_API void OnFinished(std::function<void()> on_finished);
	DUCKDB_API const ResultFormat &Format() const;
	//! Blocking. Tells the engine to fully materialize the result. Participates in execution of the query.
	DUCKDB_API void Complete();
	template <class FORMAT = ChunkFormat>
	RetainedPayloadsOf<FORMAT> &Collection() {
		PrepareCollected(FORMAT::NAME);
		return collection->Cast<RetainedCollectionOf<FORMAT>>().Get();
	}
	//! Blocking. Same as Collection() but takes ownership of the collection. The QueryResult is empty afterward.
	template <class FORMAT = ChunkFormat>
	std::unique_ptr<RetainedPayloadsOf<FORMAT>> TakeCollection() {
		PrepareCollected(FORMAT::NAME);
		auto taken = collection->Cast<RetainedCollectionOf<FORMAT>>().Take();
		collection.reset();
		return taken;
	}
	//! Throws when FORMAT is not the result's format
	template <class FORMAT>
	const typename FORMAT::GlobalState &FormatState() const {
		return CheckedFormatState(FORMAT::NAME).template Cast<typename FORMAT::GlobalState>();
	}
	//! Get the rowcount of the result. Will materialize the full result if it hadn't yet.
	DUCKDB_API idx_t RowCount();
	//! Ends the query if it is still open. Idempotent.
	DUCKDB_API void Close();
	DUCKDB_API std::unique_ptr<QueryResult> TakeCollectorResult();

	//! Returns the name of the column for the given index
	DUCKDB_API const Identifier &ColumnName(idx_t index) const;
	//! Copies the next unit, leaving the collection intact, and materializes the result first if needed
	template <class FORMAT = ChunkFormat>
	std::unique_ptr<typename FORMAT::T> Fetch() {
		if constexpr (std::is_same<FORMAT, ChunkFormat>::value) {
			auto chunk = FetchRaw();
			if (!chunk) {
				return nullptr;
			}
			chunk->Flatten();
			return chunk;
		} else {
			PrepareCollected(FORMAT::NAME);
			return collection->Cast<RetainedCollectionOf<FORMAT>>().Fetch();
		}
	}
	//! Fetches a DataChunk from the query result. The vectors are not normalized and hence any vector types can be
	//! returned. Will materialize the full result into a CDC if it hadn't yet. Chunk format only
	DUCKDB_API std::unique_ptr<DataChunk> FetchRaw();

	bool TryFetchOrError(std::unique_ptr<DataChunk> &result, ErrorData &error) {
		try {
			result = Fetch();
			return !HasError();
		} catch (std::exception &ex) {
			error = ErrorData(ex);
			return false;
		} catch (...) {
			error = ErrorData("Unknown error in Fetch");
			return false;
		}
	}

	//! False for a detached result and for an error result, which never had a buffer
	bool HasBufferedData() const {
		return buffer != nullptr;
	}
	//! Test helper: the buffer created for this query.
	BufferedData &GetBufferedData() const {
		D_ASSERT(buffer);
		return *buffer;
	}

private:
	ClientContextLock LockContext();
	void CheckExecutableInternal(ClientContextLock &lock);
	bool IsOpenInternal(ClientContextLock &lock);
	//! Records that this result is no longer the connection's active query, the way an interrupt is
	//! recorded, and reports it as an error state
	QueryResultState Cancelled();
	void CompleteInternal(ClientContextLock &lock);
	void HandleFetchFailure(ClientContextLock &lock, ErrorData error);
	//! Ends the query and records a commit failure on this result without throwing
	void EndQuery(ClientContextLock &lock);
	[[noreturn]] void ThrowNoCollection() const;
	bool IsCollected() const {
		return collection != nullptr;
	}
	//! A result without a buffer is in the chunk format, with a state built from its own metadata
	void InitializeChunkFormatState();
	//! Takes the rows only: the handle already holds the format and state its buffer settled at submission
	void AdoptCollected(QueryResult &produced);
	DUCKDB_API void PrepareCollected(const char *expected);
	[[noreturn]] void ThrowFormatMismatch(const char *expected) const;

private:
	//! The client context this result belongs to. Null once the query has ended
	std::shared_ptr<ClientContext> context;
	//! The buffer created for this query at submission. It carries the retention decision and, for
	//! a stream, the units (null for a detached or an error result)
	std::shared_ptr<BufferedData> buffer;
	//! Set at construction; never null for a non-error result
	std::shared_ptr<ResultFormat> format;
	//! Set at construction; never null for a non-error result
	std::shared_ptr<ResultFormatGlobalState> format_state;
	//! In the format's own storage, which also holds the fetch cursor
	std::unique_ptr<RetainedResultCollection> collection;

private:
	class QueryResultIterator;
	class QueryResultRow {
		friend class QueryResultIterator;

	public:
		explicit QueryResultRow() : row(0) {
		}

		bool IsNull(idx_t col_idx) const {
			return chunk->GetValue(col_idx, row).IsNull();
		}
		template <class T>
		T GetValue(idx_t col_idx) const {
			return chunk->GetValue(col_idx, row).GetValue<T>();
		}
		Value GetBaseValue(idx_t col_idx) const {
			return chunk->GetValue(col_idx, row);
		}
		DataChunk &GetChunk() const {
			return *chunk;
		}
		idx_t GetRowInChunk() const {
			return row;
		}

	private:
		std::shared_ptr<DataChunk> chunk;
		idx_t row;
	};
	//! The row-based query result iterator. Invoking the
	class QueryResultIterator {
	public:
		explicit QueryResultIterator(optional_ptr<QueryResult> result_p = nullptr) : result(result_p), base_row(0) {
			if (result) {
				current_row.chunk = std::shared_ptr<DataChunk>(result->Fetch().release());
				if (!current_row.chunk) {
					result = nullptr;
				}
			}
		}

		QueryResultRow current_row;
		optional_ptr<QueryResult> result;
		idx_t base_row;

	public:
		void Next() {
			if (!current_row.chunk) {
				return;
			}
			current_row.row++;
			if (current_row.row >= current_row.chunk->size()) {
				base_row += current_row.chunk->size();
				current_row.chunk = std::shared_ptr<DataChunk>(result->Fetch().release());
				current_row.row = 0;
				if (!current_row.chunk || current_row.chunk->size() == 0) {
					// exhausted all rows
					base_row = 0;
					result = nullptr;
					current_row.chunk.reset();
				}
			}
		}

		QueryResultIterator &operator++() {
			Next();
			return *this;
		}
		bool operator!=(const QueryResultIterator &other) const {
			return result != other.result || base_row != other.base_row || current_row.row != other.current_row.row;
		}
		bool operator==(const QueryResultIterator &other) const {
			return !(*this != other);
		}
		const QueryResultRow &operator*() const {
			return current_row;
		}
	};

public:
	using iterator = QueryResultIterator;

	iterator begin() { // NOLINT: match stl API
		return QueryResultIterator(this);
	}
	iterator end() { // NOLINT: match stl API
		return QueryResultIterator(nullptr);
	}

private:
	QueryResult(const QueryResult &) = delete;
};

} // namespace duckdb
