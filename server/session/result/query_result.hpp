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

#include <absl/strings/str_cat.h>

#include <functional>
#include <span>
#include <type_traits>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/parser/statement_type.hpp"
#include "server/session/connection_lock.hpp"
#include "server/session/result/format.hpp"
#include "server/session/result/query_result_state.hpp"
#include "server/session/result/retained_result_collection.hpp"
#include "server/session/result/unit.hpp"

namespace sdb {

class ConnectionContext;

}  // namespace sdb
namespace duckdb {

class BoxRendererContext;
struct BoxRendererConfig;
class BufferedData;
class PreparedStatementData;
class QueryResult;

class BaseQueryResult {
 public:
  //! Creates a successful query result with the specified names and types
  BaseQueryResult(StatementType statement_type, StatementProperties properties,
                  std::vector<LogicalType> types,
                  std::vector<Identifier> names);
  //! Creates an unsuccessful query result with error condition
  explicit BaseQueryResult(ErrorData error);
  virtual ~BaseQueryResult();

 public:
  //! Returns the type of the statement that created this result
  StatementType GetStatementType() const;
  //! Returns the properties of the statement that created this result
  const StatementProperties& GetStatementProperties() const;
  //! Returns the SQL types of the result
  const std::vector<LogicalType>& GetTypes() const;
  //! Returns the names of the result
  const std::vector<Identifier>& GetNames() const;
  //! Returns the number of columns in the result
  idx_t ColumnCount() const;

  [[noreturn]] void ThrowError(const std::string& prepended_message = "") const;
  void ThrowIfError(const std::string& prepended_message = "") const;
  void SetError(ErrorData error);
  bool HasError() const;
  const ExceptionType& GetErrorType() const;
  const std::string& GetError() const;
  ErrorData& GetErrorObject();

 private:
  //! The type of the statement that created this result
  StatementType statement_type;
  //! Whether or not execution was successful
  bool success;
  //! Properties of the statement
  StatementProperties properties;
  //! The SQL types of the result
  std::vector<LogicalType> types;
  //! The names of the result
  std::vector<Identifier> names;
  //! The error (in case execution was not successful)
  ErrorData error;
};

//! A query result. The format is fixed at submission; calling Materialize,
//! Collection, TakeCollection, Fetch or RowCount will materialize the result's
//! data into that format's collection. If instead the caller wants a streaming
//! interface, it can be moved into a QueryResultStream<FORMAT>. An accessor
//! taking FORMAT throws InvalidInputException when FORMAT is not the result's
//! format
class QueryResult : public BaseQueryResult {
  friend class BufferedData;
  friend class sdb::ConnectionContext;
  friend class ResultStreamBase;

 public:
  //! Creates the handle of a freshly submitted query
  QueryResult(std::shared_ptr<sdb::ConnectionContext> context,
              PreparedStatementData& statement, std::vector<LogicalType> types,
              std::shared_ptr<BufferedData> buffer);
  //! Creates a detached result over an existing, finalized collection
  QueryResult(StatementType statement_type, StatementProperties properties,
              std::vector<Identifier> names,
              std::unique_ptr<ColumnDataCollection> collection);
  //! Creates a detached result over an existing, finalized retained collection
  //! of any format
  QueryResult(StatementType statement_type, StatementProperties properties,
              std::vector<LogicalType> types, std::vector<Identifier> names,
              std::unique_ptr<RetainedResultCollection> collection,
              std::shared_ptr<ResultFormat> format,
              std::shared_ptr<ResultFormatGlobalState> format_state);
  //! Creates an unsuccessful query result with error condition
  explicit QueryResult(ErrorData error);
  ~QueryResult() override;

  //! The next result (if any)
  std::unique_ptr<QueryResult> next;

 public:
  //! Deduplicate column names for interop with external libraries: a repeated
  //! name becomes the name, `separator` and the lowest repetition number no
  //! column has. `can_rename` restricts which repeated names may be renamed -
  //! a repeated name it rejects is left alone
  static bool DeduplicateColumns(
    std::span<Identifier> names,
    const std::function<bool(const Identifier&)>& can_rename = nullptr,
    const std::string& separator = ":");
  static bool DeduplicateColumns(std::span<std::string> names,
                                 const std::string& separator = ":");
  template<typename NAME_OF, typename RENAME, typename CAN_RENAME>
  static bool DeduplicateNames(idx_t count, NAME_OF&& name_of, RENAME&& rename,
                               CAN_RENAME&& can_rename,
                               const std::string& separator) {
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
      const std::string& name = name_of(i);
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
  //! Executes a single task of the query on the calling thread. Decides
  //! nothing: READY means the engine is waiting for the retention decision, and
  //! every further call returns READY, running nothing, until a stream is
  //! opened or a retained-side call (Materialize, Complete, Collection, ...) is
  //! made.
  QueryResultState ExecuteTask(std::function<void()> on_reschedule_arg = {});
  void OnFinished(std::function<void()> on_finished);
  const ResultFormat& Format() const;
  //! Blocking. Tells the engine to fully materialize the result. Participates
  //! in execution of the query.
  void Complete();
  template<typename FORMAT = ChunkFormat>
  RetainedPayloadsOf<FORMAT>& Collection() {
    PrepareCollected(FORMAT::NAME);
    return downCast<RetainedCollectionOf<FORMAT>>(*collection).Get();
  }
  //! Blocking. Same as Collection() but takes ownership of the collection. The
  //! QueryResult is empty afterward.
  template<typename FORMAT = ChunkFormat>
  std::unique_ptr<RetainedPayloadsOf<FORMAT>> TakeCollection() {
    PrepareCollected(FORMAT::NAME);
    auto taken = downCast<RetainedCollectionOf<FORMAT>>(*collection).Take();
    collection.reset();
    return taken;
  }
  //! Throws when FORMAT is not the result's format
  template<typename FORMAT>
  const typename FORMAT::GlobalState& FormatState() const {
    if (!Format().Is<FORMAT>()) {
      ThrowFormatMismatch(FORMAT::NAME);
    }
    D_ASSERT(format_state);
    return downCast<typename FORMAT::GlobalState>(*format_state);
  }
  //! Get the rowcount of the result. Will materialize the full result if it
  //! hadn't yet.
  idx_t RowCount();
  //! Ends the query if it is still open. Idempotent.
  void Close();
  std::unique_ptr<QueryResult> TakeCollectorResult();

  //! Returns the name of the column for the given index
  const Identifier& ColumnName(idx_t index) const;
  //! Copies the next unit, leaving the collection intact, and materializes the
  //! result first if needed
  template<typename FORMAT = ChunkFormat>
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
      return downCast<RetainedCollectionOf<FORMAT>>(*collection).Fetch();
    }
  }
  //! Fetches a DataChunk from the query result. The vectors are not normalized
  //! and hence any vector types can be returned. Will materialize the full
  //! result into a CDC if it hadn't yet. Chunk format only
  std::unique_ptr<DataChunk> FetchRaw();

  bool TryFetchOrError(std::unique_ptr<DataChunk>& result, ErrorData& error) {
    try {
      result = Fetch();
      return !HasError();
    } catch (std::exception& ex) {
      error = ErrorData(ex);
      return false;
    } catch (...) {
      error = ErrorData("Unknown error in Fetch");
      return false;
    }
  }

  //! False for a detached result and for an error result, which never had a
  //! buffer
  bool HasBufferedData() const { return buffer != nullptr; }
  //! Test helper: the buffer created for this query.
  BufferedData& GetBufferedData() const {
    D_ASSERT(buffer);
    return *buffer;
  }

 private:
  sdb::ConnectionLock LockContext();
  void CheckExecutableInternal(sdb::ConnectionLock& lock);
  bool IsOpenInternal(sdb::ConnectionLock& lock);
  //! Records that this result is no longer the connection's active query, the
  //! way an interrupt is recorded, and reports it as an error state
  QueryResultState Cancelled();
  void CompleteInternal(sdb::ConnectionLock& lock);
  void HandleFetchFailure(sdb::ConnectionLock& lock, ErrorData error);
  //! Ends the query and records a commit failure on this result without
  //! throwing
  void EndQuery(sdb::ConnectionLock& lock);
  [[noreturn]] void ThrowNoCollection() const;
  bool IsCollected() const { return collection != nullptr; }
  //! Takes the rows only: the handle already holds the format and state its
  //! buffer settled at submission
  void AdoptCollected(QueryResult& produced);
  void PrepareCollected(const char* expected);
  [[noreturn]] void ThrowFormatMismatch(const char* expected) const;

 private:
  //! The client context this result belongs to. Null once the query has ended
  std::shared_ptr<sdb::ConnectionContext> context;
  //! The buffer created for this query at submission. It carries the retention
  //! decision and, for a stream, the units (null for a detached or an error
  //! result)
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
    explicit QueryResultRow() : row(0) {}

    bool IsNull(idx_t col_idx) const {
      return chunk->GetValue(col_idx, row).IsNull();
    }
    template<typename T>
    T GetValue(idx_t col_idx) const {
      return chunk->GetValue(col_idx, row).GetValue<T>();
    }
    Value GetBaseValue(idx_t col_idx) const {
      return chunk->GetValue(col_idx, row);
    }
    DataChunk& GetChunk() const { return *chunk; }
    idx_t GetRowInChunk() const { return row; }

   private:
    std::shared_ptr<DataChunk> chunk;
    idx_t row;
  };
  //! The row-based query result iterator. Invoking the
  class QueryResultIterator {
   public:
    explicit QueryResultIterator(optional_ptr<QueryResult> result_p = nullptr)
      : result(result_p), base_row(0) {
      if (result) {
        current_row.chunk =
          std::shared_ptr<DataChunk>(result->Fetch().release());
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
        current_row.chunk =
          std::shared_ptr<DataChunk>(result->Fetch().release());
        current_row.row = 0;
        if (!current_row.chunk || current_row.chunk->size() == 0) {
          // exhausted all rows
          base_row = 0;
          result = nullptr;
          current_row.chunk.reset();
        }
      }
    }

    QueryResultIterator& operator++() {
      Next();
      return *this;
    }
    bool operator==(const QueryResultIterator& other) const {
      return result == other.result && base_row == other.base_row &&
             current_row.row == other.current_row.row;
    }
    const QueryResultRow& operator*() const { return current_row; }
  };

 public:
  using iterator = QueryResultIterator;

  iterator begin() {  // NOLINT: match stl API
    return QueryResultIterator(this);
  }
  iterator end() {  // NOLINT: match stl API
    return QueryResultIterator(nullptr);
  }

 private:
  QueryResult(const QueryResult&) = delete;
};

}  // namespace duckdb
