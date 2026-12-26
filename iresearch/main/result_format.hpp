////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <vector>

#include "iresearch/common/enums/query_result_memory_type.hpp"
#include "iresearch/common/enums/result_ordering.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/main/result_unit.hpp"

namespace duckdb {

class BatchedDataCollection;
class ChunkRetainedCollection;
class ClientContext;
class ColumnDataCollection;
class DataChunk;
class RetainedResultCollection;

class ResultFormatGlobalState {
 public:
  virtual ~ResultFormatGlobalState();

 public:
  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }

  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }
};

class ResultFormatLocalState {
 public:
  virtual ~ResultFormatLocalState();

 public:
  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
};

struct ResultFormatContext {
  std::vector<LogicalType> types;
  std::vector<Identifier> names;
  ResultOrdering ordering = ResultOrdering::UNORDERED;
};

//! Subclasses declare NAME, GlobalState, the payload T and a static UnpackUnit,
//! which maps null to null; ResultFormatBase<F> supplies the retained store
//! unless the format declares C and Collection. Formats are identified by NAME,
//! never by type Workers call AppendToUnit, IsUnitFinished and FinishUnit
//! concurrently and share the format and global state, so only local state is
//! mutable AppendToUnit must copy out of the chunk: the pipeline reuses it
//! (DataChunk::Reset restores the vector cache's buffers), and this is not
//! enforced structurally
class ResultFormat {
 public:
  virtual ~ResultFormat();

 public:
  virtual const char* Name() const = 0;
  //! Runs once, on the submitting thread, before any worker starts
  virtual std::unique_ptr<ResultFormatGlobalState> InitGlobal(
    const ResultFormatContext& context) = 0;
  //! Runs on each producer's own thread, concurrently with other producers'
  //! calls, against the shared global state
  virtual std::unique_ptr<ResultFormatLocalState> InitLocal(
    ResultFormatGlobalState& gstate) = 0;
  virtual void AppendToUnit(ResultFormatGlobalState& gstate,
                            ResultFormatLocalState& lstate,
                            DataChunk& chunk) = 0;
  //! True while a unit that reached the cap is ready to be taken
  virtual bool IsUnitFinished(ResultFormatLocalState& lstate) = 0;
  //! The next finished unit; with none ready, the partial unit under
  //! construction; null when empty
  virtual std::unique_ptr<ResultUnit> FinishUnit(
    ResultFormatGlobalState& gstate, ResultFormatLocalState& lstate) = 0;
  //! Called for each producer and once for the global instance the producers
  //! are merged into
  virtual std::unique_ptr<RetainedResultCollection> CreateCollection(
    ClientContext& context, ResultFormatGlobalState& gstate,
    const ResultFormatContext& format_context) = 0;

 public:
  template<typename F>
  bool Is() const {
    return NameEquals(F::NAME);
  }

  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }

  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }

 private:
  bool NameEquals(const char* name) const;
};

class ChunkFormat : public ResultFormat {
 public:
  using T = DataChunk;
  using C = ColumnDataCollection;
  using Collection = ChunkRetainedCollection;
  using GlobalState = ResultFormatGlobalState;
  static constexpr const char* NAME = "chunk";

 public:
  explicit ChunkFormat(
    QueryResultMemoryType memory_type = QueryResultMemoryType::IN_MEMORY);

 public:
  static const std::shared_ptr<ResultFormat>& InMemory();
  //! Rows count against memory_limit and can spill, and the result throws once
  //! the database has closed
  static const std::shared_ptr<ResultFormat>& BufferManaged();

  QueryResultMemoryType MemoryType() const;

 public:
  const char* Name() const override;
  std::unique_ptr<ResultFormatGlobalState> InitGlobal(
    const ResultFormatContext& context) override;
  std::unique_ptr<ResultFormatLocalState> InitLocal(
    ResultFormatGlobalState& gstate) override;
  void AppendToUnit(ResultFormatGlobalState& gstate,
                    ResultFormatLocalState& lstate, DataChunk& chunk) override;
  bool IsUnitFinished(ResultFormatLocalState& lstate) override;
  std::unique_ptr<ResultUnit> FinishUnit(
    ResultFormatGlobalState& gstate, ResultFormatLocalState& lstate) override;
  std::unique_ptr<RetainedResultCollection> CreateCollection(
    ClientContext& context, ResultFormatGlobalState& gstate,
    const ResultFormatContext& format_context) override;

 public:
  static std::unique_ptr<T> UnpackUnit(std::unique_ptr<ResultUnit> unit);

 private:
  QueryResultMemoryType memory_type;
};

}  // namespace duckdb
