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

#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <limits>
#include <span>

#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/utils/containers/bit_tree.hpp"
#include "iresearch/utils/containers/bitset.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/execution/join/range_join.hpp"

namespace duckdb {

class IEJoinColumn {
 public:
  static bool IsWide(const idx_t largest) {
    return largest > idx_t(std::numeric_limits<int32_t>::max());
  }
  static idx_t BytesFor(const idx_t count, const idx_t largest) {
    return count * (IsWide(largest) ? sizeof(int64_t) : sizeof(int32_t));
  }

  void Initialize(ClientContext& client, idx_t count, idx_t largest,
                  bool fits_in_memory);

  class Cursor {
   public:
    explicit Cursor(IEJoinColumn& column)
      : column(column),
        is_wide(column.is_wide),
        data(column.data.get()),
        rows(data ? column.count : 0) {}

    int64_t operator[](const idx_t row) {
      if (row - first >= rows) {
        Hold(row, column.Pin(row));
      }
      const auto at = row - first;
      return is_wide ? Load<int64_t>(data + at * sizeof(int64_t))
                     : Load<int32_t>(data + at * sizeof(int32_t));
    }
    void Set(const idx_t row, const int64_t value) {
      if (row - first >= rows) {
        Hold(row, column.PinToFill(row));
      }
      const auto at = row - first;
      if (is_wide) {
        Store<int64_t>(value, data + at * sizeof(int64_t));
      } else {
        Store<int32_t>(UnsafeNumericCast<int32_t>(value),
                       data + at * sizeof(int32_t));
      }
    }

   private:
    void Hold(idx_t row, BufferHandle block);

    IEJoinColumn& column;
    const bool is_wide;
    data_ptr_t data;
    idx_t first = 0;
    idx_t rows;
    BufferHandle held;
  };

 private:
  BufferHandle Pin(idx_t row);
  BufferHandle PinToFill(idx_t row);

  optional_ptr<ClientContext> context;
  idx_t count = 0;
  bool is_wide = false;
  AllocatedData data;

  idx_t rows_per_block = 0;
  absl::Mutex lock;
  irs::TrackedVector<std::shared_ptr<BlockHandle>> blocks;
};

struct IEJoinUnion {
  using SortedTable = PhysicalRangeJoin::GlobalSortedTable;
  using ChunkRange = std::pair<idx_t, idx_t>;
  using WriteIds =
    absl::FunctionRef<void(idx_t row, const DataChunk& rows, Vector& ids)>;

  // Comparison utilities
  static bool IsStrictComparison(ExpressionType comparison) {
    switch (comparison) {
      case ExpressionType::COMPARE_LESSTHAN:
      case ExpressionType::COMPARE_GREATERTHAN:
        return true;
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        return false;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unimplemented comparison type for IEJoin!"));
    }
  }

  static void AppendKey(ExecutionContext& context, InterruptState& interrupt,
                        SortedTable& table, ExpressionExecutor& executor,
                        SortedTable& marked, const ChunkRange& range,
                        WriteIds write_ids);

  static void ExtractColumn(const SortedTable& table, idx_t col_idx,
                            const ChunkRange& range, IEJoinColumn& column);

  static idx_t FirstUnmatched(const SortedTable& l2,
                              std::span<const JoinCondition> conditions,
                              idx_t row);
  static irs::DynamicBitset MarkRange(const SortedTable& l2, IEJoinColumn& p,
                                      std::span<const JoinCondition> conditions,
                                      const ChunkRange& range);

  class UnionIterator {
   public:
    explicit UnionIterator(SortedTable& table) : rows(*table.sorted) {}

    const irs::ordering::WordRow& operator*() { return rows.At(index); }

    irs::SortedRows::Reader rows;
    idx_t index = 0;
  };

  IEJoinUnion(SortedTable& l2, IEJoinColumn& li, IEJoinColumn& p,
              irs::DynamicBitset marked,
              std::span<const JoinCondition> conditions,
              const ChunkRange& chunks);

  static void InitializeTables(ClientContext& client,
                               const PhysicalComparisonJoin& op,
                               std::span<const JoinCondition> conditions,
                               idx_t count, std::unique_ptr<SortedTable>& l1,
                               std::unique_ptr<SortedTable>& l2);

  //! Start the current row.
  //! Returns false if there are no more rows to process
  bool NextRow();

  //! Finish this row and move to the next one.
  //! Returns false if there are no more rows to process
  bool FinishRow() {
    ++i;
    return NextRow();
  }

  idx_t LeftRow() {
    D_ASSERT(li[pos] > 0);
    return UnsafeNumericCast<idx_t>(li[pos] - 1);
  }
  idx_t RightRow() {
    D_ASSERT(li[j] < 0);
    return UnsafeNumericCast<idx_t>(-li[j] - 1);
  }

  //! Inverted loop
  idx_t JoinBlocks(std::vector<idx_t>& lsel, std::vector<idx_t>& rsel);
  idx_t MatchedRows(std::vector<idx_t>& lsel);

  //! B
  irs::BitTree b;

  //! Iteration state
  idx_t n;
  idx_t i;
  idx_t n_j;
  idx_t j;
  const irs::RowFormat::Plan::Keys keys;
  const bool strict;
  UnionIterator op2;
  UnionIterator off2;
  idx_t pos = 0;

  //! ANTI JOIN bookmark
  idx_t anti_i;

  //! Li
  IEJoinColumn::Cursor li;
  //! P
  IEJoinColumn::Cursor p;
  IEJoinColumn::Cursor off2_p;
};

}  // namespace duckdb
