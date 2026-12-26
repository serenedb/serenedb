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

#include "iresearch/execution/ie_join_union.hpp"

#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/math_utils.hpp"

namespace duckdb {

void IEJoinColumn::Initialize(ClientContext& client, const idx_t count_p,
                              const idx_t largest, const bool fits_in_memory) {
  context = client;
  count = count_p;
  is_wide = IsWide(largest);
  if (count == 0) {
    return;
  }
  if (fits_in_memory) {
    data = BufferAllocator::Get(MemoryTag::ORDER_BY)
             .Allocate(BytesFor(count, largest));
    return;
  }
  rows_per_block = BufferManager::GetBufferManager(client).GetBlockSize() /
                   BytesFor(1, largest);
  blocks.resize(irs::math::DivCeil64(count, rows_per_block));
}

BufferHandle IEJoinColumn::Pin(const idx_t row) {
  return BufferManager::GetBufferManager(*context).Pin(
    *context, blocks[row / rows_per_block]);
}

BufferHandle IEJoinColumn::PinToFill(const idx_t row) {
  auto& buffers = BufferManager::GetBufferManager(*context);
  auto& block = blocks[row / rows_per_block];
  const auto is_allocated = [&] {
    const absl::MutexLock guard(lock);
    return block != nullptr;
  };
  if (!is_allocated()) {
    auto held = buffers.Allocate(*context, MemoryTag::ORDER_BY,
                                 buffers.GetBlockSize(), false);
    const absl::MutexLock guard(lock);
    if (!block) {
      block = held.GetBlockHandle();
      return held;
    }
  }
  return buffers.Pin(*context, block);
}

void IEJoinColumn::Cursor::Hold(const idx_t row, BufferHandle block) {
  held = std::move(block);
  data = held.GetDataMutable();
  first = row - row % column.rows_per_block;
  rows = column.rows_per_block;
}

void IEJoinUnion::AppendKey(ExecutionContext& context,
                            InterruptState& interrupt, SortedTable& table,
                            ExpressionExecutor& executor, SortedTable& marked,
                            const ChunkRange& range, WriteIds write_ids) {
  // Reading
  // NULLs are at the end, so stop when we reach them
  const idx_t valid = table.count - table.has_null;
  auto row = table.BlockStart(range.first);
  const auto row_end = std::min(table.BlockStart(range.second), valid);
  if (row >= row_end) {
    return;
  }
  PhysicalRangeJoin::SortedTableReader reader(table);
  DataChunk scanned;
  scanned.Initialize(Allocator::DefaultAllocator(), table.payload_types);

  // Writing
  auto& sort = *marked.sort;
  auto local_sort_state = sort.GetLocalSinkState(context);
  std::vector<LogicalType> types;
  types.reserve(executor.expressions.size() + 1);
  for (const auto& expr : executor.expressions) {
    types.emplace_back(expr->GetReturnType());
  }
  const idx_t rid_idx = types.size();
  types.emplace_back(LogicalType::BIGINT);

  DataChunk keys;
  DataChunk payload;
  keys.Initialize(Allocator::DefaultAllocator(), types);

  OperatorSinkInput sink{*marked.global_sink, *local_sort_state, interrupt};
  const auto inserted = row_end - row;
  while (row < row_end) {
    const auto scan_count =
      std::min<idx_t>(row_end - row, STANDARD_VECTOR_SIZE);
    reader.rows.Forget();
    reader.Scan(row, scan_count, scanned);

    // Compute the input columns from the payload
    keys.Reset();
    keys.Split(payload, rid_idx);
    executor.Execute(scanned, keys);

    // Mark the rid column
    write_ids(row, scanned, payload.data[0]);
    keys.Fuse(payload);
    row += scan_count;

    // Sort on the sort columns (which will no longer be needed)
    sort.Sink(context, keys, sink);
  }
  OperatorSinkCombineInput combine{*marked.global_sink, *local_sort_state,
                                   interrupt};
  sort.Combine(context, combine);
  marked.count += inserted;
}

void IEJoinUnion::ExtractColumn(const SortedTable& table, const idx_t col_idx,
                                const ChunkRange& range, IEJoinColumn& column) {
  const auto offset = table.sorted->Format()
                        .Layout()
                        .GetOffsets()[table.sort->OutputColumns()[col_idx]];
  irs::SortedRows::Reader rows(*table.sorted);
  const auto end = table.BlockStart(range.second);
  IEJoinColumn::Cursor values(column);
  for (auto row = table.BlockStart(range.first); row < end; ++row) {
    if (row % STANDARD_VECTOR_SIZE == 0) {
      rows.Forget();
    }
    values.Set(row, Load<int64_t>(rows.Row(row) + offset));
  }
}

idx_t IEJoinUnion::FirstUnmatched(const SortedTable& l2,
                                  const std::vector<JoinCondition>& conditions,
                                  const idx_t row) {
  if (row == l2.Count() ||
      !IsStrictComparison(conditions[1].GetComparisonType())) {
    return row;
  }
  const irs::RowFormat::Plan::Keys keys(l2.sorted->KeyRows());
  const auto less = keys.LessFrom(0);
  irs::SortedRows::Reader rows(*l2.sorted);
  const auto last = rows.At(row);
  return rows.RowsBefore(0, row, [&](const irs::ordering::WordRow& other) {
    return less(other, last);
  });
}

irs::DynamicBitset IEJoinUnion::MarkRange(
  const SortedTable& l2, IEJoinColumn& p,
  const std::vector<JoinCondition>& conditions, const ChunkRange& range) {
  irs::DynamicBitset marked{l2.Count()};
  IEJoinColumn::Cursor positions(p);
  const auto end = FirstUnmatched(l2, conditions, l2.BlockStart(range.second));
  for (auto row = FirstUnmatched(l2, conditions, l2.BlockStart(range.first));
       row < end; ++row) {
    if (const auto position = positions[row]; position < 0) {
      marked.set(UnsafeNumericCast<idx_t>(~position));
    }
  }
  return marked;
}

IEJoinUnion::IEJoinUnion(SortedTable& l2, IEJoinColumn& li, IEJoinColumn& p,
                         irs::DynamicBitset marked,
                         const std::vector<JoinCondition>& conditions,
                         const ChunkRange& chunks)
  : b(std::move(marked)),
    n(l2.BlockStart(chunks.second)),
    i(l2.BlockStart(chunks.first)),
    n_j(l2.Count()),
    j(i),
    keys(l2.sorted->KeyRows()),
    strict(IsStrictComparison(conditions[1].GetComparisonType())),
    op2(l2),
    off2(l2),
    anti_i(i),
    li(li),
    p(p),
    off2_p(p) {
  off2.index = FirstUnmatched(l2, conditions, i);

  // 11. for(i<-1 to n) do
  NextRow();
}

bool IEJoinUnion::NextRow() {
  const auto less = keys.LessFrom(0);
  for (; i < n; ++i) {
    // 12. pos <- P[i]
    if (p[i] < 0) {
      continue;
    }
    pos = UnsafeNumericCast<idx_t>(p[i]);

    // 16. B[pos] <- 1
    op2.index = i;
    const auto op2_row = *op2;
    for (; off2.index < n_j; ++off2.index) {
      if (off2.index % STANDARD_VECTOR_SIZE == 0) {
        off2.rows.Forget();
      }
      if (strict ? !less(*off2, op2_row) : less(op2_row, *off2)) {
        break;
      }
      if (const auto position = off2_p[off2.index]; position < 0) {
        // Only mark rhs matches.
        b.Set(UnsafeNumericCast<idx_t>(~position));
      }
    }

    // 9.  if (op1 ∈ {<=,>=} and op2 ∈ {<=,>=}) eqOff = 0
    // 10. else eqOff = 1
    // No, because there could be more than one equal value.
    // Find the leftmost off1 where L1[pos] op1 L1[off1..n]
    // These are the rows that satisfy the op1 condition
    // and that is where we should start scanning B from
    j = pos;

    return true;
  }
  return false;
}

idx_t IEJoinUnion::MatchedRows(std::vector<idx_t>& lsel) {
  op2.rows.Forget();
  off2.rows.Forget();

  idx_t result_count = 0;
  lsel.resize(STANDARD_VECTOR_SIZE);
  for (auto has_row = i < n; has_row && result_count < STANDARD_VECTOR_SIZE;
       has_row = FinishRow()) {
    if (b.Next(j) < n_j) {
      lsel[result_count++] = LeftRow();
    }
  }
  lsel.resize(result_count);
  return result_count;
}

idx_t IEJoinUnion::JoinBlocks(std::vector<idx_t>& lsel,
                              std::vector<idx_t>& rsel) {
  op2.rows.Forget();
  off2.rows.Forget();

  // 8. initialize join result as an empty list for tuple pairs
  idx_t result_count = 0;

  lsel.resize(STANDARD_VECTOR_SIZE);
  rsel.resize(STANDARD_VECTOR_SIZE);

  // 11. for(i<-1 to n) do
  for (auto has_row = i < n; has_row; has_row = FinishRow()) {
    // 13. for (j <- pos+eqOff to n) do
    // 14. if B[j] = 1 then
    j = b.Next(j);
    if (j >= n_j) {
      continue;
    }
    for (const auto left = LeftRow(); j < n_j; j = b.Next(j)) {
      // 15. add tuples w.r.t. (L1[j], L1[i]) to join result
      lsel[result_count] = left;
      rsel[result_count] = RightRow();
      ++j;
      if (++result_count == STANDARD_VECTOR_SIZE) {
        // out of space!
        return result_count;
      }
    }
  }

  lsel.resize(result_count);
  rsel.resize(result_count);

  return result_count;
}

void IEJoinUnion::InitializeTables(ClientContext& client,
                                   const PhysicalComparisonJoin& op,
                                   const std::vector<JoinCondition>& conditions,
                                   const idx_t count,
                                   std::unique_ptr<SortedTable>& l1,
                                   std::unique_ptr<SortedTable>& l2) {
  // input : query Q with 2 join predicates t1.X op1 t2.X' and t1.Y op2 t2.Y',
  // tables T, T' of sizes m and n resp. output: a list of tuple pairs (ti , tj)
  // Note that T/T' are already sorted on X/X' and contain the payload data
  // We only join the two block numbers and use the sizes of the blocks as the
  // counts

  // 1. let L1 (resp. L2) be the array of column X (resp. Y )
  const auto first = conditions[0].GetComparisonType();
  const auto second = conditions[1].GetComparisonType();
  const auto first_order =
    first == ExpressionType::COMPARE_LESSTHAN ||
        first == ExpressionType::COMPARE_LESSTHANOREQUALTO
      ? OrderType::ASCENDING
      : OrderType::DESCENDING;
  const auto second_order =
    second == ExpressionType::COMPARE_LESSTHAN ||
        second == ExpressionType::COMPARE_LESSTHANOREQUALTO
      ? OrderType::DESCENDING
      : OrderType::ASCENDING;
  BoundOrderByNode order1(first_order, OrderByNullType::NULLS_LAST,
                          std::make_unique<BoundReferenceExpression>(
                            conditions[0].GetLHS().GetReturnType(), 0));
  BoundOrderByNode order2(second_order, OrderByNullType::NULLS_LAST,
                          std::make_unique<BoundReferenceExpression>(
                            conditions[1].GetLHS().GetReturnType(), 0));

  // 2. if (op1 ∈ {>, >=}) sort L1 in descending order
  // 3. else if (op1 ∈ {<, <=}) sort L1 in ascending order

  // For the union algorithm, we make a unified table with the keys and the rids
  // as the payload:
  //   X/X', Y/Y', R/R'/Li
  // The first position is the sort key.
  std::vector<LogicalType> types;
  types.emplace_back(order2.expression->GetReturnType());
  types.emplace_back(LogicalType::BIGINT);

  // Sort on the first expression
  auto ref = std::make_unique<BoundReferenceExpression>(
    order1.expression->GetReturnType(), 0U);
  std::vector<BoundOrderByNode> orders;
  orders.emplace_back(order1.type, order1.null_order, std::move(ref));
  // The goal is to make i (from the left table) < j (from the right table),
  // if value[i] and value[j] match the condition 1.
  // Add a column from_left to solve the problem when there exist multiple equal
  // values in l1. If the operator is loose inequality, make t1.from_left (==
  // true) sort BEFORE t2.from_left (== false). Otherwise, make t1.from_left
  // sort (== true) sort AFTER t2.from_left (== false). For example, if t1.time
  // <= t2.time | value     | 1     | 1     | 1     | 1     | | --------- |
  // ----- | ----- | ----- | ----- | | from_left | T(l2) | T(l2) | F(r1) | F(r2)
  // | if t1.time < t2.time | value     | 1     | 1     | 1     | 1     | |
  // --------- | ----- | ----- | ----- | ----- | | from_left | F(r2) | F(r1) |
  // T(l2) | T(l1) | Using this OrderType, if i < j then value[i] (from left
  // table) and value[j] (from right table) match the condition (t1.time <=
  // t2.time or t1.time < t2.time), then from_left will force them into the
  // correct order.
  auto from_left =
    std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true));
  const auto strict1 =
    IEJoinUnion::IsStrictComparison(conditions[0].GetComparisonType());
  orders.emplace_back(!strict1 ? OrderType::DESCENDING : OrderType::ASCENDING,
                      OrderByNullType::ORDER_DEFAULT, std::move(from_left));

  l1 = std::make_unique<SortedTable>(client, orders, types, op, count);

  // 4. if (op2 ∈ {>, >=}) sort L2 in ascending order
  // 5. else if (op2 ∈ {<, <=}) sort L2 in descending order

  // We sort on Y/Y' to obtain the sort keys and the permutation array.
  // For this we just need a two-column table of Y, P
  types.clear();
  types.emplace_back(LogicalType::BIGINT);

  // Sort on the first expression
  orders.clear();
  ref = std::make_unique<BoundReferenceExpression>(
    order2.expression->GetReturnType(), 0U);
  orders.emplace_back(order2.type, order2.null_order, std::move(ref));

  l2 = std::make_unique<SortedTable>(client, orders, types, op, count);
}

}  // namespace duckdb
