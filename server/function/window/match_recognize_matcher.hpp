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

#include <functional>
#include <span>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/function/match_recognize.hpp"

namespace duckdb {

class ClientContext;

//! An instruction of the compiled pattern. A program position names "what to do
//! next", which is what lets the matcher recognise a state it has already
//! explored.
enum class PatternOp : uint8_t {
  SYMBOL,
  SPLIT,
  JUMP,
  ANCHOR,
  MATCH,
};

struct PatternInstruction {
  PatternOp op = PatternOp::MATCH;
  bool excluded = false;
  //! ANCHOR: whether it holds past the partition's last row rather than at its
  //! first
  bool at_end = false;
  //! SYMBOL: the variable to test, and whether it sits inside a {- -}
  idx_t symbol = 0;
  //! SPLIT: where to go first, then where to go if that fails. JUMP: where to
  //! go.
  idx_t target = 0;
  idx_t alternative = 0;
};

//! Decides whether a row can be a given symbol. What that takes is the
//! executor's business.
using SymbolMatcher = std::function<bool(idx_t symbol, idx_t row)>;

//! The pattern as a program the matcher walks
struct PatternProgram {
  //! The memo is one record per instruction per row, so the program has to stay
  //! bounded
  static constexpr idx_t MAX_INSTRUCTIONS = 1 << 20;

  std::vector<PatternInstruction> code;

  //! `limit` rows bound a counted quantifier: a repetition matching `n` rows is
  //! reachable at most `limit / n` times
  void Compile(const MatchRecognizePattern& node, idx_t limit,
               bool excluded = false);
  void Finish() { Emit(PatternOp::MATCH); }

 private:
  idx_t Emit(PatternOp op);
  void Push(const PatternInstruction& instruction);
};

//! How long a walked state stays proof that the search below it is a dead end,
//! which is as long as its conditions answer the same way
enum class PatternMemo : uint8_t {
  //! Conditions read nothing but the row they test, so a dead end stays one for
  //! the whole partition
  PARTITION,
  //! A condition reads MATCH_NUMBER(), which is fixed within an attempt but
  //! differs between them
  ATTEMPT,
  //! A condition navigates the match, so a state's answer depends on the rows
  //! matched before it
  HISTORY,
};

//! Walks the compiled program depth first, preferring the branch a greedy
//! quantifier wants, and stops at the first way through - the match the
//! standard asks for.
//!
//! Memoisation: an (instruction, row) pair that was explored once and led to no
//! match cannot lead to one later, so it is never explored again. That is what
//! keeps the search polynomial where plain backtracking is exponential, and it
//! holds only while the conditions answer the same way each time that pair is
//! reached (see PatternMemo).
//!
//! Under HISTORY they do not, and what is left is cycle detection: a walk may
//! not reach the same instruction twice without matching a row in between,
//! because everything it could do the second time it already did the first.
//! That is a property of the path walked rather than of the search, so the
//! marks live in an undo log - resuming an alternative restores the marks the
//! path that reached it had taken, and matching a row opens a scope the marks
//! left behind cannot answer for.
struct PatternMatcher {
  PatternMatcher(ClientContext& context, const PatternProgram& program,
                 const SymbolMatcher& symbol_matches,
                 std::span<idx_t> classifiers, std::span<uint8_t> excluded_rows,
                 PatternMemo memo);

  //! Anchors and row offsets only hold within one partition, so no record is
  //! carried over
  void BeginPartition();

  //! Match starting at `start`, within the partition [`partition_start`,
  //! `input_size`)
  bool Match(idx_t start, idx_t partition_start, idx_t input_size);

  //! One past the last row of the match, valid after Match() returned true
  idx_t match_end = 0;

 private:
  //! A state still to be walked, with the scope that reached it and the marks
  //! taken by then
  struct PendingState {
    idx_t pc;
    idx_t offset;
    idx_t scope;
    idx_t trail_size;
  };

  //! What a mark said before the walk overwrote it, so that backtracking can
  //! put it back
  struct HistoryMark {
    idx_t pc;
    idx_t scope;
  };

  //! Record that this state is being walked, or report that it already was
  bool Visit(idx_t pc, idx_t offset, idx_t walk);
  //! Retire every record taken so far
  void NextEpoch();
  //! Open the stretch of the walk that starts where the last row was matched.
  //! Scope 0 is the one no mark was ever taken in, and a 64 bit counter never
  //! comes back round to a scope still in use.
  //! Open the stretch of the walk that starts where the last row was matched
  idx_t NextScope() {
    return memo == PatternMemo::HISTORY ? ++history_scope : 0;
  }
  //! Put the marks back the way the path being resumed left them
  void UnwindHistory(idx_t trail_size);
  void ClearExplored() { memset(explored.get(), 0, explored_size); }

  //! How many instructions the walk takes between two checks for a cancelled
  //! query
  static constexpr idx_t INTERRUPT_INTERVAL = 4096;

  //! How many states one match may explore, which is the setting, and never
  //! less than what a search that never explores a state twice would take over
  //! `rows` rows
  idx_t StateLimit(idx_t rows) const;

  ClientContext& context;
  const PatternProgram& program;
  const SymbolMatcher& symbol_matches;
  std::span<idx_t> classifiers;
  std::span<uint8_t> excluded_rows;
  PatternMemo memo;
  //! Records matching this belong to the current partition or attempt
  uint8_t epoch = 0;
  idx_t row_count;
  idx_t steps = 0;
  //! The states this match explored, and how many of them it may (0 = as many
  //! as it takes)
  idx_t states = 0;
  idx_t max_states = 0;
  //! One record per (instruction, row): the epoch in which that state was
  //! walked
  AllocatedData explored;
  idx_t explored_size = 0;
  //! One mark per instruction, naming the scope the walk last visited it in. No
  //! row is matched within a scope, so every state it marks sits at the same
  //! row.
  std::vector<idx_t> history_marks;
  idx_t history_scope = 0;
  irs::TrackedVector<HistoryMark> history_trail;
  //! The records this attempt wrote into the partition-wide memo, undone if it
  //! finds a match
  irs::TrackedVector<idx_t> attempt_marks;
  irs::TrackedVector<PendingState> pending;
};

}  // namespace duckdb
