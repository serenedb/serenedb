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

#include "iresearch/io/buffer/temporary_memory_manager.hpp"

#include <absl/algorithm/container.h>

#include <cmath>
#include <map>
#include <set>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/session_memory.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"

namespace duckdb {

TemporaryMemoryState::TemporaryMemoryState(
  TemporaryMemoryManager& temporary_memory_manager_p,
  TemporaryMemoryLevel& session_p, idx_t minimum_reservation_p)
  : temporary_memory_manager(temporary_memory_manager_p),
    session(session_p),
    remaining_size(0),
    minimum_reservation(minimum_reservation_p),
    reservation(0),
    materialization_penalty(1) {}

TemporaryMemoryState::~TemporaryMemoryState() {
  temporary_memory_manager.Unregister(*this);
}

void TemporaryMemoryState::SetRemainingSize(idx_t new_remaining_size) {
  const absl::MutexLock guard(temporary_memory_manager.lock);
  temporary_memory_manager.SetRemainingSize(*this, new_remaining_size);
}

void TemporaryMemoryState::SetRemainingSizeAndUpdateReservation(
  ClientContext& context, idx_t new_remaining_size) {
  D_ASSERT(new_remaining_size != 0);  // Use SetZero instead
  const absl::MutexLock guard(temporary_memory_manager.lock);
  temporary_memory_manager.SetRemainingSize(*this, new_remaining_size);
  temporary_memory_manager.UpdateState(context, *this);
}

bool TemporaryMemoryState::RaiseReservation(ClientContext& context,
                                            const idx_t wanted) {
  const absl::MutexLock guard(temporary_memory_manager.lock);
  if (reservation < wanted) {
    temporary_memory_manager.SetRemainingSize(
      *this, std::max<idx_t>(remaining_size, wanted));
    temporary_memory_manager.UpdateState(context, *this);
  }
  return reservation >= wanted;
}

void TemporaryMemoryState::AskFor(ClientContext& context, const idx_t wanted) {
  D_ASSERT(wanted != 0);
  const absl::MutexLock guard(temporary_memory_manager.lock);
  temporary_memory_manager.AskFor(context, *this, wanted);
}

void TemporaryMemoryState::SetZero() {
  const absl::MutexLock guard(temporary_memory_manager.lock);
  temporary_memory_manager.SetRemainingSize(*this, 0);
  temporary_memory_manager.SetReservation(*this, 0);
}

idx_t TemporaryMemoryState::GetRemainingSize() const { return remaining_size; }

void TemporaryMemoryState::SetMinimumReservation(
  idx_t new_minimum_reservation) {
  minimum_reservation = new_minimum_reservation;
}

idx_t TemporaryMemoryState::GetMinimumReservation() const {
  return minimum_reservation;
}

void TemporaryMemoryState::UpdateReservation(ClientContext& context) {
  const absl::MutexLock guard(temporary_memory_manager.lock);
  temporary_memory_manager.UpdateState(context, *this);
}

idx_t TemporaryMemoryState::GetReservation() const { return reservation; }

idx_t TemporaryMemoryState::GetFairShare(ClientContext& context,
                                         const idx_t competitors) {
  auto& manager = temporary_memory_manager;
  const absl::MutexLock guard(manager.lock);
  manager.UpdateConfiguration(context);
  idx_t share = DConstants::INVALID_INDEX;
  for (const auto* level : {&manager.process, &session}) {
    share =
      std::min(share, manager.MaximumReservation(*level, *this) /
                        std::max(competitors, level->active_states.size()));
  }
  return share;
}

void TemporaryMemoryState::SetMaterializationPenalty(
  idx_t new_materialization_penalty) {
  const absl::MutexLock guard(temporary_memory_manager.lock);
  materialization_penalty = new_materialization_penalty;
}

idx_t TemporaryMemoryState::GetMaterializationPenalty() const {
  return materialization_penalty;
}

TemporaryMemoryManager::TemporaryMemoryManager(const SharedBudget& root)
  : process(root) {}

idx_t TemporaryMemoryManager::DefaultMinimumReservation(
  idx_t memory_limit) const {
  return std::min(num_threads * MINIMUM_RESERVATION_PER_STATE_PER_THREAD,
                  memory_limit / MINIMUM_RESERVATION_MEMORY_LIMIT_DIVISOR);
}

void TemporaryMemoryManager::Unregister(
  TemporaryMemoryState& temporary_memory_state) {
  const absl::MutexLock guard(lock);

  SetReservation(temporary_memory_state, 0);
  SetRemainingSize(temporary_memory_state, 0);
  for (auto* level : {&process, &temporary_memory_state.session}) {
    level->active_states.erase(temporary_memory_state);
    Verify(*level);
  }
}

void TemporaryMemoryManager::UpdateConfiguration(ClientContext& context) {
  auto& buffer_manager = BufferManager::GetBufferManager(context);

  for (auto* level : {&process, &context.memory->temporary}) {
    level->memory_limit = LossyNumericCast<idx_t>(
      MAXIMUM_MEMORY_LIMIT_RATIO * static_cast<double>(level->budget.Limit()));
  }
  has_temporary_directory = buffer_manager.HasTemporaryDirectory();
  num_threads = TaskScheduler::QueryThreads(context);
  query_max_memory = buffer_manager.GetOperatorMemoryLimit();
}

TemporaryMemoryManager& TemporaryMemoryManager::Get(ClientContext& context) {
  return BufferManager::GetBufferManager(context).GetTemporaryMemoryManager();
}

std::unique_ptr<TemporaryMemoryState> TemporaryMemoryManager::Register(
  ClientContext& context) {
  const absl::MutexLock guard(lock);
  UpdateConfiguration(context);

  auto& session = context.memory->temporary;
  auto result = std::unique_ptr<TemporaryMemoryState>(
    new TemporaryMemoryState(*this, session,
                             DefaultMinimumReservation(std::min(
                               process.memory_limit, session.memory_limit))));
  SetRemainingSize(*result, result->GetMinimumReservation());
  SetReservation(*result, result->GetMinimumReservation());
  for (auto* level : {&process, &session}) {
    level->active_states.insert(*result);
    Verify(*level);
  }
  return result;
}

idx_t TemporaryMemoryManager::MaximumReservation(
  const TemporaryMemoryLevel& level,
  const TemporaryMemoryState& temporary_memory_state) const {
  const auto others =
    level.reservation - temporary_memory_state.GetReservation();
  const auto free_memory =
    level.memory_limit > others ? level.memory_limit - others : 0;
  return std::min(query_max_memory,
                  LossyNumericCast<idx_t>(MAXIMUM_FREE_MEMORY_RATIO *
                                          static_cast<double>(free_memory)));
}

idx_t TemporaryMemoryManager::GetMemoryLimit(ClientContext& context) {
  const absl::MutexLock guard(lock);
  UpdateConfiguration(context);
  return std::min(process.memory_limit, context.memory->temporary.memory_limit);
}

void TemporaryMemoryManager::UpdateState(
  ClientContext& context, TemporaryMemoryState& temporary_memory_state) {
  UpdateConfiguration(context);

  // The lower bound for the reservation of this state is either the minimum
  // reservation or the remaining size
  const auto lower_bound =
    std::min(temporary_memory_state.GetMinimumReservation(),
             temporary_memory_state.GetRemainingSize());

  if (temporary_memory_state.GetRemainingSize() == 0) {
    // Sometimes set to 0 to denote end of state (before actually deleting the
    // state)
    SetReservation(temporary_memory_state, 0);
  } else if (SDB_FAILURE_ARMED("force_external")) {
    // We're forcing external processing. Give it the minimum
    SetReservation(temporary_memory_state, lower_bound);
  } else if (!has_temporary_directory) {
    // We cannot offload, so we cannot limit memory usage. Set reservation equal
    // to the remaining size
    SetReservation(temporary_memory_state,
                   temporary_memory_state.GetRemainingSize());
  } else {
    auto new_reservation =
      LevelReservation(process, temporary_memory_state, lower_bound);
    const auto& session = temporary_memory_state.session;
    if (session.memory_limit < process.memory_limit) {
      new_reservation = std::min(
        new_reservation,
        LevelReservation(session, temporary_memory_state, lower_bound));
    }
    SetReservation(temporary_memory_state, new_reservation);
  }

  Verify(process);
  Verify(temporary_memory_state.session);
}

void TemporaryMemoryManager::AskFor(
  ClientContext& context, TemporaryMemoryState& temporary_memory_state,
  const idx_t wanted) {
  UpdateConfiguration(context);
  auto within_limit = wanted;
  auto left_by_others = wanted;
  if (has_temporary_directory) {
    for (const auto* level : {&process, &temporary_memory_state.session}) {
      const auto others =
        level->remaining_size - temporary_memory_state.GetRemainingSize();
      within_limit = std::min(within_limit, level->memory_limit);
      left_by_others =
        std::min(left_by_others,
                 level->memory_limit - std::min(level->memory_limit, others));
    }
  }
  SetRemainingSize(temporary_memory_state, within_limit);
  UpdateState(context, temporary_memory_state);
  if (left_by_others < within_limit &&
      MAXIMUM_FREE_MEMORY_RATIO * static_cast<double>(left_by_others) >
        static_cast<double>(temporary_memory_state.GetReservation())) {
    SetRemainingSize(temporary_memory_state, left_by_others);
    UpdateState(context, temporary_memory_state);
  }
}

idx_t TemporaryMemoryManager::LevelReservation(
  const TemporaryMemoryLevel& level,
  const TemporaryMemoryState& temporary_memory_state, idx_t lower_bound) const {
  const auto reserved_by_others =
    level.reservation - temporary_memory_state.GetReservation();
  if (reserved_by_others + lower_bound >= level.memory_limit) {
    // We overshot. Set reservation equal to the minimum
    return lower_bound;
  } else {
    // The upper bound for the reservation of this state is the minimum of:
    // 1. Remaining size of the state
    // 2. The max memory per query
    // 3. MAXIMUM_FREE_MEMORY_RATIO * free memory
    const auto upper_bound =
      std::min(temporary_memory_state.GetRemainingSize(),
               MaximumReservation(level, temporary_memory_state));

    idx_t new_reservation;
    if (lower_bound >= upper_bound) {
      new_reservation = lower_bound;
    } else {
      new_reservation =
        level.remaining_size > level.memory_limit
          ? std::min(query_max_memory,
                     ComputeReservation(level, temporary_memory_state))
          : upper_bound;
    }

    return new_reservation;
  }
}

void TemporaryMemoryManager::SetRemainingSize(
  TemporaryMemoryState& temporary_memory_state, idx_t new_remaining_size) {
  const auto old_remaining_size = temporary_memory_state.GetRemainingSize();
  temporary_memory_state.remaining_size =
    std::min(new_remaining_size, MAXIMUM_REMAINING_SIZE);
  for (auto* level : {&process, &temporary_memory_state.session}) {
    D_ASSERT(level->remaining_size >= old_remaining_size);
    level->remaining_size -= old_remaining_size;
    level->remaining_size += temporary_memory_state.GetRemainingSize();
  }
}

void TemporaryMemoryManager::SetReservation(
  TemporaryMemoryState& temporary_memory_state, idx_t new_reservation) {
  const auto old_reservation = temporary_memory_state.GetReservation();
  temporary_memory_state.reservation = new_reservation;
  for (auto* level : {&process, &temporary_memory_state.session}) {
    D_ASSERT(level->reservation >= old_reservation);
    level->reservation -= old_reservation;
    level->reservation += new_reservation;
  }
}

static idx_t ComputeInitialReservation(
  const TemporaryMemoryState& temporary_memory_state) {
  // Maximum of minimum reservation and the current reservation
  auto result = std::max(temporary_memory_state.GetMinimumReservation(),
                         temporary_memory_state.GetReservation());
  // Bounded by the remaining size
  result = std::min(result, temporary_memory_state.GetRemainingSize());
  // At least 1
  return std::max<idx_t>(result, 1);
}

static void ComputeDerivatives(
  std::span<const std::reference_wrapper<const TemporaryMemoryState>> states,
  std::span<const idx_t> res, std::span<double> der, const idx_t n) {
  // Cost function takes "throughput" (reservation / size) of each operator as
  // its principal input
  double log_throughput_prod = 0;
  double mat_cost = 0;
  for (idx_t i = 0; i < n; i++) {
    auto& state = states[i].get();
    const auto resd = static_cast<double>(res[i]);
    const auto sizd =
      static_cast<double>(std::max<idx_t>(state.GetRemainingSize(), 1));
    const auto pend = static_cast<double>(state.GetMaterializationPenalty());
    D_ASSERT(resd > 0);
    D_ASSERT(resd <= sizd);
    const auto throughput = resd / sizd;
    log_throughput_prod += std::log(throughput);
    mat_cost +=
      pend * (1 - throughput);  // Materialization cost: sum of (1 - throughput)
  }
  const double nd = static_cast<double>(n);  // n as double for convenience
  const double throughput_geomean = std::exp(log_throughput_prod / nd);
  const double tp_mult =
    1 - throughput_geomean;  // Throughput multiplier: 1 - geomean throughputs

  // Cost function: materialization cost * (1 - throughput multiplier), but we
  // don't actually need to compute it here. We need to compute the derivative
  // with respect to every reservation, stored in "der" Just use
  // https://www.derivative-calculator.net with this (n = 3) to see what's going
  // on (3 -
  // (a_1/s_1)-(a_2/s_2)-(a_3/s_3))*(1-((a_1/s_1)*(a_2/s_2)*(a_3/s_3))^(1/3))
  const double intermediate = -(throughput_geomean * mat_cost) / nd;
  for (idx_t i = 0; i < n; i++) {
    auto& state = states[i].get();
    const auto resd = static_cast<double>(res[i]);
    const auto sizd =
      static_cast<double>(std::max<idx_t>(state.GetRemainingSize(), 1));
    const auto pend = static_cast<double>(state.GetMaterializationPenalty());
    der[i] = intermediate / resd - pend * tp_mult / sizd;
  }
}

namespace {

class ReservationCandidates {
 public:
  ReservationCandidates(
    std::span<const std::reference_wrapper<const TemporaryMemoryState>>
      states_p,
    std::span<idx_t> res_p)
    : states(states_p),
      res(res_p),
      state_group(states_p.size()),
      count(static_cast<double>(states_p.size())) {
    std::map<std::pair<idx_t, idx_t>, idx_t> group_index;
    for (idx_t i = 0; i < states.size(); i++) {
      AddToSums(i, 1);
      auto& state = states[i].get();
      if (res[i] >= state.GetRemainingSize()) {
        continue;
      }
      auto entry =
        group_index.emplace(std::make_pair(state.GetRemainingSize(),
                                           state.GetMaterializationPenalty()),
                            groups.size());
      if (entry.second) {
        groups.push_back({Size(i), Penalty(i), {}, {}});
      }
      state_group[i] = entry.first->second;
      groups[state_group[i]].by_reservation.emplace(res[i], i);
      groups[state_group[i]].by_index.insert(i);
      if (state.GetMaterializationPenalty() != 0) {
        penalized_candidates++;
      }
    }
  }

  optional_idx LowestDerivative() const {
    const double throughput_geomean = std::exp(log_throughput_sum / count);
    const double tp_mult = 1 - throughput_geomean;
    const double intermediate =
      -(throughput_geomean *
        (penalized_candidates == 0 ? 0.0 : materialization_cost)) /
      count;
    optional_idx result;
    double lowest = 0;
    for (auto& group : groups) {
      if (group.by_index.empty()) {
        continue;
      }
      const auto i = intermediate < 0 ? group.by_reservation.begin()->second
                                      : *group.by_index.begin();
      const auto derivative = intermediate / static_cast<double>(res[i]) -
                              group.penalty * tp_mult / group.size;
      if (!result.IsValid() || derivative < lowest ||
          (derivative == lowest && i < result.GetIndex())) {
        result = i;
        lowest = derivative;
      }
    }
    return result;
  }

  void Grow(idx_t i, idx_t delta) {
    auto& group = groups[state_group[i]];
    group.by_reservation.erase(std::make_pair(res[i], i));
    AddToSums(i, -1);
    res[i] += delta;
    AddToSums(i, 1);
    if (res[i] < states[i].get().GetRemainingSize()) {
      group.by_reservation.emplace(res[i], i);
    } else {
      group.by_index.erase(i);
      if (states[i].get().GetMaterializationPenalty() != 0) {
        penalized_candidates--;
      }
    }
  }

 private:
  struct Group {
    double size;
    double penalty;
    std::set<std::pair<idx_t, idx_t>> by_reservation;
    std::set<idx_t> by_index;
  };

  double Size(idx_t i) const {
    return static_cast<double>(
      std::max<idx_t>(states[i].get().GetRemainingSize(), 1));
  }

  double Penalty(idx_t i) const {
    return static_cast<double>(states[i].get().GetMaterializationPenalty());
  }

  void AddToSums(idx_t i, double sign) {
    const auto throughput = static_cast<double>(res[i]) / Size(i);
    log_throughput_sum += sign * std::log(throughput);
    materialization_cost += sign * Penalty(i) * (1 - throughput);
  }

  std::span<const std::reference_wrapper<const TemporaryMemoryState>> states;
  std::span<idx_t> res;
  std::vector<idx_t> state_group;
  std::vector<Group> groups;
  const double count;
  double log_throughput_sum = 0;
  double materialization_cost = 0;
  idx_t penalized_candidates = 0;
};

}  // namespace

idx_t TemporaryMemoryManager::ComputeReservation(
  const TemporaryMemoryLevel& level,
  const TemporaryMemoryState& temporary_memory_state) const {
  static constexpr idx_t OPTIMIZATION_ITERATIONS_MULTIPLIER = 5;

  // Use vectors for ease
  optional_idx state_index;
  std::vector<std::reference_wrapper<const TemporaryMemoryState>> states;
  std::vector<idx_t> res;
  std::vector<double> der;
  idx_t sum_of_initial_res = 0;

  idx_t i = 0;
  for (auto& state : level.active_states) {
    const auto initial_reservation = ComputeInitialReservation(state);
    sum_of_initial_res += initial_reservation;
    if (RefersToSameObject(state.get(), temporary_memory_state)) {
      state_index = i;
    } else if (initial_reservation >= state.get().GetRemainingSize()) {
      continue;
    }
    states.emplace_back(state);
    res.push_back(initial_reservation);
    der.push_back(NumericLimits<double>::Maximum());
    i++;
  }
  const idx_t n = i;

  if (sum_of_initial_res >= level.memory_limit) {
    return res[state_index.GetIndex()];
  }
  const auto free_memory = level.memory_limit - sum_of_initial_res;

  // Distribute memory in OPTIMIZATION_ITERATIONS
  idx_t remaining_memory = free_memory;
  const idx_t optimization_iterations = OPTIMIZATION_ITERATIONS_MULTIPLIER * n;
  ReservationCandidates candidates(states, res);
  for (idx_t opt_idx = 0;
       opt_idx < optimization_iterations && remaining_memory > 0; opt_idx++) {
    const auto lowest = candidates.LowestDerivative();
    if (!lowest.IsValid()) {
      break;
    }
    const auto min_idx = lowest.GetIndex();
    auto& min_state = states[min_idx].get();

    // This is how much memory we will distribute in this round
    const auto iter_memory = ExactNumericCast<idx_t>(
      std::ceil(static_cast<double>(remaining_memory) /
                static_cast<double>(optimization_iterations - opt_idx)));

    // Compute how much we can add
    const auto state_room = min_state.GetRemainingSize() - res[min_idx];
    const auto delta = std::min(iter_memory, state_room);
    D_ASSERT(delta <= remaining_memory);

    // Update counts
    candidates.Grow(min_idx, delta);
    remaining_memory -= delta;

    // If we aren't able to assign the remaining memory to the lowest-derivative
    // state in the last iteration, we'll exit this loop without assigning all
    // free memory. This adds another iteration
    if (opt_idx == optimization_iterations - 1 && delta < iter_memory) {
      opt_idx--;
    }
  }

  // We computed how the memory should be assigned to the states,
  // but we did not yet take into account the upper bound of
  // MAXIMUM_FREE_MEMORY_RATIO * free_memory. We don't simply bound this state's
  // reservation because order matters, and this function is called in arbitrary
  // order for all active states. So, we order the states by derivative (as if
  // they got the max reservation), and assign the states with the lowest
  // derivate first. This way, order does not matter _as much_, and the "best"
  // states will _likely_ get more memory
  std::vector<idx_t> idxs(n, 0);
  std::vector<idx_t> max_res(n, 0);
  for (i = 0; i < n; i++) {
    idxs[i] = i;
    max_res[i] = states[i].get().GetRemainingSize() - 1;
  }
  ComputeDerivatives(states, max_res, der, n);
  absl::c_sort(idxs, [&](const idx_t& lhs, const idx_t& rhs) {
    return der[lhs] < der[rhs];
  });

  // Loop through sorted indices until we encounter the state index
  remaining_memory = free_memory;
  for (const auto idx : idxs) {
    auto& state = states[idx].get();
    D_ASSERT(res[idx] <= state.GetRemainingSize());
    const auto initial_state_reservation = ComputeInitialReservation(state);
    // Bound by the ratio
    const auto state_remaining = initial_state_reservation + remaining_memory;
    auto upper_bound = LossyNumericCast<idx_t>(
      MAXIMUM_FREE_MEMORY_RATIO * static_cast<double>(state_remaining));
    // Or bound by leaving a number of minimum reservations for other states
    auto num_other_states = std::min(MAXIMUM_REMAINING_STATE_RESERVATIONS,
                                     sessions.load(std::memory_order_relaxed));
    num_other_states =
      std::max(num_other_states, MINIMUM_REMAINING_STATE_RESERVATIONS);
    upper_bound =
      std::min(upper_bound, num_other_states *
                              DefaultMinimumReservation(level.memory_limit));
    auto state_reservation = std::min(res[idx], upper_bound);
    // But make sure it's never less than the initial reservation
    state_reservation = std::max(state_reservation, initial_state_reservation);
    // If this is the current state, we can just return
    if (idx == state_index.GetIndex()) {
      return state_reservation;
    }
    // Decrement the remaining memory
    const auto delta = state_reservation - initial_state_reservation;
    remaining_memory -= delta;
  }

  // We cannot have gotten through the loop above without finding the current
  // state
  throw InternalException(
    "Did not find state_index in ComputeOptimalReservation");
}

void TemporaryMemoryManager::Verify(const TemporaryMemoryLevel& level) {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  idx_t total_reservation = 0;
  idx_t total_remaining_size = 0;
  for (auto& active_state : level.active_states) {
    total_reservation += active_state.get().GetReservation();
    total_remaining_size += active_state.get().GetRemainingSize();
  }
  D_ASSERT(total_reservation == level.reservation);
  D_ASSERT(total_remaining_size == level.remaining_size);
#endif
}

}  // namespace duckdb
