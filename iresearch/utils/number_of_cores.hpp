////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstddef>
#include <cstdint>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <utility>

namespace irs {

/// Number of CPU cores available to this process: the host's online CPUs
/// clamped by any cgroup CFS quota, cpuset, affinity and Slurm allocation (so
/// a Docker `--cpus=N` / `--cpuset-cpus` limit is respected, not the host's
/// full core count).
int64_t CountLogicalCores();

/// Combine the host's online CPU count with container limits: a CFS CPU quota
/// in whole cores (rounded up; 0 = no quota) and a cpuset size (0 = none). The
/// result is the most restrictive of the three, clamped to >= 1. Pure +
/// testable; CountLogicalCores() feeds it the tightest quota of the cgroup and
/// Slurm, and the size of the CPU affinity, which the kernel keeps within the
/// cpuset of the cgroup.
int64_t CountLogicalCores(int64_t online, int64_t cfs_quota_cores,
                          int64_t cpuset_cores) noexcept;

/// Physical CPU cores available to this process: the distinct physical cores
/// among the CPUs of its affinity, capped by any CFS quota. With no limits it's
/// the host's physical core count (HT siblings dropped); an affinity pinning
/// sibling pairs collapses to real physical cores.
/// For pools that gain nothing from hyper-threads -- e.g. epoll io reactors.
int64_t CountPhysicalCores();

/// Pure: distinct physical cores (physical_id, core_id) among `allowed` logical
/// cpus (all of `cpu_to_core` when `allowed` is empty), capped by
/// cfs_quota_cores (0 = none), clamped to >= 1. Testable.
int64_t CountPhysicalCores(const irs::containers::FlatHashMap<
                             int64_t, std::pair<int64_t, int64_t>>& cpu_to_core,
                           const irs::containers::FlatHashSet<int64_t>& allowed,
                           int64_t cfs_quota_cores) noexcept;

/// Distinct physical cores among the CPUs of the affinity, whatever a quota
/// allows: a quota limits the time of the threads, not where they run.
int64_t CountCoresOfAffinity();

/// The rank of the CPU that the calling thread runs on, among the CPUs of its
/// affinity: hyper-threads of a core are neighbours, and so are the cores of a
/// socket. 0 where the topology is unknown.
size_t CurrentCpuRank();

/// Pure: the rank of every logical cpu among `allowed` (all of `cpu_to_core`
/// when `allowed` is empty) by its core.
irs::containers::FlatHashMap<int64_t, size_t> RankCpusByCore(
  const irs::containers::FlatHashMap<int64_t, std::pair<int64_t, int64_t>>&
    cpu_to_core,
  const irs::containers::FlatHashSet<int64_t>& allowed);

}  // namespace irs
