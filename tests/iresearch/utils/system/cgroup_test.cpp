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

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <string_view>

#include "iresearch/utils/system/cgroup.hpp"
#include "tests/iresearch/utils/system/environment.hpp"

namespace {

class CgroupTest : public ::testing::Test {
 protected:
  void Membership(std::string_view lines) const {
    _directory.Write("membership", lines);
  }

  void Limit(const std::string& path, std::string_view text) const {
    _directory.Write("mount/" + path, text);
  }

  int64_t CpuQuota() const { return irs::CgroupCpuQuota(Paths()); }

  int64_t MemoryLimit() const { return irs::CgroupMemoryLimit(Paths()); }

 private:
  irs::CgroupPaths Paths() const {
    return {
      .membership = _directory.Path("membership"),
      .mount = _directory.Path("mount"),
    };
  }

  irs::cloud::test::Directory _directory;
};

TEST_F(CgroupTest, NoCgroup) {
  EXPECT_EQ(CpuQuota(), 0);
  EXPECT_EQ(MemoryLimit(), 0);
}

TEST_F(CgroupTest, NoLimit) {
  Membership("0::/system.slice/serened.service\n");
  Limit("system.slice/serened.service/cpu.max", "max 100000\n");
  Limit("system.slice/serened.service/memory.max", "max\n");
  EXPECT_EQ(CpuQuota(), 0);
  EXPECT_EQ(MemoryLimit(), 0);
}

TEST_F(CgroupTest, OwnLimit) {
  Membership("0::/system.slice/serened.service\n");
  Limit("system.slice/serened.service/cpu.max", "200000 100000\n");
  Limit("system.slice/serened.service/memory.max", "8589934592\n");
  EXPECT_EQ(CpuQuota(), 2);
  EXPECT_EQ(MemoryLimit(), int64_t{8} << 30);
}

TEST_F(CgroupTest, QuotaRoundsUp) {
  Membership("0::/a\n");
  Limit("a/cpu.max", "50000 100000\n");
  EXPECT_EQ(CpuQuota(), 1);
  Limit("a/cpu.max", "150000 100000\n");
  EXPECT_EQ(CpuQuota(), 2);
  Limit("a/cpu.max", "9223372036854775807 100000\n");
  EXPECT_EQ(CpuQuota(), 92233720368548);
}

TEST_F(CgroupTest, TightestOfEveryLevel) {
  Membership("0::/pods/pod/server\n");
  Limit("pods/cpu.max", "1600000 100000\n");
  Limit("pods/pod/cpu.max", "300000 100000\n");
  Limit("pods/pod/server/cpu.max", "400000 100000\n");
  Limit("pods/memory.max", "1000\n");
  Limit("pods/pod/memory.max", "max\n");
  Limit("pods/pod/server/memory.max", "2000\n");
  EXPECT_EQ(CpuQuota(), 3);
  EXPECT_EQ(MemoryLimit(), 1000);
}

TEST_F(CgroupTest, ContainerRoot) {
  Limit("cpu.max", "400000 100000\n");
  Limit("memory.max", "4096\n");
  for (const std::string_view membership :
       {"0::/\n", "0::/docker/0123456789ab\n", "0::/../../other\n"}) {
    Membership(membership);
    EXPECT_EQ(CpuQuota(), 4) << membership;
    EXPECT_EQ(MemoryLimit(), 4096) << membership;
  }
}

TEST_F(CgroupTest, VersionOne) {
  Membership(
    "12:cpuset:/docker/box\n"
    "4:memory:/docker/box\n"
    "3:cpu,cpuacct:/docker/box\n"
    "1:name=systemd:/docker/box\n");
  Limit("cpu/docker/box/cpu.cfs_quota_us", "-1\n");
  Limit("cpu/docker/box/cpu.cfs_period_us", "100000\n");
  EXPECT_EQ(CpuQuota(), 0);
  Limit("cpu/docker/cpu.cfs_quota_us", "250000\n");
  Limit("cpu/docker/cpu.cfs_period_us", "100000\n");
  EXPECT_EQ(CpuQuota(), 3);
  Limit("cpu,cpuacct/docker/box/cpu.cfs_quota_us", "100000\n");
  Limit("cpu,cpuacct/docker/box/cpu.cfs_period_us", "100000\n");
  EXPECT_EQ(CpuQuota(), 1);
  Limit("memory/memory.limit_in_bytes", "9223372036854771712\n");
  EXPECT_EQ(MemoryLimit(), 9223372036854771712);
  Limit("memory/docker/box/memory.limit_in_bytes", "4096\n");
  EXPECT_EQ(MemoryLimit(), 4096);
}

TEST_F(CgroupTest, Malformed) {
  Limit("cpu.max", "100000");
  Limit("a/cpu.max", "\n");
  Limit("b/cpu.max", "100000 0\n");
  Limit("c/memory.max", "many\n");
  for (const std::string_view membership :
       {"", "\n", "0:/a\n", "junk", "0::a\n", "0::/a\n", "0::/b\n",
        "0::/c\n"}) {
    Membership(membership);
    EXPECT_EQ(CpuQuota(), 0) << membership;
    EXPECT_EQ(MemoryLimit(), 0) << membership;
  }
}

}  // namespace
