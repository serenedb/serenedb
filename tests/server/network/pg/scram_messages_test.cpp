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

#include <array>
#include <cstdint>
#include <string_view>

#include "server/network/auth/credentials.hpp"

// --- md5 password verifier crypto ------------------------------------------

TEST(NetworkPgMd5, VerifierRecognitionAndBuild) {
  // md5<hex> = "md5" + md5(password + username); stored form for user eph_md5,
  // password 'md5pw'.
  const std::string want = "md5d8e52850c67d91f23e0f978386689553";
  EXPECT_TRUE(sdb::network::IsMd5Verifier(want));
  EXPECT_EQ(irs::pg::BuildMd5Verifier("eph_md5", "md5pw"), want);

  EXPECT_FALSE(sdb::network::IsMd5Verifier("plaintext"));
  EXPECT_FALSE(sdb::network::IsMd5Verifier("md5short"));
  EXPECT_FALSE(sdb::network::IsMd5Verifier(
    "md5zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"));  // non-hex
  EXPECT_FALSE(sdb::network::IsMd5Verifier(
    "SCRAM-SHA-256$4096:AAA$BBB:CCC"));  // a scram verifier is not md5
}

TEST(NetworkPgMd5, VerifyCleartext) {
  const std::string stored = irs::pg::BuildMd5Verifier("eph_md5", "md5pw");
  EXPECT_TRUE(
    sdb::network::VerifyCleartextAgainstMd5(stored, "eph_md5", "md5pw"));
  EXPECT_FALSE(
    sdb::network::VerifyCleartextAgainstMd5(stored, "eph_md5", "wrong"));
  EXPECT_FALSE(  // right password, wrong user -> different hash
    sdb::network::VerifyCleartextAgainstMd5(stored, "other", "md5pw"));
}
