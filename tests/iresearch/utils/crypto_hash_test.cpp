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

#include <sys/mman.h>
#include <unistd.h>

#include <cstddef>
#include <cstdint>
#include <iresearch/utils/crypto_hash.hpp>
#include <iresearch/utils/multi_buffer_hash.hpp>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "gtest/gtest.h"

namespace {

template<typename Hash>
irs::Digest<Hash::kDigestSize> HashOne(std::string_view message) {
  Hash hash;
  hash.Update(message);
  return hash.Finish();
}

template<typename Hash>
std::string Hex(std::string_view message) {
  const auto hex = irs::ToHex(HashOne<Hash>(message));
  return {hex.data(), hex.size()};
}

template<typename Hash>
void ExpectEachMatches(
  void (*hash_each)(std::span<const std::string_view>,
                    std::span<irs::Digest<Hash::kDigestSize>>),
  const std::vector<std::string_view>& messages) {
  std::vector<irs::Digest<Hash::kDigestSize>> digests(messages.size());
  hash_each(messages, digests);
  for (size_t i = 0; i < messages.size(); ++i) {
    EXPECT_EQ(digests[i], HashOne<Hash>(messages[i]))
      << "message " << i << " of " << messages.size() << ", "
      << messages[i].size() << " bytes";
  }
}

void ExpectAllMatch(const std::vector<std::string_view>& messages) {
  ExpectEachMatches<irs::Md5>(&irs::Md5::HashEach, messages);
  ExpectEachMatches<irs::Md5>(&irs::multi_buffer::Md5Baseline, messages);
  ExpectEachMatches<irs::Sha1>(&irs::Sha1::HashEach, messages);
  ExpectEachMatches<irs::Sha256>(&irs::Sha256::HashEach, messages);
}

std::string RandomBytes(size_t size, std::mt19937_64& random) {
  std::string bytes(size, '\0');
  for (auto& byte : bytes) {
    byte = static_cast<char>(random());
  }
  return bytes;
}

TEST(crypto_hash_test, known_answers) {
  EXPECT_EQ(Hex<irs::Md5>(""), "d41d8cd98f00b204e9800998ecf8427e");
  EXPECT_EQ(Hex<irs::Md5>("abc"), "900150983cd24fb0d6963f7d28e17f72");
  EXPECT_EQ(Hex<irs::Sha1>("abc"), "a9993e364706816aba3e25717850c26c9cd0d89d");
  EXPECT_EQ(Hex<irs::Sha256>("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

TEST(crypto_hash_test, hmac_known_answers) {
  const auto md5 = [](std::string_view key, std::string_view message) {
    const auto hex = irs::ToHex(irs::HmacMd5(irs::AsBytes(key), message));
    return std::string{hex.data(), hex.size()};
  };
  const auto sha256 = [](std::string_view key, std::string_view message) {
    const auto hex = irs::ToHex(irs::HmacSha256(irs::AsBytes(key), message));
    return std::string{hex.data(), hex.size()};
  };
  constexpr std::string_view kLongKeyMessage =
    "Test Using Larger Than Block-Size Key - Hash Key First";
  EXPECT_EQ(md5("", ""), "74e6f7298a9c2d168935f58c001bad88");
  EXPECT_EQ(md5(std::string(16, '\x0b'), "Hi There"),
            "9294727a3638bb1c13f48ef8158bfc9d");
  EXPECT_EQ(md5("Jefe", "what do ya want for nothing?"),
            "750c783e6ab0b503eaa86e310a5db738");
  EXPECT_EQ(md5(std::string(80, '\xaa'), kLongKeyMessage),
            "6b1ab7fe4bd7bf8f0b62e6ce61b9d0cd");
  EXPECT_EQ(sha256("", ""),
            "b613679a0814d9ec772f95d778c35fc5ff1697c493715653c6c712144292c5ad");
  EXPECT_EQ(sha256(std::string(20, '\x0b'), "Hi There"),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7");
  EXPECT_EQ(sha256("Jefe", "what do ya want for nothing?"),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
  EXPECT_EQ(sha256(std::string(131, '\xaa'), kLongKeyMessage),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54");
}

TEST(crypto_hash_test, update_in_pieces) {
  const std::string message(1000, 'x');
  irs::Sha256 hash;
  hash.Update(std::string_view{message}.substr(0, 1));
  hash.Update(std::string_view{message}.substr(1, 63));
  hash.Update(std::string_view{message}.substr(64));
  EXPECT_EQ(hash.Finish(), HashOne<irs::Sha256>(message));
}

TEST(crypto_hash_test, every_length_in_one_batch) {
  std::mt19937_64 random{42};
  const auto bytes = RandomBytes(300, random);
  std::vector<std::string_view> messages;
  for (size_t size = 0; size <= bytes.size(); ++size) {
    messages.emplace_back(bytes.data(), size);
  }
  ExpectAllMatch(messages);
}

TEST(crypto_hash_test, every_batch_size) {
  std::mt19937_64 random{7};
  const auto bytes = RandomBytes(4096, random);
  for (size_t count = 0; count <= 70; ++count) {
    std::vector<std::string_view> messages;
    for (size_t i = 0; i < count; ++i) {
      const size_t size = random() % 200;
      messages.emplace_back(bytes.data() + random() % (bytes.size() - size),
                            size);
    }
    ExpectAllMatch(messages);
  }
}

TEST(crypto_hash_test, long_and_short_messages_together) {
  std::mt19937_64 random{11};
  const auto bytes = RandomBytes(1 << 20, random);
  std::vector<std::string_view> messages;
  for (const size_t size : {size_t{1} << 20, size_t{0}, size_t{4097}, size_t{3},
                            size_t{65535}, size_t{56}, size_t{1} << 19}) {
    messages.emplace_back(bytes.data(), size);
  }
  ExpectAllMatch(messages);
}

TEST(crypto_hash_test, messages_at_the_end_of_a_page) {
  const auto page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
  void* memory = mmap(nullptr, 2 * page, PROT_READ | PROT_WRITE,
                      MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  ASSERT_NE(memory, MAP_FAILED);
  auto* first = static_cast<char*>(memory);
  ASSERT_EQ(mprotect(first + page, page, PROT_NONE), 0);
  std::mt19937_64 random{3};
  const auto bytes = RandomBytes(page, random);
  std::copy(bytes.begin(), bytes.end(), first);
  const char* end = first + page;
  std::vector<std::string_view> messages;
  for (size_t size = 0; size <= 300; ++size) {
    messages.emplace_back(end - size, size);
  }
  ExpectAllMatch(messages);
  munmap(memory, 2 * page);
}

}  // namespace
