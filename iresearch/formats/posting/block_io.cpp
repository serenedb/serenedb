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

template<typename InputType, typename Prefix, typename Size>
const byte_type* FetchStraddling(InputType& in, uint32_t* buf, Prefix&& prefix,
                                 Size&& size) {
  SDB_ASSERT(buf != nullptr);
  auto* const data = reinterpret_cast<byte_type*>(buf);
  data[0] = in.template Read<byte_type>();
  data[1] = 0;
  data[2] = 0;
  const uint32_t head = prefix(data[0]);
  if (head > 1) {
    in.ReadData(data + 1, head - 1);
  }
  const uint32_t total = size(data);
  SDB_ASSERT(head <= total && total <= block_codec::kMaxBlockBytes);
  if (total > head) {
    in.ReadData(data + head, total - head);
  }
  std::memset(data + total, 0, block_codec::kInSlack);
  return data;
}

template<typename InputType, typename Prefix>
const byte_type* PeekHeader(InputType& in, Prefix& prefix) {
  const auto* const token = in.Peek(1);
  return token ? in.Peek(std::max<uint32_t>(prefix(token[0]), 3)) : nullptr;
}

template<typename InputType, typename Prefix, typename Size>
IRS_NO_INLINE Encoded<InputType> BeginShort(InputType& in, uint32_t* buf,
                                            Prefix prefix, Size size) {
  if (const auto* const header = PeekHeader(in, prefix)) {
    if (const auto* const block =
          in.Peek(size(header) + block_codec::kInSlack)) {
      return {block, &in};
    }
  }
  return {FetchStraddling(in, buf, prefix, size), nullptr};
}

template<typename InputType, typename Prefix, typename Size>
IRS_NO_INLINE void PassShort(InputType& in, Prefix prefix, Size size) {
  if (const auto* const header = PeekHeader(in, prefix)) {
    if (const auto total = size(header); in.Peek(total)) {
      in.Consume(total);
      return;
    }
  }
  uint32_t buf[kEncWords];
  FetchStraddling(in, buf, prefix, size);
}

