// Byte encoding shared by the log file, the network protocol and snapshots.
#pragma once
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace raftkv {

// Integers are written little-endian byte by byte so files do not depend on the CPU.
class Writer {
 public:
  void u8(uint8_t v) { out_.push_back(static_cast<char>(v)); }
  void u32(uint32_t v) {
    for (int i = 0; i < 4; ++i) u8(static_cast<uint8_t>(v >> (8 * i)));
  }
  void u64(uint64_t v) {
    for (int i = 0; i < 8; ++i) u8(static_cast<uint8_t>(v >> (8 * i)));
  }
  void str(std::string_view s) {
    u32(static_cast<uint32_t>(s.size()));
    out_.append(s);
  }
  std::string take() { return std::move(out_); }

 private:
  std::string out_;
};

// Every read is bounds-checked because the bytes may come from a socket or a damaged file.
class Reader {
 public:
  explicit Reader(std::string_view in) : in_(in) {}
  uint8_t u8() { return static_cast<uint8_t>(bytes(1)[0]); }
  uint32_t u32() { return static_cast<uint32_t>(uint_of(4)); }
  uint64_t u64() { return uint_of(8); }
  std::string str() {
    uint32_t n = u32();
    return std::string(bytes(n));
  }

 private:
  std::string_view bytes(size_t n) {
    if (n > in_.size()) throw std::runtime_error("truncated data");
    std::string_view head = in_.substr(0, n);
    in_.remove_prefix(n);
    return head;
  }
  uint64_t uint_of(int n) {
    std::string_view b = bytes(static_cast<size_t>(n));
    uint64_t v = 0;
    for (int i = 0; i < n; ++i) v |= uint64_t{static_cast<uint8_t>(b[static_cast<size_t>(i)])} << (8 * i);
    return v;
  }
  std::string_view in_;
};

// CRC-32 (IEEE). Bit-at-a-time is slow but tiny, and fsync dominates the cost of a log write.
inline uint32_t crc32(std::string_view data) {
  uint32_t crc = 0xFFFFFFFFu;
  for (char c : data) {
    crc ^= static_cast<uint8_t>(c);
    for (int i = 0; i < 8; ++i) crc = (crc >> 1) ^ (0xEDB88320u & (0u - (crc & 1u)));
  }
  return ~crc;
}

}  // namespace raftkv
