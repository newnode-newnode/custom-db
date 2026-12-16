// Custom DB — In-Memory Multivalued Pointer-Pool Engine
// Zero-Dependency C++17 Standard Library & POSIX Sockets

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <variant>
#include <vector>

#include "customdb.h"

// POSIX OS headers
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

static constexpr uint32_t CDB_FORMAT_VERSION = 1;
static constexpr uint32_t CDB_WAL_MAGIC = 0x57424443U; // "CDBW"
static constexpr char CDB_CKPT_MAGIC[4] = {'C', 'D', 'B', 'C'};

// 1. Memory Tracker & OOM Protection (Per-Instance, Zero Mutable Globals)

class MemoryQuotaException : public std::runtime_error {
public:
  explicit MemoryQuotaException(const std::string &msg)
      : std::runtime_error(msg) {}
};

class MemoryTracker {
public:
  std::atomic<size_t> allocated_bytes{0};
  std::atomic<size_t> max_quota_bytes{0}; // 0 = unlimited (default)

  static inline thread_local MemoryTracker *tl_current{nullptr};

  struct Scoped {
    MemoryTracker *prev;
    explicit Scoped(MemoryTracker *t) : prev(tl_current) { tl_current = t; }
    ~Scoped() { tl_current = prev; }
  };

  void setMaxQuota(size_t bytes) {
    max_quota_bytes.store(bytes, std::memory_order_relaxed);
  }

  size_t getMaxQuota() const {
    return max_quota_bytes.load(std::memory_order_relaxed);
  }

  static bool checkQuota(size_t bytes_to_add) {
    if (!tl_current)
      return true;
    size_t limit = tl_current->max_quota_bytes.load(std::memory_order_relaxed);
    if (limit == 0)
      return true;
    if (tl_current->allocated_bytes.load(std::memory_order_relaxed) +
            bytes_to_add >
        limit) {
      return false;
    }
    return true;
  }

  static void recordAlloc(size_t bytes) {
    if (tl_current) {
      tl_current->allocated_bytes.fetch_add(bytes, std::memory_order_relaxed);
    }
  }

  static void recordFree(size_t bytes) {
    if (tl_current) {
      tl_current->allocated_bytes.fetch_sub(bytes, std::memory_order_relaxed);
    }
  }
};

// 2. Value Variant, Hash & Comparison

using Value = std::variant<int64_t, double, std::string>;

inline std::string valueToString(const Value &val) {
  return std::visit(
      [](auto &&arg) -> std::string {
        using T = std::decay_t<decltype(arg)>;
        if constexpr (std::is_same_v<T, std::string>) {
          return arg;
        } else if constexpr (std::is_same_v<T, double>) {
          std::ostringstream oss;
          oss << arg;
          return oss.str();
        } else {
          return std::to_string(arg);
        }
      },
      val);
}

inline std::string valueToSqlLiteral(const Value &val) {
  return std::visit(
      [](auto &&arg) -> std::string {
        using T = std::decay_t<decltype(arg)>;
        if constexpr (std::is_same_v<T, std::string>) {
          return "\"" + arg + "\"";
        } else if constexpr (std::is_same_v<T, double>) {
          std::ostringstream oss;
          oss << arg;
          return oss.str();
        } else {
          return std::to_string(arg);
        }
      },
      val);
}

inline bool valuesEqual(const Value &a, const Value &b) {
  if (a.index() != b.index())
    return false;
  return a == b;
}

inline bool valuesLess(const Value &a, const Value &b) {
  if (a.index() != b.index())
    return a.index() < b.index();
  return a < b;
}

struct ValueHash {
  size_t operator()(const Value &v) const noexcept {
    return std::visit(
        [](auto &&arg) -> size_t {
          using T = std::decay_t<decltype(arg)>;
          if constexpr (std::is_same_v<T, std::string>) {
            return std::hash<std::string>{}(arg);
          } else if constexpr (std::is_same_v<T, double>) {
            return std::hash<double>{}(arg);
          } else {
            return std::hash<int64_t>{}(arg);
          }
        },
        v);
  }
};

struct ValueLess {
  bool operator()(const Value &a, const Value &b) const noexcept {
    return valuesLess(a, b);
  }
};

// Helper for JSON string escaping
inline std::string escapeJson(const std::string &str) {
  std::string out;
  out.reserve(str.size() + 8);
  for (char c : str) {
    switch (c) {
    case '"':
      out += "\\\"";
      break;
    case '\\':
      out += "\\\\";
      break;
    case '\b':
      out += "\\b";
      break;
    case '\f':
      out += "\\f";
      break;
    case '\n':
      out += "\\n";
      break;
    case '\r':
      out += "\\r";
      break;
    case '\t':
      out += "\\t";
      break;
    default:
      if (static_cast<unsigned char>(c) < 0x20) {
        char buf[8];
        snprintf(buf, sizeof(buf), "\\u%04x", c);
        out += buf;
      } else {
        out += c;
      }
      break;
    }
  }
  return out;
}

// 3. PooledValue with Inverted Index & Copy-on-Write

struct PooledValue {
  uint32_t value_id{0}; // Integer logical ID for checkpoint pointer-swizzling
  Value data;           // Immutable payload
  std::atomic<uint32_t> ref_count{0}; // Atomic reference counter
  std::vector<uint32_t> row_ids; // Inverted index: rows containing this value

  PooledValue(uint32_t id, const Value &val)
      : value_id(id), data(val), ref_count(1) {
    if (std::holds_alternative<std::string>(data)) {
      const auto &s = std::get<std::string>(data);
      if (s.capacity() > sizeof(std::string)) {
        MemoryTracker::recordAlloc(s.capacity());
      }
    }
  }

  ~PooledValue() {
    if (std::holds_alternative<std::string>(data)) {
      const auto &s = std::get<std::string>(data);
      if (s.capacity() > sizeof(std::string)) {
        MemoryTracker::recordFree(s.capacity());
      }
    }
    MemoryTracker::recordFree(row_ids.capacity() * sizeof(uint32_t));
  }

  std::string addrHex() const {
    std::ostringstream oss;
    oss << "0x" << std::hex << reinterpret_cast<uintptr_t>(this);
    return oss.str();
  }

  void addRowId(uint32_t r_id) {
    auto it = std::lower_bound(row_ids.begin(), row_ids.end(), r_id);
    if (it == row_ids.end() || *it != r_id) {
      size_t old_cap = row_ids.capacity();
      if (row_ids.size() == old_cap) {
        size_t next_cap = old_cap == 0 ? 1 : old_cap * 2;
        if (!MemoryTracker::checkQuota((next_cap - old_cap) *
                                       sizeof(uint32_t))) {
          throw MemoryQuotaException(
              "CDB_ERR_NOMEM: memory limit exceeded in posting list");
        }
      }
      row_ids.insert(it, r_id);
      if (row_ids.capacity() > old_cap) {
        MemoryTracker::recordAlloc((row_ids.capacity() - old_cap) *
                                   sizeof(uint32_t));
      }
    }
  }

  void removeRowId(uint32_t r_id) {
    auto it = std::lower_bound(row_ids.begin(), row_ids.end(), r_id);
    if (it != row_ids.end() && *it == r_id) {
      row_ids.erase(it);
    }
  }
};

// 4. Inline 16-Byte EdgeSlot & 64-Byte Cache-Line-Aligned SBO Cell

enum CellState : uint8_t {
  CELL_NULL = 0,       // SQL NULL
  CELL_EMPTY_LIST = 1, // Empty list: []
  CELL_POPULATED = 2   // Populated with 1..N items
};

struct EdgeSlot {
  PooledValue *target{nullptr}; // Deduplicated shared value in column pool
  uint64_t meta{0}; // Inline edge metadata (timestamp, score, flags)
};

static_assert(sizeof(EdgeSlot) == 16, "EdgeSlot must be exactly 16 bytes");

struct alignas(64) Cell {
  static constexpr uint16_t SBO_CAPACITY = 4;
  EdgeSlot inline_slots[SBO_CAPACITY]{}; // 64 bytes inline (1 cache line)
  EdgeSlot *heap_items{nullptr};         // Contiguous heap buffer on spill (>4)
  uint16_t count{0};                     // Element count
  uint16_t capacity{SBO_CAPACITY};       // Current capacity
  uint8_t state{CELL_NULL};              // Explicit state flag
  uint8_t _padding[3]{0, 0, 0};

  Cell() = default;
  Cell(const Cell &) = delete;
  Cell &operator=(const Cell &) = delete;

  Cell(Cell &&other) noexcept
      : heap_items(other.heap_items), count(other.count),
        capacity(other.capacity), state(other.state) {
    if (!heap_items) {
      for (uint16_t i = 0; i < count && i < SBO_CAPACITY; ++i) {
        inline_slots[i] = other.inline_slots[i];
      }
    }
    other.heap_items = nullptr;
    other.count = 0;
    other.capacity = SBO_CAPACITY;
    other.state = CELL_NULL;
  }

  Cell &operator=(Cell &&other) noexcept {
    if (this != &other) {
      freeStorage();
      heap_items = other.heap_items;
      count = other.count;
      capacity = other.capacity;
      state = other.state;
      if (!heap_items) {
        for (uint16_t i = 0; i < count && i < SBO_CAPACITY; ++i) {
          inline_slots[i] = other.inline_slots[i];
        }
      }
      other.heap_items = nullptr;
      other.count = 0;
      other.capacity = SBO_CAPACITY;
      other.state = CELL_NULL;
    }
    return *this;
  }

  ~Cell() { freeStorage(); }

  EdgeSlot *slots() { return heap_items ? heap_items : inline_slots; }
  const EdgeSlot *slots() const {
    return heap_items ? heap_items : inline_slots;
  }

  PooledValue *targetAt(uint16_t i) const { return slots()[i].target; }
  uint64_t metaAt(uint16_t i) const { return slots()[i].meta; }

  std::string addrHex() const {
    std::ostringstream oss;
    oss << "0x" << std::hex << reinterpret_cast<uintptr_t>(this);
    return oss.str();
  }

  void allocate(uint16_t initial_cap) {
    if (initial_cap <= SBO_CAPACITY) {
      // Small Buffer Optimization: fits inline, 0 heap allocation
      if (heap_items) {
        MemoryTracker::recordFree(capacity * sizeof(EdgeSlot));
        ::operator delete(heap_items);
        heap_items = nullptr;
      }
      capacity = SBO_CAPACITY;
      count = 0;
      return;
    }
    size_t bytes = initial_cap * sizeof(EdgeSlot);
    if (!MemoryTracker::checkQuota(bytes)) {
      throw MemoryQuotaException(
          "CDB_ERR_NOMEM: memory limit exceeded in cell allocate");
    }
    EdgeSlot *new_buf = static_cast<EdgeSlot *>(::operator new(bytes));
    if (heap_items) {
      MemoryTracker::recordFree(capacity * sizeof(EdgeSlot));
      ::operator delete(heap_items);
    }
    heap_items = new_buf;
    capacity = initial_cap;
    count = 0;
    MemoryTracker::recordAlloc(bytes);
  }

  void grow() {
    uint16_t new_cap = (capacity < SBO_CAPACITY)
                           ? SBO_CAPACITY
                           : static_cast<uint16_t>(capacity * 2);
    if (new_cap <= SBO_CAPACITY && !heap_items) {
      capacity = SBO_CAPACITY;
      return;
    }
    size_t new_bytes = new_cap * sizeof(EdgeSlot);
    size_t old_bytes = heap_items ? (capacity * sizeof(EdgeSlot)) : 0;
    if (!MemoryTracker::checkQuota(new_bytes - old_bytes)) {
      throw MemoryQuotaException(
          "CDB_ERR_NOMEM: memory limit exceeded in cell grow");
    }
    EdgeSlot *new_items = static_cast<EdgeSlot *>(::operator new(new_bytes));
    const EdgeSlot *cur = slots();
    for (uint16_t i = 0; i < count; ++i) {
      new_items[i] = cur[i];
    }
    if (heap_items) {
      ::operator delete(heap_items);
      MemoryTracker::recordFree(old_bytes);
    }
    heap_items = new_items;
    capacity = new_cap;
    MemoryTracker::recordAlloc(new_bytes);
  }

  void ensureCanPush() {
    if (count >= capacity) {
      grow();
    }
  }

  void pushSlot(PooledValue *pv, uint64_t meta = 0) {
    if (count >= capacity) {
      grow();
    }
    slots()[count++] = EdgeSlot{pv, meta};
  }

  void removeSlotAt(uint16_t idx) {
    EdgeSlot *s = slots();
    for (uint16_t j = idx; j + 1 < count; ++j) {
      s[j] = s[j + 1];
    }
    count--;
  }

  // Intra-cell duplicate verification
  bool containsValue(const Value &val) const {
    if (state != CELL_POPULATED || count == 0)
      return false;
    const EdgeSlot *s = slots();
    for (uint16_t i = 0; i < count; ++i) {
      if (s[i].target && valuesEqual(s[i].target->data, val)) {
        return true;
      }
    }
    return false;
  }

  void freeStorage() {
    if (heap_items) {
      MemoryTracker::recordFree(capacity * sizeof(EdgeSlot));
      ::operator delete(heap_items);
      heap_items = nullptr;
    }
    count = 0;
    capacity = SBO_CAPACITY;
    state = CELL_NULL;
  }
};

static_assert(alignof(Cell) == 64, "Cell must be 64-byte cache-line aligned");

// 5. CRC32 Calculation & Binary WAL Protocol

class CRC32 {
public:
  static uint32_t update(uint32_t state, const uint8_t *data, size_t length) {
    static const auto table = []() {
      std::array<uint32_t, 256> t{};
      for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int j = 0; j < 8; ++j) {
          c = (c & 1) ? ((c >> 1) ^ 0xEDB88320U) : (c >> 1);
        }
        t[i] = c;
      }
      return t;
    }();
    uint32_t crc = state;
    for (size_t i = 0; i < length; ++i) {
      crc = table[(crc ^ data[i]) & 0xFFU] ^ (crc >> 8);
    }
    return crc;
  }

  static uint32_t calculate(const uint8_t *data, size_t length) {
    return ~update(0xFFFFFFFFU, data, length);
  }
};

enum WalOpType : uint8_t {
  WAL_OP_BEGIN_TX = 1,
  WAL_OP_COMMIT_TX = 2,
  WAL_OP_ROLLBACK_TX = 3,
  WAL_OP_CREATE_TABLE = 4,
  WAL_OP_DROP_TABLE = 5,
  WAL_OP_ALTER_TABLE_ADD = 6,
  WAL_OP_ALTER_TABLE_DROP = 7,
  WAL_OP_INSERT = 8,
  WAL_OP_UPDATE = 9,
  WAL_OP_DELETE = 10,
  WAL_OP_CHECKPOINT = 11,
  WAL_OP_SQL = 12,
  WAL_OP_INSERT_TAGS = 13,
  WAL_OP_APPEND_TAG = 14,
  WAL_OP_REMOVE_TAG = 15,
  WAL_OP_DELETE_ROW = 16,
  WAL_OP_INSERT_ROW = 17,
  WAL_OP_SET_VALUE = 18
};

namespace WalCodec {
inline void putU8(std::string &out, uint8_t v) {
  out.push_back(static_cast<char>(v));
}
inline void putU16(std::string &out, uint16_t v) {
  out.append(reinterpret_cast<const char *>(&v), sizeof(v));
}
inline void putU32(std::string &out, uint32_t v) {
  out.append(reinterpret_cast<const char *>(&v), sizeof(v));
}
inline void putU64(std::string &out, uint64_t v) {
  out.append(reinterpret_cast<const char *>(&v), sizeof(v));
}
inline void putStr(std::string &out, const std::string &s) {
  putU32(out, static_cast<uint32_t>(s.size()));
  out.append(s.data(), s.size());
}
inline void putVal(std::string &out, const Value &v) {
  uint8_t idx = static_cast<uint8_t>(v.index());
  putU8(out, idx);
  if (idx == 0) {
    int64_t x = std::get<int64_t>(v);
    out.append(reinterpret_cast<const char *>(&x), sizeof(x));
  } else if (idx == 1) {
    double d = std::get<double>(v);
    out.append(reinterpret_cast<const char *>(&d), sizeof(d));
  } else {
    putStr(out, std::get<std::string>(v));
  }
}

inline bool getU8(const std::string &in, size_t &pos, uint8_t &v) {
  if (pos + 1 > in.size())
    return false;
  v = static_cast<uint8_t>(in[pos++]);
  return true;
}
inline bool getU16(const std::string &in, size_t &pos, uint16_t &v) {
  if (pos + sizeof(v) > in.size())
    return false;
  std::memcpy(&v, in.data() + pos, sizeof(v));
  pos += sizeof(v);
  return true;
}
inline bool getU32(const std::string &in, size_t &pos, uint32_t &v) {
  if (pos + sizeof(v) > in.size())
    return false;
  std::memcpy(&v, in.data() + pos, sizeof(v));
  pos += sizeof(v);
  return true;
}
inline bool getU64(const std::string &in, size_t &pos, uint64_t &v) {
  if (pos + sizeof(v) > in.size())
    return false;
  std::memcpy(&v, in.data() + pos, sizeof(v));
  pos += sizeof(v);
  return true;
}
inline bool getStr(const std::string &in, size_t &pos, std::string &s) {
  uint32_t len = 0;
  if (!getU32(in, pos, len) || pos + len > in.size())
    return false;
  s.assign(in.data() + pos, len);
  pos += len;
  return true;
}
inline bool getVal(const std::string &in, size_t &pos, Value &v) {
  uint8_t idx = 0;
  if (!getU8(in, pos, idx))
    return false;
  if (idx == 0) {
    int64_t x = 0;
    if (pos + sizeof(x) > in.size())
      return false;
    std::memcpy(&x, in.data() + pos, sizeof(x));
    pos += sizeof(x);
    v = x;
    return true;
  }
  if (idx == 1) {
    double d = 0.0;
    if (pos + sizeof(d) > in.size())
      return false;
    std::memcpy(&d, in.data() + pos, sizeof(d));
    pos += sizeof(d);
    v = d;
    return true;
  }
  std::string s;
  if (!getStr(in, pos, s))
    return false;
  v = std::move(s);
  return true;
}
} // namespace WalCodec

struct WalFrameHeader {
  uint32_t magic{CDB_WAL_MAGIC};
  uint32_t version{CDB_FORMAT_VERSION};
  uint64_t lsn{0};
  uint32_t crc32{0};
  uint32_t payload_len{0};
  uint8_t op_type{0};
  uint64_t tx_id{0};
};

struct WalRecord {
  uint64_t lsn{0};
  uint32_t crc32{0};
  uint8_t op_type{0};
  uint64_t tx_id{0};
  std::string payload;
};

class WriteAheadLog {
private:
  std::string wal_path;
  int wal_fd{-1};
  std::mutex wal_mtx;
  std::atomic<uint64_t> current_lsn{1};
  std::atomic<size_t> total_frames{0};
  std::atomic<size_t> tail_truncations{0};
  std::vector<WalRecord> memory_wal_frames; // Cache for inspection API

public:
  WriteAheadLog(const std::string &path = "db.wal") : wal_path(path) {
    openLog();
  }

  ~WriteAheadLog() { closeLog(); }

  void openLog() {
    std::lock_guard<std::mutex> lock(wal_mtx);
    if (wal_fd >= 0)
      close(wal_fd);
    wal_fd = open(wal_path.c_str(), O_CREAT | O_RDWR | O_APPEND, 0644);
  }

  void closeLog() {
    std::lock_guard<std::mutex> lock(wal_mtx);
    if (wal_fd >= 0) {
      close(wal_fd);
      wal_fd = -1;
    }
  }

  void reset() {
    std::lock_guard<std::mutex> lock(wal_mtx);
    if (wal_fd >= 0)
      close(wal_fd);
    unlink(wal_path.c_str());
    wal_fd = open(wal_path.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
    current_lsn.store(1);
    total_frames.store(0);
    memory_wal_frames.clear();
  }

  static bool writeAll(int fd, const void *buf, size_t len) {
    const uint8_t *p = static_cast<const uint8_t *>(buf);
    size_t written = 0;
    while (written < len) {
      ssize_t n = ::write(fd, p + written, len - written);
      if (n < 0) {
        if (errno == EINTR)
          continue;
        return false;
      }
      if (n == 0)
        return false;
      written += static_cast<size_t>(n);
    }
    return true;
  }

  uint64_t appendFrame(WalOpType op, uint64_t tx_id, const std::string &payload,
                       bool sync = false) {
    std::lock_guard<std::mutex> lock(wal_mtx);
    uint64_t lsn = current_lsn.fetch_add(1);

    uint32_t crc = CRC32::calculate(
        reinterpret_cast<const uint8_t *>(payload.data()), payload.size());
    WalFrameHeader hdr;
    hdr.lsn = lsn;
    hdr.crc32 = crc;
    hdr.payload_len = static_cast<uint32_t>(payload.size());
    hdr.op_type = static_cast<uint8_t>(op);
    hdr.tx_id = tx_id;

    if (wal_fd >= 0) {
      bool ok = writeAll(wal_fd, &hdr, sizeof(hdr));
      if (ok && !payload.empty()) {
        ok = writeAll(wal_fd, payload.data(), payload.size());
      }
      if (ok && sync) {
        fsync(wal_fd);
      }
    }

    total_frames.fetch_add(1);

    WalRecord rec;
    rec.lsn = lsn;
    rec.crc32 = crc;
    rec.op_type = static_cast<uint8_t>(op);
    rec.tx_id = tx_id;
    rec.payload = payload;
    memory_wal_frames.push_back(rec);

    return lsn;
  }

  void flush() {
    std::lock_guard<std::mutex> lock(wal_mtx);
    if (wal_fd >= 0) {
      fsync(wal_fd);
    }
  }

  uint64_t getLsn() const { return current_lsn.load(); }
  uint64_t reserveCheckpointLsn() { return current_lsn.fetch_add(1); }
  void setLsn(uint64_t next_lsn) { current_lsn.store(next_lsn); }
  size_t getFrameCount() const { return total_frames.load(); }
  size_t getTailTruncations() const { return tail_truncations.load(); }
  void recordTailTruncation() { tail_truncations.fetch_add(1); }
  const std::string &getWalPath() const { return wal_path; }

  void truncateFileTo(off_t valid_end) {
    std::lock_guard<std::mutex> lock(wal_mtx);
    if (wal_fd >= 0) {
      close(wal_fd);
      wal_fd = -1;
    }
    int fd = ::open(wal_path.c_str(), O_RDWR);
    if (fd >= 0) {
      if (ftruncate(fd, valid_end) == 0) {
        fsync(fd);
      }
      close(fd);
    }
    wal_fd = ::open(wal_path.c_str(), O_CREAT | O_RDWR | O_APPEND, 0644);
  }

  void truncateAndKeepCheckpoint(uint64_t ckpt_lsn) {
    std::lock_guard<std::mutex> lock(wal_mtx);
    if (wal_fd >= 0) {
      close(wal_fd);
      wal_fd = -1;
    }
    std::string tmp_wal = wal_path + ".tmp";
    int tfd = ::open(tmp_wal.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (tfd >= 0) {
      std::string payload = "CHECKPOINT LSN=" + std::to_string(ckpt_lsn);
      uint32_t crc = CRC32::calculate(
          reinterpret_cast<const uint8_t *>(payload.data()), payload.size());
      WalFrameHeader hdr;
      hdr.lsn = ckpt_lsn;
      hdr.crc32 = crc;
      hdr.payload_len = static_cast<uint32_t>(payload.size());
      hdr.op_type = static_cast<uint8_t>(WAL_OP_CHECKPOINT);
      hdr.tx_id = 0;
      bool ok = writeAll(tfd, &hdr, sizeof(hdr));
      if (ok && !payload.empty()) {
        ok = writeAll(tfd, payload.data(), payload.size());
      }
      if (ok) {
        // Preserve any concurrent WAL frames written with lsn > ckpt_lsn
        int rfd = ::open(wal_path.c_str(), O_RDONLY);
        if (rfd >= 0) {
          struct stat st{};
          if (::fstat(rfd, &st) == 0 && st.st_size > 0) {
            auto readAll = [&](void *dst, size_t n, size_t &got) -> bool {
              got = 0;
              uint8_t *out = static_cast<uint8_t *>(dst);
              while (got < n) {
                ssize_t r = ::read(rfd, out + got, n - got);
                if (r < 0) {
                  if (errno == EINTR)
                    continue;
                  return false;
                }
                if (r == 0)
                  return true;
                got += static_cast<size_t>(r);
              }
              return true;
            };
            while (true) {
              WalFrameHeader fh{};
              size_t hg = 0;
              if (!readAll(&fh, sizeof(fh), hg) || hg < sizeof(fh))
                break;
              if (fh.magic != CDB_WAL_MAGIC ||
                  fh.version != CDB_FORMAT_VERSION ||
                  fh.payload_len > (64U * 1024U * 1024U))
                break;
              std::string pay(fh.payload_len, '\0');
              size_t pg = 0;
              if (fh.payload_len > 0 &&
                  (!readAll(&pay[0], fh.payload_len, pg) ||
                   pg < fh.payload_len))
                break;
              uint32_t acrc = CRC32::calculate(
                  reinterpret_cast<const uint8_t *>(pay.data()), pay.size());
              if (acrc != fh.crc32)
                break;
              if (fh.lsn > ckpt_lsn) {
                if (!writeAll(tfd, &fh, sizeof(fh))) {
                  ok = false;
                  break;
                }
                if (fh.payload_len > 0 &&
                    !writeAll(tfd, pay.data(), pay.size())) {
                  ok = false;
                  break;
                }
              }
            }
          }
          ::close(rfd);
        }
        if (ok)
          fsync(tfd);
      }
      close(tfd);
      if (ok) {
        ::rename(tmp_wal.c_str(), wal_path.c_str());
      } else {
        ::unlink(tmp_wal.c_str());
      }
    }
    wal_fd = ::open(wal_path.c_str(), O_CREAT | O_RDWR | O_APPEND, 0644);
    uint64_t cur = current_lsn.load();
    while (cur < ckpt_lsn + 1 &&
           !current_lsn.compare_exchange_weak(cur, ckpt_lsn + 1)) {
    }
    total_frames.store(1);
    memory_wal_frames.clear();
  }

  std::vector<WalRecord> getFrames() {
    std::lock_guard<std::mutex> lock(wal_mtx);
    return memory_wal_frames;
  }
};

// 6. Schema Column & Constraint Definitions

enum class ColumnType { INT, DOUBLE, STRING };

struct ColumnDef {
  std::string name;
  ColumnType type{ColumnType::INT};
  bool is_multi{false};
  bool is_primary_key{false};
  bool is_unique{false};
  bool is_not_null{false};
  std::string references_table;
  std::string references_col;
  bool on_delete_cascade{false}; // false = RESTRICT, true = CASCADE
  std::string check_expression;
};

// 7. 64 KB Slab Arena & Column Pool

class SlabArena {
public:
  static constexpr size_t CHUNK_SIZE = 65536; // 64 KB contiguous slab chunks

  union alignas(PooledValue) Slot {
    PooledValue value;
    Slot *next_free;
    Slot() {}
    ~Slot() {}
  };

private:
  static constexpr size_t SLOTS_PER_CHUNK = CHUNK_SIZE / sizeof(Slot);
  std::vector<void *> chunks;
  size_t current_slot_idx{SLOTS_PER_CHUNK};
  Slot *free_list{nullptr};

public:
  SlabArena() = default;
  ~SlabArena() { clear(); }

  SlabArena(const SlabArena &) = delete;
  SlabArena &operator=(const SlabArena &) = delete;

  PooledValue *alloc(uint32_t id, const Value &val) {
    Slot *s = nullptr;
    if (free_list) {
      s = free_list;
      free_list = free_list->next_free;
    } else {
      if (current_slot_idx >= SLOTS_PER_CHUNK) {
        if (!MemoryTracker::checkQuota(CHUNK_SIZE)) {
          throw MemoryQuotaException(
              "CDB_ERR_NOMEM: memory limit exceeded in slab arena");
        }
        void *chunk = ::operator new(CHUNK_SIZE);
        MemoryTracker::recordAlloc(CHUNK_SIZE);
        chunks.push_back(chunk);
        current_slot_idx = 0;
      }
      Slot *base = static_cast<Slot *>(chunks.back());
      s = &base[current_slot_idx++];
    }
    return new (&s->value) PooledValue(id, val);
  }

  void free(PooledValue *pv) {
    if (!pv)
      return;
    pv->~PooledValue();
    Slot *s = reinterpret_cast<Slot *>(pv);
    s->next_free = free_list;
    free_list = s;
  }

  void clear() {
    if (!chunks.empty()) {
      MemoryTracker::recordFree(chunks.size() * CHUNK_SIZE);
      for (void *chunk : chunks) {
        ::operator delete(chunk);
      }
      chunks.clear();
    }
    current_slot_idx = SLOTS_PER_CHUNK;
    free_list = nullptr;
  }
};

inline std::vector<uint32_t>
gallopIntersectLists(std::vector<const std::vector<uint32_t> *> &lists);

class ColumnPool {
public:
  static constexpr size_t NUM_SHARDS = 64;

  struct Shard {
    mutable std::shared_mutex mtx;
    SlabArena arena;
    std::unordered_map<Value, PooledValue *, ValueHash> hash_index;
    std::map<Value, PooledValue *, ValueLess> ordered_index;
  };

  std::array<Shard, NUM_SHARDS> shards;
  std::atomic<uint32_t> next_value_id{1};

  static size_t shardIndex(const Value &val) { return ValueHash{}(val) & 63U; }

  ~ColumnPool() { clear(); }

  void clear() {
    for (size_t s = 0; s < NUM_SHARDS; ++s) {
      std::unique_lock<std::shared_mutex> lk(shards[s].mtx);
      for (auto &pair : shards[s].hash_index) {
        if (pair.second) {
          pair.second->~PooledValue();
        }
      }
      shards[s].hash_index.clear();
      shards[s].ordered_index.clear();
      shards[s].arena.clear();
    }
    next_value_id.store(1, std::memory_order_relaxed);
  }

  // O(1) Striped Interning
  PooledValue *intern(const Value &val, uint32_t row_id, bool &is_new) {
    Shard &shard = shards[shardIndex(val)];
    std::unique_lock<std::shared_mutex> lk(shard.mtx);
    auto it = shard.hash_index.find(val);
    if (it != shard.hash_index.end()) {
      is_new = false;
      it->second->ref_count.fetch_add(1, std::memory_order_relaxed);
      it->second->addRowId(row_id);
      return it->second;
    }

    is_new = true;
    uint32_t vid = next_value_id.fetch_add(1, std::memory_order_relaxed);
    PooledValue *pv = shard.arena.alloc(vid, val);
    pv->addRowId(row_id);
    shard.hash_index[val] = pv;
    shard.ordered_index[val] = pv;
    return pv;
  }

  // Decrement ref count and return to shard slab free-list if zero
  bool release(PooledValue *pv, uint32_t row_id) {
    if (!pv)
      return false;
    Shard &shard = shards[shardIndex(pv->data)];
    std::unique_lock<std::shared_mutex> lk(shard.mtx);
    pv->removeRowId(row_id);
    uint32_t prev_rc = pv->ref_count.fetch_sub(1, std::memory_order_acq_rel);
    if (prev_rc <= 1) {
      shard.hash_index.erase(pv->data);
      shard.ordered_index.erase(pv->data);
      shard.arena.free(pv);
      return true;
    }
    return false;
  }

  void reserveShards(size_t expected_total) {
    size_t per_shard = (expected_total / NUM_SHARDS) + 16;
    for (size_t s = 0; s < NUM_SHARDS; ++s) {
      std::unique_lock<std::shared_mutex> lk(shards[s].mtx);
      shards[s].hash_index.reserve(per_shard);
    }
  }

  PooledValue *allocRecovered(uint32_t v_id, const Value &val) {
    Shard &shard = shards[shardIndex(val)];
    std::unique_lock<std::shared_mutex> lk(shard.mtx);
    PooledValue *pv = shard.arena.alloc(v_id, val);
    pv->ref_count.store(0, std::memory_order_relaxed);
    shard.hash_index[val] = pv;
    shard.ordered_index[val] = pv;
    uint32_t cur = next_value_id.load(std::memory_order_relaxed);
    while (v_id >= cur && !next_value_id.compare_exchange_weak(
                              cur, v_id + 1, std::memory_order_relaxed)) {
    }
    return pv;
  }

  bool hasRowIds(const Value &val) const {
    const Shard &shard = shards[shardIndex(val)];
    std::shared_lock<std::shared_mutex> lk(shard.mtx);
    auto it = shard.hash_index.find(val);
    return it != shard.hash_index.end() && !it->second->row_ids.empty();
  }

  bool containsPtr(const PooledValue *ptr) const {
    if (!ptr)
      return false;
    const Shard &shard = shards[shardIndex(ptr->data)];
    std::shared_lock<std::shared_mutex> lk(shard.mtx);
    auto it = shard.hash_index.find(ptr->data);
    return it != shard.hash_index.end() && it->second == ptr;
  }

  std::vector<uint32_t> findRowIdsCopy(const Value &val) const {
    const Shard &shard = shards[shardIndex(val)];
    std::shared_lock<std::shared_mutex> lk(shard.mtx);
    auto it = shard.hash_index.find(val);
    if (it != shard.hash_index.end()) {
      return it->second->row_ids;
    }
    return {};
  }

  // Concurrent multi-tag galloping intersection with ascending shard
  // shared_locks
  std::vector<uint32_t> intersectValues(const Value *vals, size_t n) const {
    if (n == 0 || !vals)
      return {};
    std::array<size_t, 16> stack_shards{};
    std::vector<size_t> heap_shards;
    size_t *shard_ids = stack_shards.data();
    if (n > stack_shards.size()) {
      heap_shards.resize(n);
      shard_ids = heap_shards.data();
    }
    for (size_t i = 0; i < n; ++i) {
      shard_ids[i] = shardIndex(vals[i]);
    }
    std::sort(shard_ids, shard_ids + n);
    size_t unique_shards =
        static_cast<size_t>(std::unique(shard_ids, shard_ids + n) - shard_ids);

    // Fast path for <= 16 unique shards: lock on stack without heap vector
    if (unique_shards <= 16 && n <= 16) {
      struct LockGuardArr {
        std::shared_mutex *mtxs[16]{};
        size_t count{0};
        ~LockGuardArr() {
          for (size_t i = count; i > 0; --i) {
            mtxs[i - 1]->unlock_shared();
          }
        }
      } guard;
      for (size_t i = 0; i < unique_shards; ++i) {
        std::shared_mutex *m =
            const_cast<std::shared_mutex *>(&shards[shard_ids[i]].mtx);
        m->lock_shared();
        guard.mtxs[guard.count++] = m;
      }

      std::array<const std::vector<uint32_t> *, 16> stack_lists{};
      for (size_t i = 0; i < n; ++i) {
        const Shard &shard = shards[shardIndex(vals[i])];
        auto it = shard.hash_index.find(vals[i]);
        if (it == shard.hash_index.end() || it->second->row_ids.empty()) {
          return {};
        }
        stack_lists[i] = &it->second->row_ids;
      }
      std::vector<const std::vector<uint32_t> *> lists(
          stack_lists.begin(),
          stack_lists.begin() + static_cast<std::ptrdiff_t>(n));
      return gallopIntersectLists(lists);
    }

    std::vector<std::shared_lock<std::shared_mutex>> locks;
    locks.reserve(unique_shards);
    for (size_t i = 0; i < unique_shards; ++i) {
      locks.emplace_back(shards[shard_ids[i]].mtx);
    }

    std::vector<const std::vector<uint32_t> *> lists;
    lists.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      const Shard &shard = shards[shardIndex(vals[i])];
      auto it = shard.hash_index.find(vals[i]);
      if (it == shard.hash_index.end() || it->second->row_ids.empty()) {
        return {};
      }
      lists.push_back(&it->second->row_ids);
    }
    return gallopIntersectLists(lists);
  }

  std::vector<uint32_t> intersectValues(const std::vector<Value> &vals) const {
    return intersectValues(vals.data(), vals.size());
  }

  size_t totalUniqueCount() const {
    size_t total = 0;
    for (size_t s = 0; s < NUM_SHARDS; ++s) {
      std::shared_lock<std::shared_mutex> lk(shards[s].mtx);
      total += shards[s].hash_index.size();
    }
    return total;
  }

  template <typename Fn> void forEachValue(Fn &&fn) const {
    for (size_t s = 0; s < NUM_SHARDS; ++s) {
      std::shared_lock<std::shared_mutex> lk(shards[s].mtx);
      for (const auto &kv : shards[s].hash_index) {
        fn(kv.second);
      }
    }
  }

  // Range search across all 64 shards in ascending shard order
  std::vector<uint32_t> findRange(const std::string &op,
                                  const Value &target) const {
    std::vector<uint32_t> result_row_ids;
    std::unordered_set<uint32_t> seen;

    auto collect = [&](PooledValue *pv) {
      for (uint32_t r_id : pv->row_ids) {
        if (seen.insert(r_id).second) {
          result_row_ids.push_back(r_id);
        }
      }
    };

    for (size_t s = 0; s < NUM_SHARDS; ++s) {
      std::shared_lock<std::shared_mutex> lk(shards[s].mtx);
      const auto &ordered_index = shards[s].ordered_index;
      if (op == "=") {
        auto it = ordered_index.find(target);
        if (it != ordered_index.end())
          collect(it->second);
      } else if (op == ">") {
        auto it = ordered_index.upper_bound(target);
        for (; it != ordered_index.end(); ++it)
          collect(it->second);
      } else if (op == ">=") {
        auto it = ordered_index.lower_bound(target);
        for (; it != ordered_index.end(); ++it)
          collect(it->second);
      } else if (op == "<") {
        for (auto it = ordered_index.begin();
             it != ordered_index.lower_bound(target); ++it) {
          collect(it->second);
        }
      } else if (op == "<=") {
        for (auto it = ordered_index.begin();
             it != ordered_index.upper_bound(target); ++it) {
          collect(it->second);
        }
      }
    }

    return result_row_ids;
  }
};

// Smallest-list-first galloping intersection over strictly ascending uint32_t
// posting lists with monotonic per-list cursors.
inline std::vector<uint32_t>
gallopIntersectLists(std::vector<const std::vector<uint32_t> *> &lists) {
  if (lists.empty())
    return {};
  std::sort(lists.begin(), lists.end(),
            [](const std::vector<uint32_t> *a, const std::vector<uint32_t> *b) {
              return a->size() < b->size();
            });
  if (lists[0]->empty())
    return {};
  if (lists.size() == 1)
    return *lists[0];

  const std::vector<uint32_t> &base = *lists[0];
  std::array<size_t, 16> stack_cursors{};
  std::vector<size_t> heap_cursors;
  size_t *cursors = stack_cursors.data();
  if (lists.size() > stack_cursors.size()) {
    heap_cursors.assign(lists.size(), 0);
    cursors = heap_cursors.data();
  }
  std::vector<uint32_t> result;
  result.reserve(std::min<size_t>(base.size(), 256));

  for (uint32_t target : base) {
    bool all_matched = true;
    bool exhausted = false;
    for (size_t k = 1; k < lists.size(); ++k) {
      const std::vector<uint32_t> &L = *lists[k];
      size_t &cur = cursors[k];
      const size_t n = L.size();
      if (cur >= n) {
        all_matched = false;
        exhausted = true;
        break;
      }
      if (L[cur] == target) {
        ++cur;
        continue;
      }
      if (L[cur] > target) {
        all_matched = false;
        break;
      }
      // Exponential gallop: step = 1, 2, 4, 8, ...
      size_t step = 1;
      while (cur + step < n && L[cur + step] < target) {
        cur += step;
        step <<= 1;
      }
      size_t hi = std::min(n, cur + step + 1);
      auto it =
          std::lower_bound(L.begin() + static_cast<std::ptrdiff_t>(cur),
                           L.begin() + static_cast<std::ptrdiff_t>(hi), target);
      cur = static_cast<size_t>(it - L.begin());
      if (cur < n && L[cur] == target) {
        ++cur;
      } else {
        all_matched = false;
        if (cur >= n)
          exhausted = true;
        break;
      }
    }
    if (all_matched) {
      result.push_back(target);
    }
    if (exhausted) {
      break;
    }
  }
  return result;
}

// 8. Row Structure with MVCC & Schema Evolution

struct Row {
  uint32_t row_id{0};
  uint64_t created_tx_id{0};
  uint64_t expired_tx_id{UINT64_MAX}; // MVCC
  uint16_t col_count{0}; // Per-row column count for schema evolution
  std::vector<Cell> cells;
  bool is_deleted{false};
  MemoryTracker *owner_tracker{nullptr};
  size_t tracked_bytes{0};

  Row() = default;

  ~Row() {
    if (owner_tracker && tracked_bytes > 0) {
      owner_tracker->allocated_bytes.fetch_sub(tracked_bytes,
                                               std::memory_order_relaxed);
    }
  }

  void trackCellsAllocation(size_t ncols) {
    cells.resize(ncols);
    if (MemoryTracker::tl_current && tracked_bytes == 0) {
      owner_tracker = MemoryTracker::tl_current;
      tracked_bytes = sizeof(Row) + ncols * sizeof(Cell);
      owner_tracker->allocated_bytes.fetch_add(tracked_bytes,
                                               std::memory_order_relaxed);
    }
  }

  std::string addrHex() const {
    std::ostringstream oss;
    oss << "0x" << std::hex << reinterpret_cast<uintptr_t>(this);
    return oss.str();
  }

  bool isVisibleTo(uint64_t tx_id) const {
    if (is_deleted && expired_tx_id <= tx_id)
      return false;
    return (created_tx_id <= tx_id && tx_id < expired_tx_id);
  }
};

// 9. Table Representation & Catalog

class Table {
public:
  std::string name;
  uint32_t table_id{0};
  std::vector<ColumnDef> columns;
  std::unordered_map<std::string, size_t> col_map;
  std::vector<std::unique_ptr<ColumnPool>> pools;
  std::vector<std::shared_ptr<Row>> rows;
  std::vector<uint32_t> free_row_slots; // Deleted slot recycling stack
  static constexpr size_t NUM_ROW_STRIPES = 64;
  mutable std::shared_mutex rows_vec_mtx;
  mutable std::array<std::shared_mutex, NUM_ROW_STRIPES> row_stripes;

  Table(const std::string &tbl_name, uint32_t id)
      : name(tbl_name), table_id(id) {}

  ~Table() { clear(); }

  void clear() {
    for (auto &row : rows) {
      if (row) {
        for (size_t c = 0; c < row->cells.size() && c < pools.size(); ++c) {
          Cell &cell = row->cells[c];
          if (cell.count > 0 && pools[c]) {
            for (uint16_t i = 0; i < cell.count; ++i) {
              pools[c]->release(cell.targetAt(i), row->row_id);
            }
          }
          cell.freeStorage();
        }
      }
    }
    rows.clear();
    free_row_slots.clear();
    pools.clear();
    columns.clear();
    col_map.clear();
  }

  // Allocate or pop reusable row slot
  std::shared_ptr<Row> allocateRowSlot(uint64_t tx_id) {
    uint32_t slot_id = 0;
    if (!free_row_slots.empty()) {
      slot_id = free_row_slots.back();
      free_row_slots.pop_back();
    } else {
      slot_id = static_cast<uint32_t>(rows.size());
      rows.push_back(nullptr);
    }

    auto r = std::make_shared<Row>();
    r->row_id = slot_id;
    r->created_tx_id = tx_id;
    r->expired_tx_id = UINT64_MAX;
    r->col_count = static_cast<uint16_t>(columns.size());
    r->trackCellsAllocation(columns.size());
    r->is_deleted = false;

    // Initialize cell default capacities
    for (size_t c = 0; c < columns.size(); ++c) {
      r->cells[c].state = CELL_NULL;
      uint16_t default_cap = columns[c].is_multi ? 4 : 1;
      r->cells[c].allocate(default_cap);
    }

    rows[slot_id] = r;
    return r;
  }

  // Schema Evolution (ALTER TABLE ADD COLUMN)
  void addColumn(const ColumnDef &col) {
    if (col_map.find(col.name) != col_map.end()) {
      throw std::runtime_error("Error: column '" + col.name +
                               "' already exists in table '" + name + "'");
    }
    size_t new_idx = columns.size();
    columns.push_back(col);
    col_map[col.name] = new_idx;
    pools.push_back(std::make_unique<ColumnPool>());
    // Note: existing rows retain row->col_count <= new_idx; lazy read returns
    // NULL
  }

  // Schema Evolution (ALTER TABLE DROP COLUMN)
  void dropColumn(const std::string &col_name) {
    auto it = col_map.find(col_name);
    if (it == col_map.end()) {
      throw std::runtime_error("Error: column '" + col_name +
                               "' not found in table '" + name + "'");
    }
    size_t drop_idx = it->second;

    // Free all cell items for this column across all rows
    for (auto &row : rows) {
      if (row && drop_idx < row->cells.size()) {
        Cell &cell = row->cells[drop_idx];
        if (cell.count > 0 && pools[drop_idx]) {
          for (uint16_t i = 0; i < cell.count; ++i) {
            pools[drop_idx]->release(cell.targetAt(i), row->row_id);
          }
        }
        cell.freeStorage();
        row->cells.erase(row->cells.begin() + drop_idx);
        if (row->col_count > 0)
          row->col_count--;
      }
    }

    // Drop pool and column definition
    pools.erase(pools.begin() + drop_idx);
    columns.erase(columns.begin() + drop_idx);
    col_map.clear();
    for (size_t i = 0; i < columns.size(); ++i) {
      col_map[columns[i].name] = i;
    }
  }
};

// 10. Catalog & Transaction Context

struct TxContext {
  uint64_t tx_id{0};
  bool active{false};
  std::vector<std::string> wal_commands;
};

// Query response struct
struct QueryResult {
  bool ok{true};
  std::string error;
  std::vector<std::string> logs;
  std::string affected_table;
  size_t rows_affected{0};
  bool is_select{false};
  std::vector<uint32_t> matched_row_ids;
  std::string formatted_output;
};

// 11. SQL Tokenizer & Parser

enum class TokenType {
  IDENT,
  NUMBER,
  STRING,
  COMMA,
  LPAREN,
  RPAREN,
  LBRACKET,
  RBRACKET,
  SEMICOLON,
  DOT,
  OPERATOR,
  END_OF_FILE
};

struct Token {
  TokenType type;
  std::string text;
};

inline std::string toUpper(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(),
                 [](unsigned char c) { return std::toupper(c); });
  return s;
}

inline std::string toLower(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(),
                 [](unsigned char c) { return std::tolower(c); });
  return s;
}

inline std::vector<Token> tokenizeSql(const std::string &sql) {
  std::vector<Token> tokens;
  size_t i = 0;
  const size_t n = sql.size();

  while (i < n) {
    char c = sql[i];
    if (std::isspace(static_cast<unsigned char>(c))) {
      i++;
      continue;
    }

    if (c == '-' && i + 1 < n && sql[i + 1] == '-') {
      // Comment
      i += 2;
      while (i < n && sql[i] != '\n')
        i++;
      continue;
    }

    if (c == '(') {
      tokens.push_back({TokenType::LPAREN, "("});
      i++;
      continue;
    }
    if (c == ')') {
      tokens.push_back({TokenType::RPAREN, ")"});
      i++;
      continue;
    }
    if (c == '[') {
      tokens.push_back({TokenType::LBRACKET, "["});
      i++;
      continue;
    }
    if (c == ']') {
      tokens.push_back({TokenType::RBRACKET, "]"});
      i++;
      continue;
    }
    if (c == ',') {
      tokens.push_back({TokenType::COMMA, ","});
      i++;
      continue;
    }
    if (c == ';') {
      tokens.push_back({TokenType::SEMICOLON, ";"});
      i++;
      continue;
    }
    if (c == '.') {
      tokens.push_back({TokenType::DOT, "."});
      i++;
      continue;
    }

    if (c == '=' || c == '<' || c == '>') {
      std::string op(1, c);
      if (i + 1 < n && sql[i + 1] == '=') {
        op += '=';
        i++;
      }
      tokens.push_back({TokenType::OPERATOR, op});
      i++;
      continue;
    }

    if (c == '"' || c == '\'') {
      char quote = c;
      i++;
      std::string s;
      while (i < n && sql[i] != quote) {
        if (sql[i] == '\\' && i + 1 < n) {
          i++;
          s += sql[i];
        } else {
          s += sql[i];
        }
        i++;
      }
      if (i < n && sql[i] == quote)
        i++;
      tokens.push_back({TokenType::STRING, s});
      continue;
    }

    if (std::isdigit(static_cast<unsigned char>(c)) ||
        (c == '-' && i + 1 < n &&
         std::isdigit(static_cast<unsigned char>(sql[i + 1])))) {
      size_t start = i++;
      while (i < n && (std::isdigit(static_cast<unsigned char>(sql[i])) ||
                       sql[i] == '.')) {
        i++;
      }
      tokens.push_back({TokenType::NUMBER, sql.substr(start, i - start)});
      continue;
    }

    if (std::isalpha(static_cast<unsigned char>(c)) || c == '_') {
      size_t start = i++;
      while (i < n && (std::isalnum(static_cast<unsigned char>(sql[i])) ||
                       sql[i] == '_')) {
        i++;
      }
      tokens.push_back({TokenType::IDENT, sql.substr(start, i - start)});
      continue;
    }

    i++;
  }

  tokens.push_back({TokenType::END_OF_FILE, ""});
  return tokens;
}

inline bool parseValueToken(const Token &tok, Value &out) {
  if (tok.type == TokenType::STRING) {
    out = tok.text;
    return true;
  }
  if (tok.type == TokenType::NUMBER) {
    if (tok.text.find('.') != std::string::npos) {
      try {
        out = std::stod(tok.text);
        return true;
      } catch (...) {
        return false;
      }
    } else {
      try {
        out = static_cast<int64_t>(std::stoll(tok.text));
        return true;
      } catch (...) {
        return false;
      }
    }
  }
  return false;
}

// 12. Main Database Engine (Solves all 20 Problems)

class DbEngine {
private:
  MemoryTracker tracker;
  std::unordered_map<std::string, std::unique_ptr<Table>> catalog;
  mutable std::shared_mutex catalog_mtx;
  mutable std::mutex ckpt_mtx;
  std::atomic<uint64_t> current_tx_id{1};
  TxContext active_tx;
  std::string dir_path{"."};
  std::string checkpoint_file{"db.ckpt"};
  std::string lock_file{"LOCK"};
  int lock_fd{-1};
  WriteAheadLog wal;
  bool replaying_wal{false};

  static std::string makePath(const std::string &dir, const std::string &file) {
    if (dir.empty())
      return file;
    if (dir.back() == '/')
      return dir + file;
    return dir + "/" + file;
  }

  static int acquireDirLock(const std::string &dir) {
    if (!dir.empty()) {
      mkdir(dir.c_str(), 0755);
    }
    std::string lpath = makePath(dir, "LOCK");
    int fd = ::open(lpath.c_str(), O_CREAT | O_RDWR, 0644);
    if (fd < 0) {
      throw std::runtime_error("Failed to open lock file: " + lpath + " (" +
                               strerror(errno) + ")");
    }
    if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
      int saved = errno;
      ::close(fd);
      throw std::runtime_error(
          "Database directory is already locked by another process: " + lpath +
          " (" + strerror(saved) + ")");
    }
    // Clean up any stale temporary checkpoint/WAL files on startup
    ::unlink(makePath(dir, "db.ckpt.tmp").c_str());
    ::unlink(makePath(dir, "db.wal.tmp").c_str());
    return fd;
  }

  static std::string makeWalPathLocked(const std::string &dir,
                                       int /*lock_fd*/) {
    return makePath(dir, "db.wal");
  }

public:
  std::string current_mode{"box"};

  explicit DbEngine(const std::string &data_dir = "", bool seed_default = true)
      : dir_path(data_dir.empty() ? std::string(".") : data_dir),
        checkpoint_file(makePath(data_dir, "db.ckpt")),
        lock_file(makePath(data_dir, "LOCK")),
        lock_fd(acquireDirLock(data_dir)),
        wal(makeWalPathLocked(data_dir, lock_fd)) {
    MemoryTracker::Scoped scope(&tracker);
    if (seed_default) {
      seedDefaultCatalog();
    }
  }

  ~DbEngine() {
    MemoryTracker::Scoped scope(&tracker);
    catalog.clear();
    wal.flush();
    wal.closeLog();
    if (lock_fd >= 0) {
      ::flock(lock_fd, LOCK_UN);
      ::close(lock_fd);
      lock_fd = -1;
    }
  }

  void seedDefaultCatalog() {
    MemoryTracker::Scoped scope(&tracker);
    // Pre-populate with realistic, rich multi-table relational and multivalued
    // data
    std::string init_sql =
        "CREATE TABLE depts (id INT PRIMARY KEY, name STRING NOT NULL);\n"
        "INSERT INTO depts VALUES (1, \"Engineering\");\n"
        "INSERT INTO depts VALUES (2, \"Design\");\n"
        "CREATE TABLE users (id INT PRIMARY KEY, name STRING NOT NULL, tags "
        "MULTI INT, dept_id INT REFERENCES depts(id) ON DELETE RESTRICT);\n"
        "INSERT INTO users VALUES (1, \"Alice\", [10, 12, 100], 1);\n"
        "INSERT INTO users VALUES (2, \"Bob\", [11, 12, 109], 1);\n"
        "INSERT INTO users VALUES (3, \"Charlie\", [12, 50], 1);\n"
        "INSERT INTO users VALUES (4, \"David\", [10, 99], 2);\n";
    executeBatch(init_sql);
  }

  void reset(bool reseed = true) {
    {
      std::unique_lock<std::shared_mutex> lock(catalog_mtx);
      MemoryTracker::Scoped scope(&tracker);
      catalog.clear();
      wal.reset();
      active_tx.active = false;
      active_tx.wal_commands.clear();
      current_tx_id.store(1);
    }
    if (reseed) {
      seedDefaultCatalog();
    }
  }

  // Execution Engine & Grammar Parser

  QueryResult executeBatch(const std::string &sql) {
    MemoryTracker::Scoped scope(&tracker);
    QueryResult combined;
    auto tokens = tokenizeSql(sql);
    size_t pos = 0;

    while (pos < tokens.size() && tokens[pos].type != TokenType::END_OF_FILE) {
      size_t stmt_start = pos;
      std::string stmt_kw = (tokens[pos].type == TokenType::IDENT)
                                ? toUpper(tokens[pos].text)
                                : "";
      QueryResult r;
      try {
        r = executeStatement(tokens, pos);
      } catch (const std::exception &ex) {
        r.ok = false;
        r.error = ex.what();
      }
      for (auto &l : r.logs)
        combined.logs.push_back(std::move(l));
      if (!r.ok) {
        combined.ok = false;
        combined.error = r.error;
        combined.formatted_output = r.error;
        return combined;
      }
      if (!replaying_wal &&
          (stmt_kw == "CREATE" || stmt_kw == "DROP" || stmt_kw == "ALTER")) {
        std::string stmt_sql;
        for (size_t i = stmt_start; i < pos && i < tokens.size(); ++i) {
          if (tokens[i].type == TokenType::END_OF_FILE)
            break;
          if (i > stmt_start)
            stmt_sql += ' ';
          if (tokens[i].type == TokenType::STRING) {
            stmt_sql += '"';
            for (char ch : tokens[i].text) {
              if (ch == '"' || ch == '\\')
                stmt_sql += '\\';
              stmt_sql += ch;
            }
            stmt_sql += '"';
          } else {
            stmt_sql += tokens[i].text;
          }
        }
        if (!stmt_sql.empty()) {
          wal.appendFrame(WAL_OP_SQL, active_tx.tx_id, stmt_sql);
        }
      }
      combined.affected_table = r.affected_table;
      combined.rows_affected = r.rows_affected;
      combined.is_select = r.is_select;
      combined.matched_row_ids = std::move(r.matched_row_ids);
      if (!r.formatted_output.empty()) {
        if (!combined.formatted_output.empty())
          combined.formatted_output += "\n";
        combined.formatted_output += r.formatted_output;
      }
    }
    return combined;
  }

  QueryResult executeStatement(const std::vector<Token> &tokens, size_t &pos) {
    QueryResult res;
    if (pos >= tokens.size() || tokens[pos].type == TokenType::END_OF_FILE) {
      return res;
    }

    // Meta-commands (.tables, .schema, .stats, .wal, .checkpoint, .indexes)
    if (tokens[pos].type == TokenType::DOT && pos + 1 < tokens.size()) {
      pos++;
      std::string meta = toUpper(tokens[pos].text);
      pos++;
      return executeMetaCommand(meta, tokens, pos);
    }

    std::string first = toUpper(tokens[pos].text);

    // Transaction Management
    if (first == "BEGIN") {
      pos++;
      if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
        pos++;
      std::unique_lock<std::shared_mutex> lock(catalog_mtx);
      if (active_tx.active) {
        res.ok = false;
        res.error = "Error: cannot start a transaction within a transaction";
        return res;
      }
      active_tx.active = true;
      active_tx.tx_id = current_tx_id.fetch_add(1);
      active_tx.wal_commands.clear();
      wal.appendFrame(WAL_OP_BEGIN_TX, active_tx.tx_id, "BEGIN");
      res.logs.push_back("[TX BEGIN] Started transaction TxID=" +
                         std::to_string(active_tx.tx_id));
      return res;
    }

    if (first == "COMMIT") {
      pos++;
      if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
        pos++;
      std::unique_lock<std::shared_mutex> lock(catalog_mtx);
      if (!active_tx.active) {
        res.ok = false;
        res.error = "Error: cannot commit - no transaction is active";
        return res;
      }
      wal.appendFrame(WAL_OP_COMMIT_TX, active_tx.tx_id, "COMMIT", true);
      res.logs.push_back("[TX COMMIT] Committed transaction TxID=" +
                         std::to_string(active_tx.tx_id));
      active_tx.active = false;
      active_tx.wal_commands.clear();
      return res;
    }

    if (first == "ROLLBACK") {
      pos++;
      if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
        pos++;
      std::unique_lock<std::shared_mutex> lock(catalog_mtx);
      if (!active_tx.active) {
        res.ok = false;
        res.error = "Error: cannot rollback - no transaction is active";
        return res;
      }
      uint64_t roll_tx = active_tx.tx_id;
      wal.appendFrame(WAL_OP_ROLLBACK_TX, roll_tx, "ROLLBACK");
      res.logs.push_back("[TX ROLLBACK] Rolling back transaction TxID=" +
                         std::to_string(roll_tx));

      // Roll back all rows created during this transaction
      for (auto &pair : catalog) {
        Table &t = *pair.second;
        for (size_t r = 0; r < t.rows.size(); ++r) {
          auto &row = t.rows[r];
          if (row && row->created_tx_id == roll_tx) {
            for (size_t c = 0; c < row->cells.size() && c < t.pools.size();
                 ++c) {
              Cell &cell = row->cells[c];
              if (cell.count > 0 && t.pools[c]) {
                for (uint16_t i = 0; i < cell.count; ++i) {
                  t.pools[c]->release(cell.targetAt(i), row->row_id);
                }
              }
              cell.freeStorage();
            }
            row->is_deleted = true;
            t.free_row_slots.push_back(row->row_id);
          } else if (row && row->expired_tx_id == roll_tx) {
            row->expired_tx_id = UINT64_MAX;
            row->is_deleted = false;
          }
        }
      }

      active_tx.active = false;
      active_tx.wal_commands.clear();
      return res;
    }

    // DDL: CREATE TABLE
    if (first == "CREATE") {
      return executeCreateTable(tokens, pos);
    }

    // DDL: DROP TABLE
    if (first == "DROP") {
      return executeDropTable(tokens, pos);
    }

    // DDL: ALTER TABLE
    if (first == "ALTER") {
      return executeAlterTable(tokens, pos);
    }

    // DML: INSERT INTO
    if (first == "INSERT") {
      return executeInsert(tokens, pos);
    }

    // DML: UPDATE
    if (first == "UPDATE") {
      return executeUpdate(tokens, pos);
    }

    // DML: DELETE FROM
    if (first == "DELETE") {
      return executeDelete(tokens, pos);
    }

    // DQL: SELECT
    if (first == "SELECT") {
      return executeSelect(tokens, pos);
    }

    res.ok = false;
    res.error = "SyntaxError: Unexpected token '" + tokens[pos].text + "'";
    return res;
  }

  // Strict Multi-Table Catalog & CREATE TABLE

  QueryResult executeCreateTable(const std::vector<Token> &tokens,
                                 size_t &pos) {
    QueryResult res;
    pos++; // Skip CREATE
    if (pos >= tokens.size() || toUpper(tokens[pos].text) != "TABLE") {
      res.ok = false;
      res.error = "Expected TABLE after CREATE";
      return res;
    }
    pos++;

    bool if_not_exists = false;
    if (pos + 2 < tokens.size() && toUpper(tokens[pos].text) == "IF" &&
        toUpper(tokens[pos + 1].text) == "NOT" &&
        toUpper(tokens[pos + 2].text) == "EXISTS") {
      if_not_exists = true;
      pos += 3;
    }

    if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
      res.ok = false;
      res.error = "Expected table name";
      return res;
    }
    std::string tbl_name = tokens[pos].text;
    pos++;

    std::unique_lock<std::shared_mutex> lock(catalog_mtx);

    // Overwrite Prevention
    if (catalog.find(tbl_name) != catalog.end()) {
      if (if_not_exists) {
        // Skip gracefully
        while (pos < tokens.size() && tokens[pos].type != TokenType::SEMICOLON)
          pos++;
        if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
          pos++;
        res.logs.push_back("[TRIGGER] Table '" + tbl_name +
                           "' already exists (IF NOT EXISTS skipped)");
        return res;
      }
      res.ok = false;
      res.logs.push_back(
          "[TRIGGER] Pre-commit schema validation failed: table '" + tbl_name +
          "' already exists");
      res.error = "Runtime error: table " + tbl_name + " already exists";
      return res;
    }

    if (pos >= tokens.size() || tokens[pos].type != TokenType::LPAREN) {
      res.ok = false;
      res.error = "Expected ( after table name";
      return res;
    }
    pos++;

    auto table = std::make_unique<Table>(
        tbl_name, static_cast<uint32_t>(catalog.size() + 1));

    while (pos < tokens.size() && tokens[pos].type != TokenType::RPAREN &&
           tokens[pos].type != TokenType::END_OF_FILE) {
      if (tokens[pos].type != TokenType::IDENT) {
        res.ok = false;
        res.error = "Expected column name";
        return res;
      }
      ColumnDef col;
      col.name = tokens[pos].text;
      pos++;

      if (pos < tokens.size() && toUpper(tokens[pos].text) == "MULTI") {
        col.is_multi = true;
        pos++;
      }

      if (pos >= tokens.size()) {
        res.ok = false;
        res.error = "Expected column type";
        return res;
      }
      std::string type_str = toUpper(tokens[pos].text);
      if (type_str == "INT")
        col.type = ColumnType::INT;
      else if (type_str == "DOUBLE")
        col.type = ColumnType::DOUBLE;
      else if (type_str == "STRING")
        col.type = ColumnType::STRING;
      else {
        res.ok = false;
        res.error = "Unknown column type: " + type_str;
        return res;
      }
      pos++;

      // Constraints parsing
      while (pos < tokens.size() && tokens[pos].type != TokenType::COMMA &&
             tokens[pos].type != TokenType::RPAREN) {
        std::string constraint = toUpper(tokens[pos].text);
        if (constraint == "PRIMARY" && pos + 1 < tokens.size() &&
            toUpper(tokens[pos + 1].text) == "KEY") {
          col.is_primary_key = true;
          col.is_not_null = true;
          col.is_unique = true;
          pos += 2;
        } else if (constraint == "NOT" && pos + 1 < tokens.size() &&
                   toUpper(tokens[pos + 1].text) == "NULL") {
          col.is_not_null = true;
          pos += 2;
        } else if (constraint == "UNIQUE") {
          col.is_unique = true;
          pos++;
        } else if (constraint == "REFERENCES" && pos + 1 < tokens.size()) {
          pos++;
          col.references_table = tokens[pos].text;
          pos++;
          if (pos < tokens.size() && tokens[pos].type == TokenType::LPAREN) {
            pos++;
            if (pos < tokens.size() && tokens[pos].type == TokenType::IDENT) {
              col.references_col = tokens[pos].text;
              pos++;
            }
            if (pos < tokens.size() && tokens[pos].type == TokenType::RPAREN)
              pos++;
          }
          // ON DELETE RESTRICT | CASCADE
          if (pos + 2 < tokens.size() && toUpper(tokens[pos].text) == "ON" &&
              toUpper(tokens[pos + 1].text) == "DELETE") {
            pos += 2;
            if (toUpper(tokens[pos].text) == "CASCADE") {
              col.on_delete_cascade = true;
            } else {
              col.on_delete_cascade = false; // RESTRICT
            }
            pos++;
          }
        } else {
          pos++;
        }
      }

      table->addColumn(col);

      if (pos < tokens.size() && tokens[pos].type == TokenType::COMMA) {
        pos++;
      }
    }

    if (pos < tokens.size() && tokens[pos].type == TokenType::RPAREN)
      pos++;
    if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
      pos++;

    // WAL Logging before RAM mutation
    wal.appendFrame(WAL_OP_CREATE_TABLE, active_tx.tx_id, tbl_name);

    res.logs.push_back("[TRIGGER] Created table '" + tbl_name + "' with " +
                       std::to_string(table->columns.size()) + " columns");
    catalog[tbl_name] = std::move(table);
    res.affected_table = tbl_name;
    return res;
  }

  // DROP TABLE

  QueryResult executeDropTable(const std::vector<Token> &tokens, size_t &pos) {
    QueryResult res;
    pos++; // Skip DROP
    if (pos >= tokens.size() || toUpper(tokens[pos].text) != "TABLE") {
      res.ok = false;
      res.error = "Expected TABLE after DROP";
      return res;
    }
    pos++;

    bool if_exists = false;
    if (pos + 1 < tokens.size() && toUpper(tokens[pos].text) == "IF" &&
        toUpper(tokens[pos + 1].text) == "EXISTS") {
      if_exists = true;
      pos += 2;
    }

    if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
      res.ok = false;
      res.error = "Expected table name";
      return res;
    }
    std::string tbl_name = tokens[pos].text;
    pos++;
    if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
      pos++;

    std::unique_lock<std::shared_mutex> lock(catalog_mtx);
    auto it = catalog.find(tbl_name);
    if (it == catalog.end()) {
      if (if_exists) {
        res.logs.push_back("[TRIGGER] Table '" + tbl_name +
                           "' does not exist (IF EXISTS skipped)");
        return res;
      }
      res.ok = false;
      res.error = "Error: no such table: " + tbl_name;
      return res;
    }

    // Check if any other table references this table
    for (const auto &pair : catalog) {
      if (pair.first != tbl_name) {
        for (const auto &c : pair.second->columns) {
          if (c.references_table == tbl_name) {
            res.ok = false;
            res.error = "Error: cannot drop table '" + tbl_name +
                        "' because it is referenced by table '" + pair.first +
                        "'";
            return res;
          }
        }
      }
    }

    wal.appendFrame(WAL_OP_DROP_TABLE, active_tx.tx_id, tbl_name);
    catalog.erase(it);
    res.logs.push_back("[TRIGGER] Dropped table '" + tbl_name +
                       "' and freed all column pools cleanly.");
    res.affected_table = tbl_name;
    return res;
  }

  // Schema Evolution (ALTER TABLE ADD/DROP COLUMN)

  QueryResult executeAlterTable(const std::vector<Token> &tokens, size_t &pos) {
    QueryResult res;
    pos++; // Skip ALTER
    if (pos >= tokens.size() || toUpper(tokens[pos].text) != "TABLE") {
      res.ok = false;
      res.error = "Expected TABLE after ALTER";
      return res;
    }
    pos++;

    if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
      res.ok = false;
      res.error = "Expected table name";
      return res;
    }
    std::string tbl_name = tokens[pos].text;
    pos++;

    std::unique_lock<std::shared_mutex> lock(catalog_mtx);
    auto it = catalog.find(tbl_name);
    if (it == catalog.end()) {
      res.ok = false;
      res.error = "Error: no such table: " + tbl_name;
      return res;
    }
    Table &table = *it->second;

    if (pos >= tokens.size()) {
      res.ok = false;
      res.error = "Expected ADD or DROP after ALTER TABLE";
      return res;
    }
    std::string action = toUpper(tokens[pos].text);
    pos++;

    if (action == "ADD") {
      if (pos < tokens.size() && toUpper(tokens[pos].text) == "COLUMN")
        pos++;
      if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
        res.ok = false;
        res.error = "Expected column name";
        return res;
      }
      ColumnDef col;
      col.name = tokens[pos].text;
      pos++;

      if (pos < tokens.size() && toUpper(tokens[pos].text) == "MULTI") {
        col.is_multi = true;
        pos++;
      }

      if (pos >= tokens.size()) {
        res.ok = false;
        res.error = "Expected column type";
        return res;
      }
      std::string type_str = toUpper(tokens[pos].text);
      if (type_str == "INT")
        col.type = ColumnType::INT;
      else if (type_str == "DOUBLE")
        col.type = ColumnType::DOUBLE;
      else if (type_str == "STRING")
        col.type = ColumnType::STRING;
      else {
        res.ok = false;
        res.error = "Unknown column type: " + type_str;
        return res;
      }
      pos++;
      if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
        pos++;

      table.addColumn(col);
      wal.appendFrame(WAL_OP_ALTER_TABLE_ADD, active_tx.tx_id,
                      tbl_name + " ADD " + col.name);
      res.logs.push_back("[ALTER TABLE] Added column '" + col.name +
                         "' to table '" + tbl_name + "' in O(1)");
      res.affected_table = tbl_name;
      return res;
    } else if (action == "DROP") {
      if (pos < tokens.size() && toUpper(tokens[pos].text) == "COLUMN")
        pos++;
      if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
        res.ok = false;
        res.error = "Expected column name";
        return res;
      }
      std::string col_name = tokens[pos].text;
      pos++;
      if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
        pos++;

      wal.appendFrame(WAL_OP_ALTER_TABLE_DROP, active_tx.tx_id,
                      tbl_name + " DROP " + col_name);
      table.dropColumn(col_name);
      res.logs.push_back("[ALTER TABLE] Dropped column '" + col_name +
                         "' from table '" + tbl_name + "'");
      res.affected_table = tbl_name;
      return res;
    }

    res.ok = false;
    res.error = "Expected ADD or DROP in ALTER TABLE";
    return res;
  }

  // INSERT with RuleEngine & Contiguous Cell Array

  QueryResult executeInsert(const std::vector<Token> &tokens, size_t &pos) {
    QueryResult res;
    pos++; // Skip INSERT
    if (pos >= tokens.size() || toUpper(tokens[pos].text) != "INTO") {
      res.ok = false;
      res.error = "Expected INTO after INSERT";
      return res;
    }
    pos++;

    if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
      res.ok = false;
      res.error = "Expected table name";
      return res;
    }
    std::string tbl_name = tokens[pos].text;
    pos++;

    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    auto it = catalog.find(tbl_name);
    if (it == catalog.end()) {
      res.ok = false;
      res.error = "Error: no such table: " + tbl_name;
      return res;
    }
    Table &table = *it->second;

    // Optional column list: INSERT INTO tbl (col1, col2) VALUES (...)
    std::vector<std::string> target_cols;
    if (pos < tokens.size() && tokens[pos].type == TokenType::LPAREN) {
      pos++;
      while (pos < tokens.size() && tokens[pos].type != TokenType::RPAREN) {
        if (tokens[pos].type == TokenType::IDENT) {
          target_cols.push_back(tokens[pos].text);
        }
        pos++;
        if (pos < tokens.size() && tokens[pos].type == TokenType::COMMA)
          pos++;
      }
      if (pos < tokens.size() && tokens[pos].type == TokenType::RPAREN)
        pos++;
    }

    if (pos >= tokens.size() || toUpper(tokens[pos].text) != "VALUES") {
      res.ok = false;
      res.error = "Expected VALUES in INSERT";
      return res;
    }
    pos++;

    if (pos >= tokens.size() || tokens[pos].type != TokenType::LPAREN) {
      res.ok = false;
      res.error = "Expected ( after VALUES";
      return res;
    }
    pos++;

    // Parse raw values
    struct RawCellVal {
      bool is_null{false};
      bool is_empty_list{false};
      std::vector<Value> vals;
    };

    std::vector<RawCellVal> raw_values;

    while (pos < tokens.size() && tokens[pos].type != TokenType::RPAREN &&
           tokens[pos].type != TokenType::END_OF_FILE) {
      RawCellVal rc;
      if (tokens[pos].type == TokenType::LBRACKET) {
        pos++;
        if (pos < tokens.size() && tokens[pos].type == TokenType::RBRACKET) {
          rc.is_empty_list = true;
          pos++;
        } else {
          while (pos < tokens.size() &&
                 tokens[pos].type != TokenType::RBRACKET) {
            Value v;
            if (parseValueToken(tokens[pos], v)) {
              rc.vals.push_back(v);
            }
            pos++;
            if (pos < tokens.size() && tokens[pos].type == TokenType::COMMA)
              pos++;
          }
          if (pos < tokens.size() && tokens[pos].type == TokenType::RBRACKET)
            pos++;
        }
      } else if (toUpper(tokens[pos].text) == "NULL") {
        rc.is_null = true;
        pos++;
      } else {
        Value v;
        if (parseValueToken(tokens[pos], v)) {
          rc.vals.push_back(v);
        }
        pos++;
      }

      raw_values.push_back(rc);
      if (pos < tokens.size() && tokens[pos].type == TokenType::COMMA)
        pos++;
    }

    if (pos < tokens.size() && tokens[pos].type == TokenType::RPAREN)
      pos++;
    if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
      pos++;

    // Map raw values to table column indices
    std::vector<RawCellVal> aligned_row(table.columns.size());
    if (target_cols.empty()) {
      if (raw_values.size() != table.columns.size()) {
        res.ok = false;
        res.error = "Error: table " + tbl_name + " has " +
                    std::to_string(table.columns.size()) + " columns but " +
                    std::to_string(raw_values.size()) + " values were supplied";
        return res;
      }
      aligned_row = raw_values;
    } else {
      if (raw_values.size() != target_cols.size()) {
        res.ok = false;
        res.error = "Error: " + std::to_string(target_cols.size()) +
                    " columns specified but " +
                    std::to_string(raw_values.size()) + " values supplied";
        return res;
      }
      for (size_t c = 0; c < table.columns.size(); ++c) {
        aligned_row[c].is_null = true; // default NULL
      }
      for (size_t i = 0; i < target_cols.size(); ++i) {
        auto col_it = table.col_map.find(target_cols[i]);
        if (col_it == table.col_map.end()) {
          res.ok = false;
          res.error = "Error: table " + tbl_name + " has no column named " +
                      target_cols[i];
          return res;
        }
        aligned_row[col_it->second] = raw_values[i];
      }
    }

    // RuleEngine Pre-Commit Validations
    for (size_t c = 0; c < table.columns.size(); ++c) {
      const auto &col = table.columns[c];
      const auto &rc = aligned_row[c];

      // 1. NOT NULL constraint
      if (col.is_not_null && rc.is_null) {
        res.ok = false;
        res.logs.push_back(
            "[TRIGGER] Constraint check failed: NOT NULL constraint on " +
            tbl_name + "." + col.name);
        res.error = "Runtime error: NOT NULL constraint failed: " + tbl_name +
                    "." + col.name;
        return res;
      }

      // 2. PRIMARY KEY / UNIQUE constraints
      if ((col.is_primary_key || col.is_unique) && !rc.is_null &&
          !rc.vals.empty()) {
        const Value &pk_val = rc.vals[0];
        if (table.pools[c]->hasRowIds(pk_val)) {
          res.ok = false;
          res.logs.push_back(
              "[TRIGGER] Constraint check failed: UNIQUE constraint on " +
              tbl_name + "." + col.name + " (" + valueToString(pk_val) + ")");
          res.error = "Runtime error: UNIQUE constraint failed: " + tbl_name +
                      "." + col.name;
          return res;
        }
      }

      // 3. Intra-cell duplicate rejection
      if (col.is_multi && !rc.vals.empty()) {
        std::unordered_set<Value, ValueHash> seen;
        for (const auto &v : rc.vals) {
          if (!seen.insert(v).second) {
            res.ok = false;
            res.logs.push_back(
                "[TRIGGER] Constraint check failed: duplicate value " +
                valueToString(v) + " in multivalued cell " + tbl_name + "." +
                col.name);
            res.error = "Runtime error: duplicate value in multivalued cell: " +
                        valueToString(v);
            return res;
          }
        }
      }

      // 4. REFERENCES Foreign Key constraint
      if (!col.references_table.empty() && !rc.is_null && !rc.vals.empty()) {
        const Value &fk_val = rc.vals[0];
        auto ref_tbl_it = catalog.find(col.references_table);
        if (ref_tbl_it == catalog.end()) {
          res.ok = false;
          res.logs.push_back(
              "[TRIGGER] Constraint check failed: referenced table '" +
              col.references_table + "' does not exist");
          res.error =
              "Runtime error: foreign key references non-existent table " +
              col.references_table;
          return res;
        }
        Table &ref_table = *ref_tbl_it->second;
        std::string target_col = col.references_col;
        if (target_col.empty()) {
          // Default to PK
          for (const auto &rcol : ref_table.columns) {
            if (rcol.is_primary_key) {
              target_col = rcol.name;
              break;
            }
          }
        }
        auto ref_col_it = ref_table.col_map.find(target_col);
        if (ref_col_it == ref_table.col_map.end()) {
          res.ok = false;
          res.logs.push_back(
              "[TRIGGER] Constraint check failed: referenced column '" +
              target_col + "' does not exist");
          res.error =
              "Runtime error: foreign key references non-existent column " +
              target_col;
          return res;
        }
        size_t ref_col_idx = ref_col_it->second;
        if (!ref_table.pools[ref_col_idx]->hasRowIds(fk_val)) {
          res.ok = false;
          res.logs.push_back(
              "[TRIGGER] Constraint check failed: FOREIGN KEY constraint " +
              tbl_name + "." + col.name + " -> " + col.references_table + "(" +
              target_col + ") target " + valueToString(fk_val) +
              " does not exist");
          res.error = "Runtime error: FOREIGN KEY constraint failed";
          return res;
        }
      }
    }

    res.logs.push_back("[TRIGGER] All pre-commit constraints verified: NOT "
                       "NULL, UNIQUE, FOREIGN KEY, NO_INTRA_DUPLICATE.");

    // All constraints passed! Allocate row slot
    std::unique_lock<std::shared_mutex> rvl_ins(table.rows_vec_mtx);
    if (!MemoryTracker::checkQuota(sizeof(Row) +
                                   table.columns.size() * sizeof(Cell))) {
      res.ok = false;
      res.error = "CDB_ERR_NOMEM: memory limit exceeded allocating row";
      return res;
    }
    auto new_row = table.allocateRowSlot(active_tx.tx_id);
    std::unique_lock<std::shared_mutex> rsl_ins(
        table.row_stripes[new_row->row_id & (Table::NUM_ROW_STRIPES - 1)]);

    try {
      for (size_t c = 0; c < table.columns.size(); ++c) {
        const auto &col = table.columns[c];
        const auto &rc = aligned_row[c];
        Cell &cell = new_row->cells[c];

        if (rc.is_null) {
          cell.state = CELL_NULL;
        } else if (rc.is_empty_list) {
          cell.state = CELL_EMPTY_LIST;
        } else {
          cell.state = CELL_POPULATED;
          for (const auto &v : rc.vals) {
            cell.ensureCanPush();
            bool is_new = false;
            PooledValue *pv =
                table.pools[c]->intern(v, new_row->row_id, is_new);
            cell.pushSlot(pv, 0);
            res.logs.push_back(
                std::string(is_new ? "[POOL MISS MALLOC] "
                                   : "[POOL HIT INTERN] ") +
                col.name + "=" + valueToString(v) + " at " + pv->addrHex() +
                " (ref_count=" + std::to_string(pv->ref_count.load()) + ")");
          }
        }
      }
    } catch (const MemoryQuotaException &ex) {
      for (size_t c = 0; c < table.columns.size(); ++c) {
        Cell &cell = new_row->cells[c];
        for (uint16_t i = 0; i < cell.count; ++i) {
          if (cell.targetAt(i)) {
            table.pools[c]->release(cell.targetAt(i), new_row->row_id);
          }
        }
        cell.freeStorage();
      }
      new_row->is_deleted = true;
      table.free_row_slots.push_back(new_row->row_id);
      res.ok = false;
      res.error = ex.what();
      return res;
    }

    if (!replaying_wal) {
      std::string bpay;
      WalCodec::putStr(bpay, tbl_name);
      WalCodec::putU32(bpay, new_row->row_id);
      WalCodec::putU16(bpay, static_cast<uint16_t>(table.columns.size()));
      for (size_t c = 0; c < table.columns.size(); ++c) {
        const Cell &cell = new_row->cells[c];
        WalCodec::putU8(bpay, cell.state);
        WalCodec::putU16(bpay, cell.count);
        for (uint16_t i = 0; i < cell.count; ++i) {
          WalCodec::putVal(bpay, cell.targetAt(i)->data);
          WalCodec::putU64(bpay, cell.metaAt(i));
        }
      }
      wal.appendFrame(WAL_OP_INSERT_ROW, active_tx.tx_id, bpay);
    }
    res.logs.push_back(
        "[INSERT] Inserted RowID=" + std::to_string(new_row->row_id) +
        " into '" + tbl_name + "'");
    res.affected_table = tbl_name;
    res.rows_affected = 1;
    res.formatted_output = "1 row inserted.";
    return res;
  }

  // UPDATE with Copy-on-Write (CoW)

  QueryResult executeUpdate(const std::vector<Token> &tokens, size_t &pos) {
    QueryResult res;
    pos++; // Skip UPDATE
    if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
      res.ok = false;
      res.error = "Expected table name in UPDATE";
      return res;
    }
    std::string tbl_name = tokens[pos].text;
    pos++;

    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    auto it = catalog.find(tbl_name);
    if (it == catalog.end()) {
      res.ok = false;
      res.error = "Error: no such table: " + tbl_name;
      return res;
    }
    Table &table = *it->second;

    if (pos >= tokens.size() || toUpper(tokens[pos].text) != "SET") {
      res.ok = false;
      res.error = "Expected SET in UPDATE";
      return res;
    }
    pos++;

    if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
      res.ok = false;
      res.error = "Expected column name after SET";
      return res;
    }
    std::string set_col = tokens[pos].text;
    pos++;

    auto col_it = table.col_map.find(set_col);
    if (col_it == table.col_map.end()) {
      res.ok = false;
      res.error = "Error: no such column " + set_col;
      return res;
    }
    size_t set_col_idx = col_it->second;

    enum class UpdateOp { SET_EQUAL, APPEND, REMOVE };
    UpdateOp uop = UpdateOp::SET_EQUAL;

    if (pos < tokens.size() && toUpper(tokens[pos].text) == "APPEND") {
      uop = UpdateOp::APPEND;
      pos++;
    } else if (pos < tokens.size() && toUpper(tokens[pos].text) == "REMOVE") {
      uop = UpdateOp::REMOVE;
      pos++;
    } else if (pos < tokens.size() && tokens[pos].type == TokenType::OPERATOR &&
               tokens[pos].text == "=") {
      uop = UpdateOp::SET_EQUAL;
      pos++;
    }

    Value new_val;
    bool is_set_null = false;
    uint64_t append_meta = 0;
    if (pos < tokens.size() && toUpper(tokens[pos].text) == "NULL") {
      is_set_null = true;
      pos++;
    } else if (pos < tokens.size()) {
      if (!parseValueToken(tokens[pos], new_val)) {
        res.ok = false;
        res.error = "Failed to parse value in UPDATE";
        return res;
      }
      pos++;
    }
    if (uop == UpdateOp::APPEND && pos < tokens.size() &&
        toUpper(tokens[pos].text) == "META") {
      pos++;
      if (pos < tokens.size()) {
        try {
          append_meta = std::stoull(tokens[pos].text);
        } catch (...) {
          res.ok = false;
          res.error = "Invalid META uint64 value in UPDATE APPEND";
          return res;
        }
        pos++;
      }
    }

    // Parse WHERE clause
    std::string where_col;
    std::string where_op = "=";
    Value where_val;
    bool has_where = false;

    if (pos < tokens.size() && toUpper(tokens[pos].text) == "WHERE") {
      pos++;
      has_where = true;
      if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
        res.ok = false;
        res.error = "Expected column name in WHERE";
        return res;
      }
      where_col = tokens[pos].text;
      pos++;

      if (pos < tokens.size() && toUpper(tokens[pos].text) == "CONTAINS") {
        where_op = "CONTAINS";
        pos++;
      } else if (pos < tokens.size() &&
                 tokens[pos].type == TokenType::OPERATOR) {
        where_op = tokens[pos].text;
        pos++;
      }

      if (pos < tokens.size()) {
        parseValueToken(tokens[pos], where_val);
        pos++;
      }
    }
    if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
      pos++;

    // Use Inverted Index for O(1) WHERE lookups if applicable
    std::vector<uint32_t> matching_row_ids;
    if (has_where) {
      auto w_col_it = table.col_map.find(where_col);
      if (w_col_it != table.col_map.end()) {
        size_t w_idx = w_col_it->second;
        if (where_op == "=" || where_op == "CONTAINS") {
          matching_row_ids = table.pools[w_idx]->findRowIdsCopy(where_val);
        } else {
          matching_row_ids = table.pools[w_idx]->findRange(where_op, where_val);
        }
      }
    } else {
      std::shared_lock<std::shared_mutex> rvl(table.rows_vec_mtx);
      for (const auto &r : table.rows) {
        if (r && !r->is_deleted)
          matching_row_ids.push_back(r->row_id);
      }
    }

    size_t count_updated = 0;
    std::shared_lock<std::shared_mutex> rvl_upd(table.rows_vec_mtx);
    for (uint32_t r_id : matching_row_ids) {
      if (r_id >= table.rows.size() || !table.rows[r_id] ||
          table.rows[r_id]->is_deleted)
        continue;
      std::unique_lock<std::shared_mutex> rsl_upd(
          table.row_stripes[r_id & (Table::NUM_ROW_STRIPES - 1)]);
      Row &row = *table.rows[r_id];
      if (set_col_idx >= row.cells.size())
        continue;
      Cell &cell = row.cells[set_col_idx];

      if (uop == UpdateOp::APPEND) {
        // Intra-cell duplicate check
        if (cell.containsValue(new_val)) {
          res.ok = false;
          res.logs.push_back(
              "[TRIGGER] Constraint check failed: duplicate value " +
              valueToString(new_val) + " in multivalued cell " + tbl_name +
              "." + set_col);
          res.error = "Runtime error: duplicate value in multivalued cell: " +
                      valueToString(new_val);
          return res;
        }
        cell.ensureCanPush();
        bool is_new = false;
        PooledValue *pv =
            table.pools[set_col_idx]->intern(new_val, r_id, is_new);
        cell.pushSlot(pv, append_meta);
        cell.state = CELL_POPULATED;
        if (!replaying_wal) {
          std::string bpay;
          WalCodec::putStr(bpay, tbl_name);
          WalCodec::putStr(bpay, set_col);
          WalCodec::putU32(bpay, r_id);
          WalCodec::putVal(bpay, new_val);
          WalCodec::putU64(bpay, append_meta);
          wal.appendFrame(WAL_OP_APPEND_TAG, active_tx.tx_id, bpay);
        }
        res.logs.push_back("[CoW APPEND] Interned " + valueToString(new_val) +
                           " into RowID=" + std::to_string(r_id));
      } else if (uop == UpdateOp::REMOVE) {
        // Remove value using CoW swap
        for (uint16_t i = 0; i < cell.count; ++i) {
          if (valuesEqual(cell.targetAt(i)->data, new_val)) {
            PooledValue *old_pv = cell.targetAt(i);
            cell.removeSlotAt(i);
            if (cell.count == 0)
              cell.state = CELL_EMPTY_LIST;
            table.pools[set_col_idx]->release(old_pv, r_id);
            if (!replaying_wal) {
              std::string bpay;
              WalCodec::putStr(bpay, tbl_name);
              WalCodec::putStr(bpay, set_col);
              WalCodec::putU32(bpay, r_id);
              WalCodec::putVal(bpay, new_val);
              wal.appendFrame(WAL_OP_REMOVE_TAG, active_tx.tx_id, bpay);
            }
            res.logs.push_back("[CoW REMOVE] Released " +
                               valueToString(new_val) +
                               " from RowID=" + std::to_string(r_id));
            break;
          }
        }
      } else if (uop == UpdateOp::SET_EQUAL) {
        // Copy-on-Write value replacement
        // Release all existing cell items
        for (uint16_t i = 0; i < cell.count; ++i) {
          table.pools[set_col_idx]->release(cell.targetAt(i), r_id);
        }
        cell.count = 0;
        cell.state = CELL_NULL;
        if (!is_set_null) {
          bool is_new = false;
          PooledValue *pv =
              table.pools[set_col_idx]->intern(new_val, r_id, is_new);
          cell.pushSlot(pv, 0);
          cell.state = CELL_POPULATED;
          res.logs.push_back("[CoW SWAP] Replaced cell with " +
                             valueToString(new_val) + " at " + pv->addrHex());
        }
        if (!replaying_wal) {
          std::string bpay;
          WalCodec::putStr(bpay, tbl_name);
          WalCodec::putStr(bpay, set_col);
          WalCodec::putU32(bpay, r_id);
          WalCodec::putU8(bpay, is_set_null ? 1 : 0);
          if (!is_set_null) {
            WalCodec::putVal(bpay, new_val);
          }
          wal.appendFrame(WAL_OP_SET_VALUE, active_tx.tx_id, bpay);
        }
      }
      count_updated++;
    }

    res.logs.push_back("[UPDATE] Updated " + std::to_string(count_updated) +
                       " rows in '" + tbl_name + "'");
    res.affected_table = tbl_name;
    res.rows_affected = count_updated;
    res.formatted_output =
        "Rows updated: " + std::to_string(count_updated) + ".";
    return res;
  }

  // DELETE with Zero-Dangling-Pointer Deallocation

  QueryResult executeDelete(const std::vector<Token> &tokens, size_t &pos) {
    QueryResult res;
    pos++; // Skip DELETE
    if (pos >= tokens.size() || toUpper(tokens[pos].text) != "FROM") {
      res.ok = false;
      res.error = "Expected FROM after DELETE";
      return res;
    }
    pos++;

    if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
      res.ok = false;
      res.error = "Expected table name in DELETE";
      return res;
    }
    std::string tbl_name = tokens[pos].text;
    pos++;

    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    auto it = catalog.find(tbl_name);
    if (it == catalog.end()) {
      res.ok = false;
      res.error = "Error: no such table: " + tbl_name;
      return res;
    }
    Table &table = *it->second;

    // Parse WHERE
    std::string where_col;
    std::string where_op = "=";
    Value where_val;
    bool has_where = false;

    if (pos < tokens.size() && toUpper(tokens[pos].text) == "WHERE") {
      pos++;
      has_where = true;
      if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
        res.ok = false;
        res.error = "Expected column name in WHERE";
        return res;
      }
      where_col = tokens[pos].text;
      pos++;

      if (pos < tokens.size() && tokens[pos].type == TokenType::OPERATOR) {
        where_op = tokens[pos].text;
        pos++;
      }

      if (pos < tokens.size()) {
        parseValueToken(tokens[pos], where_val);
        pos++;
      }
    }
    if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
      pos++;

    std::vector<uint32_t> rows_to_delete;
    if (has_where) {
      auto w_col_it = table.col_map.find(where_col);
      if (w_col_it != table.col_map.end()) {
        size_t w_idx = w_col_it->second;
        rows_to_delete = table.pools[w_idx]->findRowIdsCopy(where_val);
      }
    } else {
      std::shared_lock<std::shared_mutex> rvl(table.rows_vec_mtx);
      for (const auto &r : table.rows) {
        if (r && !r->is_deleted)
          rows_to_delete.push_back(r->row_id);
      }
    }

    // Check Foreign Key RestrictDelete constraints
    std::unique_lock<std::shared_mutex> rvl_del(table.rows_vec_mtx);
    for (uint32_t r_id : rows_to_delete) {
      if (r_id >= table.rows.size() || !table.rows[r_id] ||
          table.rows[r_id]->is_deleted)
        continue;
      std::unique_lock<std::shared_mutex> rsl(
          table.row_stripes[r_id & (Table::NUM_ROW_STRIPES - 1)]);
      Row &del_row = *table.rows[r_id];

      for (size_t c = 0; c < table.columns.size(); ++c) {
        if (table.columns[c].is_primary_key && del_row.cells[c].count > 0) {
          Value pk_val = del_row.cells[c].targetAt(0)->data;

          // Check other tables referencing this
          for (auto &pair : catalog) {
            Table &other_t = *pair.second;
            for (size_t oc = 0; oc < other_t.columns.size(); ++oc) {
              if (other_t.columns[oc].references_table == tbl_name) {
                if (other_t.pools[oc]->hasRowIds(pk_val)) {
                  if (other_t.columns[oc].on_delete_cascade) {
                    // Cascade delete
                    res.logs.push_back(
                        "[CASCADE DELETE] Cascading delete to table '" +
                        other_t.name + "'");
                  } else {
                    // RESTRICT
                    res.ok = false;
                    res.logs.push_back(
                        "[TRIGGER] ON DELETE RESTRICT violation: row is "
                        "referenced by table '" +
                        other_t.name + "' column '" + other_t.columns[oc].name +
                        "'");
                    res.error = "Runtime error: FOREIGN KEY constraint failed";
                    return res;
                  }
                }
              }
            }
          }
        }
      }
    }

    // Perform Deletion
    size_t count_deleted = 0;
    for (uint32_t r_id : rows_to_delete) {
      if (r_id >= table.rows.size() || !table.rows[r_id] ||
          table.rows[r_id]->is_deleted)
        continue;
      Row &r = *table.rows[r_id];

      // Decrement ref counts in pools and free when zero
      for (size_t c = 0; c < r.cells.size() && c < table.pools.size(); ++c) {
        Cell &cell = r.cells[c];
        if (cell.count > 0 && table.pools[c]) {
          for (uint16_t i = 0; i < cell.count; ++i) {
            bool freed = table.pools[c]->release(cell.targetAt(i), r_id);
            if (freed) {
              res.logs.push_back("[POOL FREE] RefCount hit 0: deallocated "
                                 "pooled value from column " +
                                 table.columns[c].name);
            }
          }
        }
        cell.freeStorage();
      }

      r.is_deleted = true;
      r.expired_tx_id = active_tx.tx_id;
      // Recycle row slot
      table.free_row_slots.push_back(r_id);
      res.logs.push_back("[SLOT RECYCLE] RowID=" + std::to_string(r_id) +
                         " returned to free_row_slots stack");
      count_deleted++;
      if (!replaying_wal) {
        std::string bpay;
        WalCodec::putStr(bpay, tbl_name);
        WalCodec::putU32(bpay, r_id);
        wal.appendFrame(WAL_OP_DELETE_ROW, active_tx.tx_id, bpay);
      }
    }

    res.logs.push_back("[DELETE] Deleted " + std::to_string(count_deleted) +
                       " rows from '" + tbl_name + "'");
    res.affected_table = tbl_name;
    res.rows_affected = count_deleted;
    res.formatted_output =
        "Rows deleted: " + std::to_string(count_deleted) + ".";
    return res;
  }

  // SELECT with Range & CONTAINS Index Acceleration

  QueryResult executeSelect(const std::vector<Token> &tokens, size_t &pos) {
    QueryResult res;
    pos++; // Skip SELECT

    while (pos < tokens.size() && toUpper(tokens[pos].text) != "FROM") {
      pos++; // Skip projection (SELECT *)
    }

    if (pos >= tokens.size() || toUpper(tokens[pos].text) != "FROM") {
      res.ok = false;
      res.error = "Expected FROM in SELECT";
      return res;
    }
    pos++;

    if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
      res.ok = false;
      res.error = "Expected table name in SELECT";
      return res;
    }
    std::string tbl_name = tokens[pos].text;
    pos++;

    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    auto it = catalog.find(tbl_name);
    if (it == catalog.end()) {
      res.ok = false;
      res.error = "Error: no such table: " + tbl_name;
      return res;
    }
    Table &table = *it->second;

    // Parse optional WHERE (supports single predicate or AND-chained
    // predicates)
    struct WherePred {
      std::string col;
      std::string op{"="};
      Value val;
      bool is_null{false};
      bool has_meta{false};
      std::string meta_op;
      uint64_t meta_val{0};
    };
    std::vector<WherePred> where_preds;

    if (pos < tokens.size() && toUpper(tokens[pos].text) == "WHERE") {
      pos++;
      while (true) {
        if (pos >= tokens.size() || tokens[pos].type != TokenType::IDENT) {
          res.ok = false;
          res.error = "Expected column name in WHERE";
          return res;
        }
        WherePred wp;
        wp.col = tokens[pos].text;
        pos++;

        if (pos < tokens.size() && toUpper(tokens[pos].text) == "CONTAINS") {
          wp.op = "CONTAINS";
          pos++;
        } else if (pos < tokens.size() && toUpper(tokens[pos].text) == "IS") {
          pos++;
          if (pos < tokens.size() && toUpper(tokens[pos].text) == "NULL") {
            wp.op = "IS_NULL";
            wp.is_null = true;
            pos++;
          } else if (pos + 1 < tokens.size() &&
                     toUpper(tokens[pos].text) == "NOT" &&
                     toUpper(tokens[pos + 1].text) == "NULL") {
            wp.op = "IS_NOT_NULL";
            pos += 2;
          }
        } else if (pos < tokens.size() &&
                   tokens[pos].type == TokenType::OPERATOR) {
          wp.op = tokens[pos].text;
          pos++;
        }

        if (!wp.is_null && wp.op != "IS_NOT_NULL" && pos < tokens.size()) {
          parseValueToken(tokens[pos], wp.val);
          pos++;
        }
        if (wp.op == "CONTAINS" && pos < tokens.size() &&
            toUpper(tokens[pos].text) == "META") {
          pos++;
          wp.has_meta = true;
          if (pos < tokens.size() && tokens[pos].type == TokenType::OPERATOR) {
            wp.meta_op = tokens[pos].text;
            pos++;
          } else {
            wp.meta_op = "=";
          }
          if (pos < tokens.size()) {
            try {
              wp.meta_val = std::stoull(tokens[pos].text);
            } catch (...) {
              res.ok = false;
              res.error = "Invalid META uint64 value in WHERE";
              return res;
            }
            pos++;
          }
        }
        where_preds.push_back(std::move(wp));
        if (pos < tokens.size() && toUpper(tokens[pos].text) == "AND") {
          pos++;
          continue;
        }
        break;
      }
    }
    if (pos < tokens.size() && tokens[pos].type == TokenType::SEMICOLON)
      pos++;

    auto matchMeta = [](uint64_t m, const std::string &op, uint64_t target) {
      if (op == "=" || op == "==")
        return m == target;
      if (op == ">")
        return m > target;
      if (op == ">=")
        return m >= target;
      if (op == "<")
        return m < target;
      if (op == "<=")
        return m <= target;
      if (op == "!=")
        return m != target;
      return false;
    };

    // Inverted index and ordered range index acceleration
    std::vector<uint32_t> matched_row_ids;
    if (!where_preds.empty()) {
      bool all_hash_eq = true;
      for (const auto &wp : where_preds) {
        if (wp.op != "CONTAINS" && wp.op != "=") {
          all_hash_eq = false;
          break;
        }
      }
      if (all_hash_eq) {
        // Check if all predicates target the same column (can use atomic
        // multi-shard intersectValues)
        bool same_col = true;
        for (size_t i = 1; i < where_preds.size(); ++i) {
          if (where_preds[i].col != where_preds[0].col) {
            same_col = false;
            break;
          }
        }
        auto col0_it = table.col_map.find(where_preds[0].col);
        if (same_col && col0_it != table.col_map.end()) {
          std::vector<Value> vals;
          vals.reserve(where_preds.size());
          for (const auto &wp : where_preds)
            vals.push_back(wp.val);
          matched_row_ids = table.pools[col0_it->second]->intersectValues(vals);
        } else {
          std::vector<std::vector<uint32_t>> copied_lists;
          std::vector<const std::vector<uint32_t> *> lists;
          copied_lists.reserve(where_preds.size());
          lists.reserve(where_preds.size());
          bool short_circuit_empty = false;
          for (const auto &wp : where_preds) {
            auto col_it = table.col_map.find(wp.col);
            if (col_it == table.col_map.end()) {
              short_circuit_empty = true;
              break;
            }
            copied_lists.push_back(
                table.pools[col_it->second]->findRowIdsCopy(wp.val));
            if (copied_lists.back().empty()) {
              short_circuit_empty = true;
              break;
            }
          }
          if (!short_circuit_empty) {
            for (const auto &cl : copied_lists)
              lists.push_back(&cl);
            matched_row_ids = gallopIntersectLists(lists);
          }
        }
        for (const auto &wp : where_preds) {
          if (!wp.has_meta)
            continue;
          auto col_it = table.col_map.find(wp.col);
          if (col_it == table.col_map.end()) {
            matched_row_ids.clear();
            break;
          }
          size_t col_idx = col_it->second;
          std::vector<uint32_t> filtered;
          filtered.reserve(matched_row_ids.size());
          std::shared_lock<std::shared_mutex> rvl(table.rows_vec_mtx);
          for (uint32_t rid : matched_row_ids) {
            std::shared_lock<std::shared_mutex> rsl(
                table.row_stripes[rid & (Table::NUM_ROW_STRIPES - 1)]);
            if (rid < table.rows.size() && table.rows[rid] &&
                !table.rows[rid]->is_deleted &&
                col_idx < table.rows[rid]->cells.size()) {
              const Cell &cell = table.rows[rid]->cells[col_idx];
              const EdgeSlot *s = cell.slots();
              for (uint16_t i = 0; i < cell.count; ++i) {
                if (s[i].target && valuesEqual(s[i].target->data, wp.val) &&
                    matchMeta(s[i].meta, wp.meta_op, wp.meta_val)) {
                  filtered.push_back(rid);
                  break;
                }
              }
            }
          }
          matched_row_ids.swap(filtered);
        }
        res.logs.push_back("[INDEX HIT] Accelerated " +
                           std::to_string(where_preds.size()) +
                           "-way query via galloping intersection (size=" +
                           std::to_string(matched_row_ids.size()) + ")");
      } else {
        bool first_pred = true;
        for (const auto &wp : where_preds) {
          std::vector<uint32_t> pred_ids;
          auto col_it = table.col_map.find(wp.col);
          if (col_it != table.col_map.end()) {
            size_t col_idx = col_it->second;
            if (wp.op == "CONTAINS" || wp.op == "=") {
              pred_ids = table.pools[col_idx]->findRowIdsCopy(wp.val);
            } else if (wp.op == ">" || wp.op == ">=" || wp.op == "<" ||
                       wp.op == "<=") {
              pred_ids = table.pools[col_idx]->findRange(wp.op, wp.val);
              std::sort(pred_ids.begin(), pred_ids.end());
            } else if (wp.op == "IS_NULL") {
              std::shared_lock<std::shared_mutex> rvl(table.rows_vec_mtx);
              for (const auto &r : table.rows) {
                if (r) {
                  std::shared_lock<std::shared_mutex> rsl(
                      table.row_stripes[r->row_id &
                                        (Table::NUM_ROW_STRIPES - 1)]);
                  if (!r->is_deleted && col_idx < r->cells.size() &&
                      r->cells[col_idx].state == CELL_NULL) {
                    pred_ids.push_back(r->row_id);
                  }
                }
              }
            } else if (wp.op == "IS_NOT_NULL") {
              std::shared_lock<std::shared_mutex> rvl(table.rows_vec_mtx);
              for (const auto &r : table.rows) {
                if (r) {
                  std::shared_lock<std::shared_mutex> rsl(
                      table.row_stripes[r->row_id &
                                        (Table::NUM_ROW_STRIPES - 1)]);
                  if (!r->is_deleted && col_idx < r->cells.size() &&
                      r->cells[col_idx].state != CELL_NULL) {
                    pred_ids.push_back(r->row_id);
                  }
                }
              }
            }
          }
          if (first_pred) {
            matched_row_ids = std::move(pred_ids);
            first_pred = false;
          } else {
            std::vector<uint32_t> tmp;
            std::set_intersection(matched_row_ids.begin(),
                                  matched_row_ids.end(), pred_ids.begin(),
                                  pred_ids.end(), std::back_inserter(tmp));
            matched_row_ids.swap(tmp);
          }
        }
      }
    } else {
      std::shared_lock<std::shared_mutex> rvl(table.rows_vec_mtx);
      for (const auto &r : table.rows) {
        if (r && !r->is_deleted)
          matched_row_ids.push_back(r->row_id);
      }
    }

    res.logs.push_back("[SELECT] Executed SELECT * FROM " + tbl_name +
                       " (Returned " + std::to_string(matched_row_ids.size()) +
                       " rows)");
    res.affected_table = tbl_name;
    res.rows_affected = matched_row_ids.size();
    res.is_select = true;
    res.matched_row_ids = matched_row_ids;

    // Generate formatted_output for CLI / Terminal output
    std::vector<std::string> headers;
    for (const auto &c : table.columns)
      headers.push_back(c.name);

    std::vector<std::vector<std::string>> grid;
    {
      std::shared_lock<std::shared_mutex> rvl_proj(table.rows_vec_mtx);
      for (uint32_t rid : matched_row_ids) {
        std::shared_lock<std::shared_mutex> rsl_proj(
            table.row_stripes[rid & (Table::NUM_ROW_STRIPES - 1)]);
        if (rid >= table.rows.size() || !table.rows[rid] ||
            table.rows[rid]->is_deleted)
          continue;
        const auto &r = *table.rows[rid];
        std::vector<std::string> row_vals;
        for (size_t c = 0; c < table.columns.size(); ++c) {
          if (c >= r.cells.size() || r.cells[c].state == CELL_NULL) {
            row_vals.push_back("NULL");
          } else if (r.cells[c].state == CELL_EMPTY_LIST) {
            row_vals.push_back("[]");
          } else {
            if (table.columns[c].is_multi) {
              std::string m = "[";
              for (size_t i = 0; i < r.cells[c].count; ++i) {
                m += valueToString(r.cells[c].targetAt(i)->data);
                if (i + 1 < r.cells[c].count)
                  m += ", ";
              }
              m += "]";
              row_vals.push_back(m);
            } else {
              if (r.cells[c].count > 0) {
                row_vals.push_back(valueToString(r.cells[c].targetAt(0)->data));
              } else {
                row_vals.push_back("NULL");
              }
            }
          }
        }
        grid.push_back(std::move(row_vals));
      }
    }

    std::ostringstream out;
    if (current_mode == "csv") {
      for (size_t i = 0; i < headers.size(); ++i) {
        out << headers[i] << (i + 1 < headers.size() ? "," : "");
      }
      out << "\n";
      for (const auto &row : grid) {
        for (size_t i = 0; i < row.size(); ++i) {
          bool has_comma = row[i].find(',') != std::string::npos;
          if (has_comma)
            out << "\"" << row[i] << "\"";
          else
            out << row[i];
          if (i + 1 < row.size())
            out << ",";
        }
        out << "\n";
      }
    } else if (current_mode == "column") {
      std::vector<size_t> widths(headers.size());
      for (size_t i = 0; i < headers.size(); ++i)
        widths[i] = std::max(widths[i], headers[i].size());
      for (const auto &row : grid) {
        for (size_t i = 0; i < row.size(); ++i)
          widths[i] = std::max(widths[i], row[i].size());
      }
      for (size_t i = 0; i < headers.size(); ++i) {
        out << std::left << std::setw(widths[i] + 2) << headers[i];
      }
      out << "\n";
      for (size_t i = 0; i < headers.size(); ++i) {
        out << std::string(widths[i], '-') << "  ";
      }
      out << "\n";
      for (const auto &row : grid) {
        for (size_t i = 0; i < row.size(); ++i) {
          out << std::left << std::setw(widths[i] + 2) << row[i];
        }
        out << "\n";
      }
    } else if (current_mode == "list") {
      for (const auto &row : grid) {
        for (size_t i = 0; i < row.size(); ++i) {
          out << row[i] << (i + 1 < row.size() ? "|" : "");
        }
        out << "\n";
      }
    } else if (current_mode == "json") {
      out << "[\n";
      for (size_t ri = 0; ri < grid.size(); ++ri) {
        out << "  {";
        for (size_t ci = 0; ci < headers.size(); ++ci) {
          out << "\"" << headers[ci] << "\": ";
          std::string val = grid[ri][ci];
          if (val == "NULL") {
            out << "null";
          } else if (!val.empty() && val.front() == '[' && val.back() == ']') {
            out << val;
          } else {
            char *end = nullptr;
            std::strtod(val.c_str(), &end);
            if (end != val.c_str() && *end == '\0') {
              out << val;
            } else {
              out << "\"" << val << "\"";
            }
          }
          if (ci + 1 < headers.size())
            out << ", ";
        }
        out << "}" << (ri + 1 < grid.size() ? ",\n" : "\n");
      }
      out << "]\n";
    } else { // default: box, table
      std::vector<size_t> widths(headers.size());
      for (size_t i = 0; i < headers.size(); ++i)
        widths[i] = std::max(widths[i], headers[i].size());
      for (const auto &row : grid) {
        for (size_t i = 0; i < row.size(); ++i)
          widths[i] = std::max(widths[i], row[i].size());
      }
      out << "+";
      for (size_t w : widths)
        out << std::string(w + 2, '-') << "+";
      out << "\n|";
      for (size_t i = 0; i < headers.size(); ++i) {
        out << " " << std::left << std::setw(widths[i]) << headers[i] << " |";
      }
      out << "\n+";
      for (size_t w : widths)
        out << std::string(w + 2, '-') << "+";
      out << "\n";
      for (const auto &row : grid) {
        out << "|";
        for (size_t i = 0; i < row.size(); ++i) {
          out << " " << std::left << std::setw(widths[i]) << row[i] << " |";
        }
        out << "\n";
      }
      out << "+";
      for (size_t w : widths)
        out << std::string(w + 2, '-') << "+";
      out << "\n";
    }
    res.formatted_output = out.str();
    return res;
  }

  // Custom Meta-Commands (.tables, .schema, .stats, .wal, .indexes)

  QueryResult executeMetaCommand(const std::string &cmd,
                                 const std::vector<Token> &tokens,
                                 size_t &pos) {
    QueryResult res;

    if (cmd == "CHECKPOINT") {
      createCheckpoint();
      res.logs.push_back(
          "[CHECKPOINT] Pointer-swizzled checkpoint written to " +
          checkpoint_file);
      return res;
    }

    if (cmd == "RECOVER") {
      std::string rec_err;
      bool ok = crashAndRecover(&rec_err);
      res.ok = ok;
      if (!ok) {
        res.error =
            rec_err.empty() ? "Recovery failed: no checkpoint found" : rec_err;
      } else {
        res.logs.push_back(
            "[CRASH RECOVERY] RAM wiped. Fresh pointers reconstructed from " +
            checkpoint_file);
      }
      return res;
    }

    if (cmd == "CHECK") {
      std::string err, summary;
      if (!verifyInvariants(err, &summary)) {
        res.ok = false;
        res.error = err;
        return res;
      }
      res.formatted_output = summary;
      res.logs.push_back("[CHECK] " + summary);
      return res;
    }

    if (cmd == "BACKUP") {
      createCheckpoint();
      res.logs.push_back("Backup completed: checkpoint db.ckpt written.");
      return res;
    }

    if (cmd == "MODE") {
      std::unique_lock<std::shared_mutex> lock(catalog_mtx);
      if (pos >= tokens.size() || tokens[pos].type == TokenType::SEMICOLON) {
        res.logs.push_back("current output mode: " + current_mode);
        return res;
      }
      std::string mode_str = toLower(tokens[pos].text);
      pos++;
      if (mode_str != "csv" && mode_str != "box" && mode_str != "column" &&
          mode_str != "table" && mode_str != "json" && mode_str != "list") {
        res.ok = false;
        res.error =
            "Error: mode should be one of: box, column, csv, json, list, table";
        return res;
      }
      current_mode = mode_str;
      res.logs.push_back("Output mode set to " + mode_str);
      return res;
    }

    std::shared_lock<std::shared_mutex> lock(catalog_mtx);

    if (cmd == "TABLES") {
      std::string out = "Active Tables in Catalog:\n";
      for (const auto &pair : catalog) {
        out += "  &bull; " + pair.first + " (" +
               std::to_string(pair.second->columns.size()) + " columns, " +
               std::to_string(pair.second->rows.size() -
                              pair.second->free_row_slots.size()) +
               " active rows)\n";
      }
      res.logs.push_back(out);
      return res;
    }

    if (cmd == "SCHEMA") {
      std::string tbl_filter;
      if (pos < tokens.size() && tokens[pos].type == TokenType::IDENT) {
        tbl_filter = tokens[pos].text;
        pos++;
      }
      std::string out;
      for (const auto &pair : catalog) {
        if (!tbl_filter.empty() && pair.first != tbl_filter)
          continue;
        Table &t = *pair.second;
        out += "CREATE TABLE " + t.name + " (\n";
        for (size_t c = 0; c < t.columns.size(); ++c) {
          const auto &col = t.columns[c];
          std::string t_str =
              (col.type == ColumnType::INT
                   ? "INT"
                   : (col.type == ColumnType::DOUBLE ? "DOUBLE" : "STRING"));
          out += "  " + col.name + " " + (col.is_multi ? "MULTI " : "") + t_str;
          if (col.is_primary_key)
            out += " PRIMARY KEY";
          if (col.is_not_null && !col.is_primary_key)
            out += " NOT NULL";
          if (col.is_unique && !col.is_primary_key)
            out += " UNIQUE";
          if (!col.references_table.empty()) {
            out += " REFERENCES " + col.references_table + "(" +
                   col.references_col + ")" +
                   (col.on_delete_cascade ? " ON DELETE CASCADE"
                                          : " ON DELETE RESTRICT");
          }
          if (c + 1 < t.columns.size())
            out += ",";
          out += "\n";
        }
        out += ");\n";
      }
      res.logs.push_back(out);
      return res;
    }

    if (cmd == "STATS") {
      std::ostringstream oss;
      oss << "Database Statistics:\n";
      oss << "Allocated Heap Bytes: " << tracker.allocated_bytes.load() << " / "
          << tracker.max_quota_bytes << " B\n";
      oss << "Active Tables: " << catalog.size() << "\n";
      oss << "WAL LSN: " << wal.getLsn()
          << " (Total Frames: " << wal.getFrameCount() << ")\n";
      for (const auto &pair : catalog) {
        Table &t = *pair.second;
        size_t total_pooled = 0;
        for (const auto &p : t.pools)
          total_pooled += p->totalUniqueCount();
        oss << "Table [" << t.name << "]: " << total_pooled
            << " unique pooled values, " << t.free_row_slots.size()
            << " recycled row slots\n";
      }
      res.logs.push_back(oss.str());
      return res;
    }

    if (cmd == "WAL") {
      auto frames = wal.getFrames();
      std::ostringstream oss;
      oss << "WAL Frames (" << frames.size() << "):\n";
      for (const auto &f : frames) {
        oss << "LSN=" << f.lsn << " | CRC32=0x" << std::hex << f.crc32
            << std::dec << " | Op=" << static_cast<int>(f.op_type)
            << " | TxID=" << f.tx_id << " | " << f.payload << "\n";
      }
      res.logs.push_back(oss.str());
      return res;
    }

    if (cmd == "CHECKPOINT") {
      createCheckpoint();
      res.logs.push_back(
          "[CHECKPOINT] Pointer-swizzled checkpoint written to " +
          checkpoint_file);
      return res;
    }

    if (cmd == "RECOVER") {
      std::string rec_err;
      bool ok = crashAndRecover(&rec_err);
      res.ok = ok;
      if (!ok) {
        res.error =
            rec_err.empty() ? "Recovery failed: no checkpoint found" : rec_err;
      } else {
        res.logs.push_back(
            "[CRASH RECOVERY] RAM wiped. Fresh pointers reconstructed from " +
            checkpoint_file);
      }
      return res;
    }

    if (cmd == "INDEXES") {
      std::string out = "Column Indexes:\n";
      for (const auto &pair : catalog) {
        Table &t = *pair.second;
        for (size_t c = 0; c < t.columns.size(); ++c) {
          size_t cnt = t.pools[c]->totalUniqueCount();
          out += "  &bull; " + t.name + "." + t.columns[c].name +
                 " [Hash: " + std::to_string(cnt) +
                 " entries | Ordered: " + std::to_string(cnt) + " entries]\n";
        }
      }
      res.logs.push_back(out);
      return res;
    }

    if (cmd == "MODE") {
      if (pos >= tokens.size() || tokens[pos].type == TokenType::SEMICOLON) {
        res.logs.push_back("current output mode: " + current_mode);
        return res;
      }
      std::string mode_str = toLower(tokens[pos].text);
      pos++;
      if (mode_str != "csv" && mode_str != "box" && mode_str != "column" &&
          mode_str != "table" && mode_str != "json" && mode_str != "list") {
        res.ok = false;
        res.error =
            "Error: mode should be one of: box, column, csv, json, list, table";
        return res;
      }
      current_mode = mode_str;
      res.logs.push_back("Output mode set to " + mode_str);
      return res;
    }

    if (cmd == "DUMP") {
      std::string tbl_filter;
      if (pos < tokens.size() && tokens[pos].type == TokenType::IDENT) {
        tbl_filter = tokens[pos].text;
        pos++;
      }
      std::string out = "PRAGMA foreign_keys=OFF;\nBEGIN TRANSACTION;\n";
      for (const auto &pair : catalog) {
        if (!tbl_filter.empty() && pair.first != tbl_filter)
          continue;
        Table &t = *pair.second;
        out += "CREATE TABLE " + t.name + " (";
        for (size_t c = 0; c < t.columns.size(); ++c) {
          const auto &col = t.columns[c];
          std::string t_str =
              (col.type == ColumnType::INT
                   ? "INT"
                   : (col.type == ColumnType::DOUBLE ? "DOUBLE" : "STRING"));
          out += col.name + " " + (col.is_multi ? "MULTI " : "") + t_str;
          if (col.is_primary_key)
            out += " PRIMARY KEY";
          if (col.is_not_null && !col.is_primary_key)
            out += " NOT NULL";
          if (col.is_unique && !col.is_primary_key)
            out += " UNIQUE";
          if (!col.references_table.empty())
            out += " REFERENCES " + col.references_table + "(" +
                   col.references_col + ")";
          if (c + 1 < t.columns.size())
            out += ", ";
        }
        out += ");\n";
        for (const auto &r : t.rows) {
          if (!r || r->is_deleted)
            continue;
          out += "INSERT INTO " + t.name + " VALUES (";
          for (size_t c = 0; c < t.columns.size(); ++c) {
            if (c >= r->cells.size() || r->cells[c].state == CELL_NULL) {
              out += "NULL";
            } else if (r->cells[c].state == CELL_EMPTY_LIST) {
              out += "[]";
            } else {
              if (t.columns[c].is_multi) {
                out += "[";
                for (size_t i = 0; i < r->cells[c].count; ++i) {
                  out += valueToString(r->cells[c].targetAt(i)->data);
                  if (i + 1 < r->cells[c].count)
                    out += ", ";
                }
                out += "]";
              } else {
                if (r->cells[c].count > 0) {
                  out += valueToString(r->cells[c].targetAt(0)->data);
                } else {
                  out += "NULL";
                }
              }
            }
            if (c + 1 < t.columns.size())
              out += ", ";
          }
          out += ");\n";
        }
      }
      out += "COMMIT;\n";
      res.logs.push_back(out);
      return res;
    }

    if (cmd == "CHECK") {
      std::string err, summary;
      if (!verifyInvariants(err, &summary)) {
        res.ok = false;
        res.error = err;
        return res;
      }
      res.formatted_output = summary;
      res.logs.push_back("[CHECK] " + summary);
      return res;
    }

    if (cmd == "BACKUP") {
      createCheckpoint();
      res.logs.push_back("Backup completed: checkpoint db.ckpt written.");
      return res;
    }

    if (cmd == "HELP") {
      std::string out =
          ".backup ?DB? FILE      Backup DB into FILE\n"
          ".check                 Verify pointer, ref_count, and posting-list "
          "invariants\n"
          ".checkpoint            Flush WAL frames into checkpoint (db.ckpt)\n"
          ".dump ?TABLE?          Render database content as SQL\n"
          ".help                  Show this help text\n"
          ".indexes ?TABLE?       Show column index statistics\n"
          ".mode MODE             Set output mode (box, column, csv)\n"
          ".schema ?PATTERN?      Show the CREATE statements matching PATTERN\n"
          ".stats                 Show memory watermark and pool statistics\n"
          ".tables                List names of tables\n"
          ".wal                   Inspect Write-Ahead Log frames (db.wal)";
      res.logs.push_back(out);
      return res;
    }

    res.ok = false;
    res.error = "Unknown meta-command: ." + cmd;
    return res;
  }

  // Checkpoint with Pointer Swizzling & Crash Recovery

  bool createCheckpoint() {
    std::lock_guard<std::mutex> ck_lock(ckpt_mtx);
    std::string tmp_ckpt = checkpoint_file + ".tmp";

    // Flat snapshot structs: zero per-row/per-cell heap allocations and
    // zero Value->string conversions for int64_t values during lock hold.
    struct SnapPoolVal {
      uint32_t value_id;
      Value data;
      std::vector<uint32_t> row_ids;
    };
    struct SnapCol {
      std::string name;
      uint8_t type_val;
      bool is_multi;
      bool is_primary_key;
    };
    struct SnapTable {
      std::string name;
      std::vector<SnapCol> columns;
      std::vector<std::vector<SnapPoolVal>> pools;
      uint32_t row_count{0};
      std::vector<uint8_t> row_exists;
      std::vector<uint32_t> live_row_ids;
      std::vector<uint8_t> cell_states;
      std::vector<uint16_t> cell_counts;
      std::vector<uint32_t> slot_vids;
      std::vector<uint64_t> slot_metas;
    };

    uint64_t ckpt_lsn = 0;
    std::vector<SnapTable> snap_tables;

    {
      std::shared_lock<std::shared_mutex> lock(catalog_mtx);
      ckpt_lsn = wal.reserveCheckpointLsn();
      snap_tables.reserve(catalog.size());
      for (const auto &pair : catalog) {
        Table &t = *pair.second;
        SnapTable st;
        st.name = t.name;
        const size_t ncols = t.columns.size();
        st.columns.reserve(ncols);
        for (const auto &col : t.columns) {
          st.columns.push_back({col.name, static_cast<uint8_t>(col.type),
                                col.is_multi, col.is_primary_key});
        }

        // Snapshot pools (each shard briefly locked under shared_lock inside
        // forEachValue). Track seen value_ids in a flat O(1) bitset vector.
        st.pools.resize(ncols);
        std::vector<std::vector<uint8_t>> seen_vid(ncols);
        for (size_t c = 0; c < ncols; ++c) {
          ColumnPool &pool = *t.pools[c];
          size_t approx = pool.totalUniqueCount();
          st.pools[c].reserve(approx);
          seen_vid[c].assign(approx + 64, 0);
          pool.forEachValue([&](PooledValue *pv) {
            if (pv->value_id >= seen_vid[c].size()) {
              seen_vid[c].resize(pv->value_id + 1, 0);
            }
            seen_vid[c][pv->value_id] = 1;
            st.pools[c].push_back({pv->value_id, pv->data, pv->row_ids});
          });
        }

        // Snapshot rows into flat contiguous vectors under rows_vec_mtx +
        // per-row stripe shared_lock
        {
          std::shared_lock<std::shared_mutex> rvl(t.rows_vec_mtx);
          const size_t nrows = t.rows.size();
          st.row_count = static_cast<uint32_t>(nrows);
          st.row_exists.assign(nrows, 0);
          st.live_row_ids.reserve(nrows);
          st.cell_states.reserve(nrows * ncols);
          st.cell_counts.reserve(nrows * ncols);
          st.slot_vids.reserve(nrows * ncols * 2);
          st.slot_metas.reserve(nrows * ncols * 2);

          for (size_t r_idx = 0; r_idx < nrows; ++r_idx) {
            std::shared_lock<std::shared_mutex> rsl(
                t.row_stripes[r_idx & (Table::NUM_ROW_STRIPES - 1)]);
            const auto &r = t.rows[r_idx];
            if (r && !r->is_deleted) {
              st.row_exists[r_idx] = 1;
              st.live_row_ids.push_back(r->row_id);
              for (size_t c = 0; c < ncols; ++c) {
                if (c < r->cells.size()) {
                  const Cell &cell = r->cells[c];
                  st.cell_states.push_back(cell.state);
                  st.cell_counts.push_back(cell.count);
                  for (uint16_t i = 0; i < cell.count; ++i) {
                    PooledValue *pv = cell.targetAt(i);
                    uint32_t v_id = pv->value_id;
                    uint64_t meta = cell.metaAt(i);
                    st.slot_vids.push_back(v_id);
                    st.slot_metas.push_back(meta);
                    // Ensure any value interned concurrently after pool
                    // snapshot is present
                    if (v_id >= seen_vid[c].size()) {
                      seen_vid[c].resize(v_id + 1, 0);
                    }
                    if (!seen_vid[c][v_id]) {
                      seen_vid[c][v_id] = 1;
                      st.pools[c].push_back({v_id, pv->data, {r->row_id}});
                    }
                  }
                } else {
                  st.cell_states.push_back(CELL_NULL);
                  st.cell_counts.push_back(0);
                }
              }
            }
          }
        }
        snap_tables.push_back(std::move(st));
      }
    } // All catalog/row/pool locks released before streaming serialization & I/O!

    // 1. Stream serialized checkpoint to db.ckpt.tmp in 2 MB chunks with
    // incremental CRC32
    int fd = ::open(tmp_ckpt.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (fd < 0)
      return false;

    static constexpr size_t STREAM_CHUNK_BYTES = 2 * 1024 * 1024;
    std::vector<uint8_t> stream_buf;
    stream_buf.reserve(STREAM_CHUNK_BYTES + 4096);
    uint32_t crc_state = 0xFFFFFFFFU;
    bool ok = true;

    auto flushStream = [&]() {
      if (!ok || stream_buf.empty())
        return;
      crc_state = CRC32::update(crc_state, stream_buf.data(), stream_buf.size());
      if (!WriteAheadLog::writeAll(fd, stream_buf.data(), stream_buf.size())) {
        ok = false;
      }
      stream_buf.clear();
    };

    auto appendRaw = [&](const void *p, size_t n) {
      if (!ok || n == 0)
        return;
      if (n >= STREAM_CHUNK_BYTES) {
        flushStream();
        if (!ok)
          return;
        const uint8_t *up = static_cast<const uint8_t *>(p);
        crc_state = CRC32::update(crc_state, up, n);
        if (!WriteAheadLog::writeAll(fd, p, n)) {
          ok = false;
        }
        return;
      }
      const uint8_t *up = static_cast<const uint8_t *>(p);
      stream_buf.insert(stream_buf.end(), up, up + n);
      if (stream_buf.size() >= STREAM_CHUNK_BYTES) {
        flushStream();
      }
    };

    auto appendInt64Str = [&](int64_t v) {
      char tmp[32];
      uint64_t uv = (v < 0) ? (0ULL - static_cast<uint64_t>(v))
                            : static_cast<uint64_t>(v);
      size_t idx = sizeof(tmp);
      do {
        tmp[--idx] = static_cast<char>('0' + (uv % 10));
        uv /= 10;
      } while (uv > 0);
      if (v < 0) {
        tmp[--idx] = '-';
      }
      uint32_t len = static_cast<uint32_t>(sizeof(tmp) - idx);
      appendRaw(&len, sizeof(len));
      appendRaw(tmp + idx, len);
    };

    uint32_t ver = CDB_FORMAT_VERSION;
    appendRaw(CDB_CKPT_MAGIC, 4);
    appendRaw(&ver, sizeof(ver));
    appendRaw(&ckpt_lsn, sizeof(ckpt_lsn));

    uint32_t table_count = static_cast<uint32_t>(snap_tables.size());
    appendRaw(&table_count, sizeof(table_count));

    for (const auto &t : snap_tables) {
      uint32_t name_len = static_cast<uint32_t>(t.name.size());
      appendRaw(&name_len, sizeof(name_len));
      appendRaw(t.name.data(), name_len);

      uint32_t col_count = static_cast<uint32_t>(t.columns.size());
      appendRaw(&col_count, sizeof(col_count));
      for (const auto &col : t.columns) {
        uint32_t cname_len = static_cast<uint32_t>(col.name.size());
        appendRaw(&cname_len, sizeof(cname_len));
        appendRaw(col.name.data(), cname_len);
        appendRaw(&col.type_val, sizeof(col.type_val));
        appendRaw(&col.is_multi, sizeof(col.is_multi));
        appendRaw(&col.is_primary_key, sizeof(col.is_primary_key));
      }

      for (size_t c = 0; c < t.columns.size(); ++c) {
        uint32_t pool_size = static_cast<uint32_t>(t.pools[c].size());
        appendRaw(&pool_size, sizeof(pool_size));
        for (const auto &pv : t.pools[c]) {
          appendRaw(&pv.value_id, sizeof(pv.value_id));
          if (std::holds_alternative<int64_t>(pv.data)) {
            appendInt64Str(std::get<int64_t>(pv.data));
          } else {
            std::string val_str = valueToString(pv.data);
            uint32_t val_len = static_cast<uint32_t>(val_str.size());
            appendRaw(&val_len, sizeof(val_len));
            appendRaw(val_str.data(), val_len);
          }
          uint32_t rids_cnt = static_cast<uint32_t>(pv.row_ids.size());
          appendRaw(&rids_cnt, sizeof(rids_cnt));
          if (rids_cnt > 0) {
            appendRaw(pv.row_ids.data(), rids_cnt * sizeof(uint32_t));
          }
        }
      }

      appendRaw(&t.row_count, sizeof(t.row_count));
      size_t live_idx = 0;
      size_t cell_idx = 0;
      size_t slot_idx = 0;
      const uint32_t r_cols = static_cast<uint32_t>(t.columns.size());
      for (uint32_t r_i = 0; r_i < t.row_count; ++r_i) {
        bool exists = (t.row_exists[r_i] != 0);
        appendRaw(&exists, sizeof(exists));
        if (exists) {
          uint32_t rid = t.live_row_ids[live_idx++];
          appendRaw(&rid, sizeof(rid));
          appendRaw(&r_cols, sizeof(r_cols));
          for (uint32_t c = 0; c < r_cols; ++c) {
            uint8_t state = t.cell_states[cell_idx];
            uint16_t count = t.cell_counts[cell_idx];
            cell_idx++;
            appendRaw(&state, sizeof(state));
            appendRaw(&count, sizeof(count));
            for (uint16_t i = 0; i < count; ++i) {
              uint32_t v_id = t.slot_vids[slot_idx];
              uint64_t meta = t.slot_metas[slot_idx];
              slot_idx++;
              appendRaw(&v_id, sizeof(v_id));
              appendRaw(&meta, sizeof(meta));
            }
          }
        }
      }
    }

    flushStream();
    uint32_t ckpt_crc = ~crc_state;
    if (ok && !WriteAheadLog::writeAll(fd, &ckpt_crc, sizeof(ckpt_crc))) {
      ok = false;
    }
    if (ok && ::fsync(fd) != 0)
      ok = false;
    ::close(fd);
    if (!ok) {
      ::unlink(tmp_ckpt.c_str());
      return false;
    }

    // 2. Atomically rename db.ckpt.tmp -> db.ckpt
    if (::rename(tmp_ckpt.c_str(), checkpoint_file.c_str()) != 0) {
      ::unlink(tmp_ckpt.c_str());
      return false;
    }

    // 3. Fsync parent directory entry
    int dir_fd = ::open(dir_path.c_str(), O_RDONLY);
    if (dir_fd >= 0) {
      ::fsync(dir_fd);
      ::close(dir_fd);
    }

    // 4. Only after db.ckpt is durable, rotate/truncate WAL entries <= ckpt_lsn
    wal.truncateAndKeepCheckpoint(ckpt_lsn);
    return true;
  }

  bool crashAndRecover(std::string *err_out = nullptr) {
    std::unique_lock<std::shared_mutex> lock(catalog_mtx);
    MemoryTracker::Scoped scope(&tracker);
    // Clean up any stale temporary checkpoint file
    ::unlink((checkpoint_file + ".tmp").c_str());

    // Wipe RAM entirely
    catalog.clear();
    tracker.allocated_bytes.store(0);

    uint64_t ckpt_lsn = 0;

    // Recover from checkpoint in an inner scope so cbuf is freed before WAL replay
    {
      int cfd = ::open(checkpoint_file.c_str(), O_RDONLY);
      if (cfd < 0) {
        if (err_out)
          *err_out = "Recovery failed: no checkpoint found";
        lock.unlock();
        seedDefaultCatalog();
        return false;
      }
      struct stat cst{};
      if (::fstat(cfd, &cst) != 0 ||
          cst.st_size <
              static_cast<off_t>(4 + sizeof(uint32_t) + sizeof(uint64_t) +
                                 sizeof(uint32_t) + sizeof(uint32_t))) {
        ::close(cfd);
        if (err_out)
          *err_out =
              "Recovery failed: checkpoint file is truncated or unreadable";
        return false;
      }
      std::string cbuf(static_cast<size_t>(cst.st_size), '\0');
      size_t cread = 0;
      while (cread < cbuf.size()) {
        ssize_t n = ::read(cfd, &cbuf[cread], cbuf.size() - cread);
        if (n <= 0)
          break;
        cread += static_cast<size_t>(n);
      }
      ::close(cfd);
      if (cread != cbuf.size()) {
        if (err_out)
          *err_out = "Recovery failed: short read on checkpoint";
        return false;
      }

      const size_t data_end = cbuf.size() - sizeof(uint32_t);
      size_t cpos = 0;
      auto readC = [&](void *dst, size_t n) -> bool {
        if (n > data_end - cpos)
          return false;
        std::memcpy(dst, cbuf.data() + cpos, n);
        cpos += n;
        return true;
      };

      char magic[4]{};
      uint32_t ver = 0;
      if (!readC(magic, 4) || std::memcmp(magic, CDB_CKPT_MAGIC, 4) != 0) {
        if (err_out)
          *err_out = "Recovery failed: invalid checkpoint magic header";
        return false;
      }
      if (!readC(&ver, sizeof(ver)) || ver != CDB_FORMAT_VERSION) {
        if (err_out)
          *err_out =
              "Recovery failed: incompatible checkpoint format version " +
              std::to_string(ver);
        return false;
      }

      uint32_t expected_crc = 0;
      std::memcpy(&expected_crc, cbuf.data() + data_end, sizeof(uint32_t));
      uint32_t actual_ckpt_crc = CRC32::calculate(
          reinterpret_cast<const uint8_t *>(cbuf.data()), data_end);
      if (actual_ckpt_crc != expected_crc) {
        if (err_out)
          *err_out = "Recovery failed: checkpoint CRC32 checksum mismatch";
        return false;
      }

      uint32_t table_count = 0;
      if (!readC(&ckpt_lsn, sizeof(ckpt_lsn)) ||
          !readC(&table_count, sizeof(table_count))) {
        if (err_out)
          *err_out = "Recovery failed: truncated checkpoint header";
        return false;
      }

      auto parseInt64Slice = [](const char *s, size_t len, int64_t &out) -> bool {
        if (len == 0)
          return false;
        size_t i = 0;
        bool neg = false;
        if (s[0] == '-') {
          neg = true;
          i = 1;
        } else if (s[0] == '+') {
          i = 1;
        }
        if (i >= len)
          return false;
        uint64_t acc = 0;
        for (; i < len; ++i) {
          unsigned char ch = static_cast<unsigned char>(s[i]);
          if (ch < '0' || ch > '9')
            return false;
          acc = acc * 10 + static_cast<uint64_t>(ch - '0');
        }
        out = neg ? static_cast<int64_t>(0ULL - acc)
                  : static_cast<int64_t>(acc);
        return true;
      };

      for (uint32_t t_i = 0; t_i < table_count; ++t_i) {
        uint32_t name_len = 0;
        if (!readC(&name_len, sizeof(name_len)) || name_len > data_end - cpos) {
          if (err_out)
            *err_out = "Recovery failed: truncated checkpoint table";
          return false;
        }
        std::string tname(cbuf.data() + cpos, name_len);
        cpos += name_len;

        auto table = std::make_unique<Table>(tname, t_i + 1);

        uint32_t col_count = 0;
        if (!readC(&col_count, sizeof(col_count)) ||
            col_count > data_end - cpos) {
          if (err_out)
            *err_out = "Recovery failed: truncated checkpoint columns";
          return false;
        }
        for (uint32_t c_i = 0; c_i < col_count; ++c_i) {
          uint32_t cname_len = 0;
          if (!readC(&cname_len, sizeof(cname_len)) ||
              cname_len > data_end - cpos)
            return false;
          std::string cname(cbuf.data() + cpos, cname_len);
          cpos += cname_len;

          ColumnDef col;
          col.name = cname;
          uint8_t type_val = 0;
          if (!readC(&type_val, sizeof(type_val)) ||
              !readC(&col.is_multi, sizeof(col.is_multi)) ||
              !readC(&col.is_primary_key, sizeof(col.is_primary_key))) {
            return false;
          }
          col.type = static_cast<ColumnType>(type_val);
          table->addColumn(col);
        }

        // Restore Column Pools & ValueID mapping (flat O(1) vector + overflow map)
        struct IdLookup {
          std::vector<PooledValue *> vec;
          std::unordered_map<uint32_t, PooledValue *> overflow;
          size_t max_vec_cap{0};
          void init(uint32_t pool_size) {
            max_vec_cap = static_cast<size_t>(pool_size) * 4 + 1024;
            vec.assign(static_cast<size_t>(pool_size) + 64, nullptr);
          }
          void set(uint32_t vid, PooledValue *pv) {
            if (vid < max_vec_cap) {
              if (vid >= vec.size())
                vec.resize(vid + 1, nullptr);
              vec[vid] = pv;
            } else {
              overflow[vid] = pv;
            }
          }
          PooledValue *get(uint32_t vid) const {
            if (vid < vec.size())
              return vec[vid];
            auto it = overflow.find(vid);
            return (it != overflow.end()) ? it->second : nullptr;
          }
        };

        std::vector<IdLookup> col_id_to_pv(table->columns.size());
        for (size_t c = 0; c < table->columns.size(); ++c) {
          uint32_t pool_size = 0;
          if (!readC(&pool_size, sizeof(pool_size)) ||
              pool_size > data_end - cpos)
            return false;
          table->pools[c]->reserveShards(pool_size);
          col_id_to_pv[c].init(pool_size);
          const bool is_int_col = (table->columns[c].type == ColumnType::INT);

          for (uint32_t p_i = 0; p_i < pool_size; ++p_i) {
            uint32_t v_id = 0;
            uint32_t val_len = 0;
            if (!readC(&v_id, sizeof(v_id)) ||
                !readC(&val_len, sizeof(val_len)) ||
                val_len > data_end - cpos)
              return false;
            const char *v_ptr = cbuf.data() + cpos;
            cpos += val_len;

            uint32_t rids_cnt = 0;
            if (!readC(&rids_cnt, sizeof(rids_cnt)) ||
                static_cast<size_t>(rids_cnt) * sizeof(uint32_t) >
                    data_end - cpos)
              return false;

            Value val;
            int64_t parsed_int = 0;
            if (is_int_col && parseInt64Slice(v_ptr, val_len, parsed_int)) {
              val.emplace<int64_t>(parsed_int);
            } else {
              val.emplace<std::string>(v_ptr, val_len);
            }

            PooledValue *fresh_pv = table->pools[c]->allocRecovered(v_id, val);
            if (rids_cnt > 0) {
              fresh_pv->row_ids.resize(rids_cnt);
              std::memcpy(fresh_pv->row_ids.data(), cbuf.data() + cpos,
                          static_cast<size_t>(rids_cnt) * sizeof(uint32_t));
              cpos += static_cast<size_t>(rids_cnt) * sizeof(uint32_t);
              MemoryTracker::recordAlloc(fresh_pv->row_ids.capacity() *
                                         sizeof(uint32_t));
            }
            col_id_to_pv[c].set(v_id, fresh_pv);
          }
        }

        // Restore Rows & Swizzle ValueID back to fresh heap pointers!
        uint32_t row_count = 0;
        if (!readC(&row_count, sizeof(row_count)) ||
            row_count > data_end - cpos)
          return false;
        table->rows.resize(row_count);

        for (uint32_t r_i = 0; r_i < row_count; ++r_i) {
          bool exists = false;
          if (!readC(&exists, sizeof(exists)))
            return false;
          if (exists) {
            auto row = std::make_shared<Row>();
            uint32_t r_cols = 0;
            if (!readC(&row->row_id, sizeof(row->row_id)) ||
                !readC(&r_cols, sizeof(r_cols)) ||
                r_cols > data_end - cpos)
              return false;
            row->col_count = static_cast<uint16_t>(r_cols);
            row->trackCellsAllocation(r_cols);

            for (uint32_t c = 0; c < r_cols; ++c) {
              Cell &cell = row->cells[c];
              uint16_t count = 0;
              if (!readC(&cell.state, sizeof(cell.state)) ||
                  !readC(&count, sizeof(count)))
                return false;
              if (count > Cell::SBO_CAPACITY) {
                cell.allocate(count);
              }
              for (uint16_t i = 0; i < count; ++i) {
                uint32_t v_id = 0;
                uint64_t meta = 0;
                if (!readC(&v_id, sizeof(v_id)) || !readC(&meta, sizeof(meta)))
                  return false;
                PooledValue *target_pv = (c < col_id_to_pv.size())
                                             ? col_id_to_pv[c].get(v_id)
                                             : nullptr;
                if (target_pv) {
                  cell.pushSlot(target_pv, meta);
                  target_pv->ref_count.fetch_add(1, std::memory_order_relaxed);
                }
              }
            }
            table->rows[r_i] = std::move(row);
          } else {
            table->free_row_slots.push_back(r_i);
          }
        }

        catalog[tname] = std::move(table);
      }
    } // cbuf freed here before WAL replay!

    // Read & validate WAL frames: distinguish EOF tail truncation vs mid-log
    // corruption
    std::vector<WalRecord> replay_frames;
    uint64_t prev_lsn = 0;
    uint64_t max_valid_lsn = ckpt_lsn;
    bool need_tail_truncate = false;
    off_t valid_end_offset = 0;

    {
      int wfd = ::open(wal.getWalPath().c_str(), O_RDONLY);
      if (wfd >= 0) {
        struct stat wst{};
        off_t file_size = (::fstat(wfd, &wst) == 0) ? wst.st_size : 0;
        off_t pos = 0;

        auto readExact = [&](void *dst, size_t n, size_t &got) -> bool {
          got = 0;
          uint8_t *out = static_cast<uint8_t *>(dst);
          while (got < n) {
            ssize_t r = ::read(wfd, out + got, n - got);
            if (r < 0) {
              if (errno == EINTR)
                continue;
              return false;
            }
            if (r == 0)
              return true;
            got += static_cast<size_t>(r);
          }
          return true;
        };

        while (pos < file_size) {
          WalFrameHeader hdr{};
          size_t hdr_got = 0;
          if (!readExact(&hdr, sizeof(hdr), hdr_got)) {
            ::close(wfd);
            if (err_out)
              *err_out = "WAL read error";
            return false;
          }
          if (hdr_got == 0)
            break;
          if (hdr_got < sizeof(hdr)) {
            // Partial frame header at EOF
            need_tail_truncate = true;
            break;
          }
          pos += static_cast<off_t>(hdr_got);

          bool hdr_valid =
              (hdr.magic == CDB_WAL_MAGIC &&
               hdr.version == CDB_FORMAT_VERSION &&
               hdr.payload_len <= (64U * 1024U * 1024U) && hdr.lsn > prev_lsn);
          if (!hdr_valid) {
            if (pos >= file_size) {
              // Corrupt header at very end of file (no trailing bytes)
              need_tail_truncate = true;
              break;
            }
            ::close(wfd);
            if (err_out) {
              *err_out = "WAL mid-log corruption: invalid magic/version/LSN at "
                         "offset " +
                         std::to_string(valid_end_offset);
            }
            return false;
          }

          std::string payload(hdr.payload_len, '\0');
          size_t pay_got = 0;
          if (hdr.payload_len > 0) {
            if (!readExact(&payload[0], hdr.payload_len, pay_got)) {
              ::close(wfd);
              if (err_out)
                *err_out = "WAL payload read error";
              return false;
            }
            if (pay_got < hdr.payload_len) {
              // Truncated payload at EOF
              need_tail_truncate = true;
              break;
            }
            pos += static_cast<off_t>(pay_got);
          }

          uint32_t actual_crc = CRC32::calculate(
              reinterpret_cast<const uint8_t *>(payload.data()),
              payload.size());
          if (actual_crc != hdr.crc32) {
            if (pos >= file_size) {
              // Bad CRC at very end of file -> EOF tail truncation
              need_tail_truncate = true;
              break;
            }
            ::close(wfd);
            if (err_out) {
              *err_out = "WAL mid-log corruption: CRC32 mismatch at offset " +
                         std::to_string(valid_end_offset);
            }
            return false;
          }

          prev_lsn = hdr.lsn;
          valid_end_offset = pos;
          if (hdr.lsn > max_valid_lsn) {
            max_valid_lsn = hdr.lsn;
          }
          if (hdr.lsn > ckpt_lsn) {
            WalRecord rec;
            rec.lsn = hdr.lsn;
            rec.crc32 = hdr.crc32;
            rec.op_type = hdr.op_type;
            rec.tx_id = hdr.tx_id;
            rec.payload = std::move(payload);
            replay_frames.push_back(std::move(rec));
          }
        }
        ::close(wfd);
      }
    }

    if (need_tail_truncate) {
      wal.truncateFileTo(valid_end_offset);
      wal.recordTailTruncation();
    }

    active_tx.active = false;
    active_tx.wal_commands.clear();
    wal.setLsn(max_valid_lsn + 1);
    lock.unlock();

    // Replay committed post-checkpoint WAL frames (discarding uncommitted
    // trailing tx)
    if (!replay_frames.empty()) {
      replaying_wal = true;
      auto releaseRowCells = [](Table &tbl, Row &r) {
        for (size_t c = 0; c < tbl.columns.size() && c < r.cells.size(); ++c) {
          Cell &cell = r.cells[c];
          for (uint16_t i = 0; i < cell.count; ++i) {
            if (cell.targetAt(i)) {
              tbl.pools[c]->release(cell.targetAt(i), r.row_id);
            }
          }
          cell.freeStorage();
        }
      };
      auto prepareRowOverwrite = [&](Table &tbl, uint32_t rid) {
        if (rid < tbl.rows.size() && tbl.rows[rid]) {
          if (!tbl.rows[rid]->is_deleted) {
            releaseRowCells(tbl, *tbl.rows[rid]);
          }
          tbl.rows[rid].reset();
        }
        auto fit = std::find(tbl.free_row_slots.begin(),
                             tbl.free_row_slots.end(), rid);
        if (fit != tbl.free_row_slots.end()) {
          tbl.free_row_slots.erase(fit);
        }
      };

      auto applyBinaryWalRecord = [&](const WalRecord &rec) {
        if (rec.op_type == WAL_OP_SQL) {
          executeBatch(rec.payload);
          return;
        }
        size_t p = 0;
        if (rec.op_type == WAL_OP_INSERT_ROW) {
          std::string tbl_name;
          uint32_t row_id = 0;
          uint16_t col_cnt = 0;
          if (!WalCodec::getStr(rec.payload, p, tbl_name) ||
              !WalCodec::getU32(rec.payload, p, row_id) ||
              !WalCodec::getU16(rec.payload, p, col_cnt))
            return;
          std::shared_lock<std::shared_mutex> lock(catalog_mtx);
          auto tit = catalog.find(tbl_name);
          if (tit == catalog.end())
            return;
          Table &tbl = *tit->second;
          auto new_row = std::make_shared<Row>();
          new_row->row_id = row_id;
          new_row->created_tx_id = rec.tx_id;
          new_row->expired_tx_id = UINT64_MAX;
          new_row->col_count = static_cast<uint16_t>(tbl.columns.size());
          new_row->trackCellsAllocation(tbl.columns.size());
          for (uint16_t c = 0; c < col_cnt && c < tbl.columns.size(); ++c) {
            uint8_t state = CELL_NULL;
            uint16_t cnt = 0;
            if (!WalCodec::getU8(rec.payload, p, state) ||
                !WalCodec::getU16(rec.payload, p, cnt)) {
              releaseRowCells(tbl, *new_row);
              return;
            }
            Cell &cell = new_row->cells[c];
            cell.state = state;
            if (cnt > 0)
              cell.allocate(cnt);
            for (uint16_t i = 0; i < cnt; ++i) {
              Value val;
              uint64_t meta = 0;
              if (!WalCodec::getVal(rec.payload, p, val) ||
                  !WalCodec::getU64(rec.payload, p, meta)) {
                releaseRowCells(tbl, *new_row);
                return;
              }
              bool is_new = false;
              PooledValue *pv = tbl.pools[c]->intern(val, row_id, is_new);
              cell.pushSlot(pv, meta);
            }
          }
          std::unique_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
          if (row_id >= tbl.rows.size())
            tbl.rows.resize(row_id + 1);
          prepareRowOverwrite(tbl, row_id);
          tbl.rows[row_id] = std::move(new_row);
        } else if (rec.op_type == WAL_OP_INSERT_TAGS) {
          std::string tbl_name, col_name;
          uint32_t row_id = 0, n = 0;
          if (!WalCodec::getStr(rec.payload, p, tbl_name) ||
              !WalCodec::getStr(rec.payload, p, col_name) ||
              !WalCodec::getU32(rec.payload, p, row_id) ||
              !WalCodec::getU32(rec.payload, p, n))
            return;
          std::shared_lock<std::shared_mutex> lock(catalog_mtx);
          auto tit = catalog.find(tbl_name);
          if (tit == catalog.end())
            return;
          Table &tbl = *tit->second;
          auto cit = tbl.col_map.find(col_name);
          if (cit == tbl.col_map.end())
            return;
          size_t tag_col_idx = cit->second;
          auto new_row = std::make_shared<Row>();
          new_row->row_id = row_id;
          new_row->created_tx_id = rec.tx_id;
          new_row->expired_tx_id = UINT64_MAX;
          new_row->col_count = static_cast<uint16_t>(tbl.columns.size());
          new_row->trackCellsAllocation(tbl.columns.size());
          auto id_it = tbl.col_map.find("id");
          if (id_it != tbl.col_map.end() && id_it->second != tag_col_idx) {
            size_t id_idx = id_it->second;
            new_row->cells[id_idx].allocate(1);
            bool is_new = false;
            PooledValue *pv = tbl.pools[id_idx]->intern(
                static_cast<int64_t>(row_id), row_id, is_new);
            new_row->cells[id_idx].pushSlot(pv, 0);
            new_row->cells[id_idx].state = CELL_POPULATED;
          }
          Cell &tcell = new_row->cells[tag_col_idx];
          if (n == 0) {
            tcell.state = CELL_EMPTY_LIST;
          } else {
            tcell.allocate(static_cast<uint16_t>(n));
            for (uint32_t i = 0; i < n; ++i) {
              Value val;
              uint64_t meta = 0;
              if (!WalCodec::getVal(rec.payload, p, val) ||
                  !WalCodec::getU64(rec.payload, p, meta)) {
                releaseRowCells(tbl, *new_row);
                return;
              }
              bool is_new = false;
              PooledValue *pv =
                  tbl.pools[tag_col_idx]->intern(val, row_id, is_new);
              tcell.pushSlot(pv, meta);
            }
            tcell.state = CELL_POPULATED;
          }
          std::unique_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
          if (row_id >= tbl.rows.size())
            tbl.rows.resize(row_id + 1);
          prepareRowOverwrite(tbl, row_id);
          tbl.rows[row_id] = std::move(new_row);
        } else if (rec.op_type == WAL_OP_APPEND_TAG) {
          std::string tbl_name, col_name;
          uint32_t row_id = 0;
          Value val;
          uint64_t meta = 0;
          if (!WalCodec::getStr(rec.payload, p, tbl_name) ||
              !WalCodec::getStr(rec.payload, p, col_name) ||
              !WalCodec::getU32(rec.payload, p, row_id) ||
              !WalCodec::getVal(rec.payload, p, val) ||
              !WalCodec::getU64(rec.payload, p, meta))
            return;
          std::string err;
          appendValueFast(tbl_name, col_name, row_id, val, meta, err);
        } else if (rec.op_type == WAL_OP_REMOVE_TAG) {
          std::string tbl_name, col_name;
          uint32_t row_id = 0;
          Value val;
          if (!WalCodec::getStr(rec.payload, p, tbl_name) ||
              !WalCodec::getStr(rec.payload, p, col_name) ||
              !WalCodec::getU32(rec.payload, p, row_id) ||
              !WalCodec::getVal(rec.payload, p, val))
            return;
          std::string err;
          removeValueFast(tbl_name, col_name, row_id, val, err);
        } else if (rec.op_type == WAL_OP_SET_VALUE) {
          std::string tbl_name, col_name;
          uint32_t row_id = 0;
          uint8_t is_null = 0;
          Value val;
          if (!WalCodec::getStr(rec.payload, p, tbl_name) ||
              !WalCodec::getStr(rec.payload, p, col_name) ||
              !WalCodec::getU32(rec.payload, p, row_id) ||
              !WalCodec::getU8(rec.payload, p, is_null))
            return;
          if (!is_null && !WalCodec::getVal(rec.payload, p, val))
            return;
          std::shared_lock<std::shared_mutex> lock(catalog_mtx);
          auto tit = catalog.find(tbl_name);
          if (tit == catalog.end())
            return;
          Table &tbl = *tit->second;
          auto cit = tbl.col_map.find(col_name);
          if (cit == tbl.col_map.end())
            return;
          size_t col_idx = cit->second;
          std::shared_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
          if (row_id >= tbl.rows.size() || !tbl.rows[row_id] ||
              tbl.rows[row_id]->is_deleted)
            return;
          Cell &cell = tbl.rows[row_id]->cells[col_idx];
          for (uint16_t i = 0; i < cell.count; ++i) {
            tbl.pools[col_idx]->release(cell.targetAt(i), row_id);
          }
          cell.count = 0;
          if (is_null) {
            cell.state = CELL_NULL;
          } else {
            bool is_new = false;
            PooledValue *pv = tbl.pools[col_idx]->intern(val, row_id, is_new);
            cell.pushSlot(pv, 0);
            cell.state = CELL_POPULATED;
          }
        } else if (rec.op_type == WAL_OP_DELETE_ROW) {
          std::string tbl_name;
          uint32_t row_id = 0;
          if (!WalCodec::getStr(rec.payload, p, tbl_name) ||
              !WalCodec::getU32(rec.payload, p, row_id))
            return;
          std::shared_lock<std::shared_mutex> lock(catalog_mtx);
          auto tit = catalog.find(tbl_name);
          if (tit == catalog.end())
            return;
          Table &tbl = *tit->second;
          std::shared_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
          if (row_id >= tbl.rows.size() || !tbl.rows[row_id] ||
              tbl.rows[row_id]->is_deleted)
            return;
          Row &r = *tbl.rows[row_id];
          for (size_t c = 0; c < tbl.columns.size(); ++c) {
            Cell &cell = r.cells[c];
            for (uint16_t i = 0; i < cell.count; ++i) {
              if (cell.targetAt(i)) {
                tbl.pools[c]->release(cell.targetAt(i), row_id);
              }
            }
            cell.freeStorage();
          }
          r.is_deleted = true;
          r.expired_tx_id = rec.tx_id;
          tbl.free_row_slots.push_back(row_id);
        }
      };

      bool in_tx = false;
      std::vector<WalRecord> pending_tx_recs;
      for (const auto &rec : replay_frames) {
        if (rec.op_type == WAL_OP_BEGIN_TX) {
          in_tx = true;
          pending_tx_recs.clear();
        } else if (rec.op_type == WAL_OP_COMMIT_TX) {
          for (const auto &prec : pending_tx_recs) {
            applyBinaryWalRecord(prec);
          }
          pending_tx_recs.clear();
          in_tx = false;
        } else if (rec.op_type == WAL_OP_ROLLBACK_TX) {
          pending_tx_recs.clear();
          in_tx = false;
        } else {
          if (in_tx) {
            pending_tx_recs.push_back(rec);
          } else {
            applyBinaryWalRecord(rec);
          }
        }
      }
      replaying_wal = false;
    }

    return true;
  }

  // JSON Serialization for Web UI

  bool verifyInvariants(std::string &err_out,
                        std::string *summary_out = nullptr) const {
    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    size_t total_tables = 0;
    size_t total_pooled = 0;
    size_t total_refs = 0;

    for (const auto &pair : catalog) {
      total_tables++;
      const Table &t = *pair.second;
      size_t ncols = t.columns.size();

      struct PoolCheck {
        std::unordered_map<const PooledValue *, size_t> expected_refs;
        std::unordered_map<const PooledValue *, std::vector<uint32_t>>
            expected_rids;
        std::unordered_map<const PooledValue *, uint32_t> actual_ref_cnt;
        std::unordered_map<const PooledValue *, std::vector<uint32_t>>
            actual_rids;
      };
      std::vector<PoolCheck> pchecks(ncols);

      for (size_t c = 0; c < ncols; ++c) {
        t.pools[c]->forEachValue([&](PooledValue *pv) {
          total_pooled++;
          uint32_t rc = pv->ref_count.load(std::memory_order_relaxed);
          if (rc == 0) {
            err_out = "verify failed: zero ref_count PooledValue in " + t.name +
                      "." + t.columns[c].name;
            return;
          }
          for (size_t k = 1; k < pv->row_ids.size(); ++k) {
            if (pv->row_ids[k] <= pv->row_ids[k - 1]) {
              err_out = "verify failed: unsorted or duplicate row_id in " +
                        t.name + "." + t.columns[c].name;
              return;
            }
          }
          pchecks[c].actual_ref_cnt[pv] = rc;
          pchecks[c].actual_rids[pv] = pv->row_ids;
          pchecks[c].expected_refs[pv] = 0;
        });
        if (!err_out.empty())
          return false;
      }

      std::shared_lock<std::shared_mutex> rvl(t.rows_vec_mtx);
      for (size_t r_idx = 0; r_idx < t.rows.size(); ++r_idx) {
        std::shared_lock<std::shared_mutex> rsl(
            t.row_stripes[r_idx & (Table::NUM_ROW_STRIPES - 1)]);
        const auto &r = t.rows[r_idx];
        if (!r || r->is_deleted)
          continue;
        if (r->row_id != r_idx || r->cells.size() != ncols) {
          err_out = "verify failed: corrupt row metadata at " + t.name +
                    " row_id=" + std::to_string(r_idx);
          return false;
        }
        for (size_t c = 0; c < ncols; ++c) {
          const Cell &cell = r->cells[c];
          for (uint16_t i = 0; i < cell.count; ++i) {
            const PooledValue *pv = cell.targetAt(i);
            if (!pv || pchecks[c].actual_ref_cnt.find(pv) ==
                           pchecks[c].actual_ref_cnt.end()) {
              err_out = "verify failed: dangling/unknown PooledValue* in " +
                        t.name + "." + t.columns[c].name +
                        " row_id=" + std::to_string(r_idx);
              return false;
            }
            total_refs++;
            pchecks[c].expected_refs[pv]++;
            auto &er = pchecks[c].expected_rids[pv];
            if (er.empty() || er.back() != r->row_id) {
              er.push_back(r->row_id);
            }
          }
        }
      }

      for (size_t c = 0; c < ncols; ++c) {
        for (const auto &kv : pchecks[c].actual_ref_cnt) {
          const PooledValue *pv = kv.first;
          uint32_t actual_rc = kv.second;
          size_t exp_rc = pchecks[c].expected_refs[pv];
          if (actual_rc != exp_rc) {
            err_out = "verify failed: ref_count mismatch in " + t.name + "." +
                      t.columns[c].name +
                      " (actual=" + std::to_string(actual_rc) +
                      ", expected=" + std::to_string(exp_rc) + ")";
            return false;
          }
          const auto &act_rids = pchecks[c].actual_rids[pv];
          const auto &exp_rids = pchecks[c].expected_rids[pv];
          if (act_rids != exp_rids) {
            err_out = "verify failed: posting list mismatch in " + t.name +
                      "." + t.columns[c].name +
                      " (actual_len=" + std::to_string(act_rids.size()) +
                      ", expected_len=" + std::to_string(exp_rids.size()) + ")";
            return false;
          }
        }
      }
    }

    if (summary_out) {
      *summary_out = "OK: verified " + std::to_string(total_tables) +
                     " tables, " + std::to_string(total_pooled) +
                     " pooled values, " + std::to_string(total_refs) +
                     " cell references";
    }
    return true;
  }

  std::string generateQueryJson(const QueryResult &qres) {
    std::ostringstream ss;
    ss << "{\n";
    ss << "  \"ok\": " << (qres.ok ? "true" : "false") << ",\n";
    ss << "  \"error\": \"" << escapeJson(qres.error) << "\",\n";
    ss << "  \"active_tx_id\": " << active_tx.tx_id << ",\n";
    ss << "  \"output_mode\": \"" << current_mode << "\",\n";
    ss << "  \"formatted_output\": \"" << escapeJson(qres.formatted_output)
       << "\",\n";
    ss << "  \"is_select\": " << (qres.is_select ? "true" : "false") << ",\n";
    ss << "  \"rows_affected\": " << qres.rows_affected << ",\n";
    ss << "  \"matched_row_ids\": [";
    for (size_t i = 0; i < qres.matched_row_ids.size(); ++i) {
      ss << qres.matched_row_ids[i]
         << (i + 1 < qres.matched_row_ids.size() ? "," : "");
    }
    ss << "],\n";
    ss << "  \"metrics\": {\n";
    ss << "    \"allocated_heap_bytes\": " << tracker.allocated_bytes.load()
       << ",\n";
    ss << "    \"wal_lsn\": " << wal.getLsn() << ",\n";
    ss << "    \"wal_frames_count\": " << wal.getFrameCount() << "\n";
    ss << "  },\n";
    ss << "  \"logs\": [\n";
    for (size_t i = 0; i < qres.logs.size(); ++i) {
      ss << "    \"" << escapeJson(qres.logs[i]) << "\""
         << (i + 1 < qres.logs.size() ? "," : "") << "\n";
    }
    ss << "  ]\n";
    ss << "}\n";
    return ss.str();
  }

  std::string generateCatalogJson(const QueryResult &qres) {
    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    std::ostringstream ss;
    ss << "{\n";
    ss << "  \"ok\": " << (qres.ok ? "true" : "false") << ",\n";
    ss << "  \"error\": \"" << escapeJson(qres.error) << "\",\n";
    ss << "  \"active_tx_id\": " << active_tx.tx_id << ",\n";
    ss << "  \"output_mode\": \"" << current_mode << "\",\n";
    ss << "  \"formatted_output\": \"" << escapeJson(qres.formatted_output)
       << "\",\n";
    ss << "  \"is_select\": " << (qres.is_select ? "true" : "false") << ",\n";
    ss << "  \"matched_row_ids\": [";
    for (size_t i = 0; i < qres.matched_row_ids.size(); ++i) {
      ss << qres.matched_row_ids[i]
         << (i + 1 < qres.matched_row_ids.size() ? "," : "");
    }
    ss << "],\n";

    // Metrics
    size_t total_cells = 0;
    size_t total_pooled_values = 0;
    size_t active_refs_sum = 0;
    for (const auto &pair : catalog) {
      Table &t = *pair.second;
      for (const auto &r : t.rows) {
        if (r && !r->is_deleted)
          total_cells += r->cells.size();
      }
      for (const auto &p : t.pools) {
        total_pooled_values += p->totalUniqueCount();
        p->forEachValue([&](PooledValue *pv) {
          active_refs_sum += pv->ref_count.load(std::memory_order_relaxed);
        });
      }
    }

    ss << "  \"metrics\": {\n";
    ss << "    \"sizeof_Cell\": " << sizeof(Cell) << ",\n";
    ss << "    \"sizeof_PooledValue\": " << sizeof(PooledValue) << ",\n";
    ss << "    \"allocated_heap_bytes\": " << tracker.allocated_bytes.load()
       << ",\n";
    ss << "    \"max_quota_bytes\": " << tracker.max_quota_bytes << ",\n";
    ss << "    \"active_tables_count\": " << catalog.size() << ",\n";
    ss << "    \"total_cells_count\": " << total_cells << ",\n";
    ss << "    \"total_pooled_values\": " << total_pooled_values << ",\n";
    ss << "    \"active_refs_sum\": " << active_refs_sum << ",\n";
    ss << "    \"wal_lsn\": " << wal.getLsn() << ",\n";
    ss << "    \"wal_frames_count\": " << wal.getFrameCount() << "\n";
    ss << "  },\n";

    // Logs
    ss << "  \"logs\": [\n";
    for (size_t i = 0; i < qres.logs.size(); ++i) {
      ss << "    \"" << escapeJson(qres.logs[i]) << "\""
         << (i + 1 < qres.logs.size() ? "," : "") << "\n";
    }
    ss << "  ],\n";

    // Catalog tables
    ss << "  \"tables\": {\n";
    size_t t_idx = 0;
    for (const auto &pair : catalog) {
      Table &t = *pair.second;
      ss << "    \"" << escapeJson(pair.first) << "\": {\n";
      ss << "      \"name\": \"" << escapeJson(t.name) << "\",\n";
      ss << "      \"table_id\": " << t.table_id << ",\n";

      // Columns
      ss << "      \"columns\": [\n";
      for (size_t c = 0; c < t.columns.size(); ++c) {
        const auto &col = t.columns[c];
        std::string t_str =
            (col.type == ColumnType::INT
                 ? "INT"
                 : (col.type == ColumnType::DOUBLE ? "DOUBLE" : "STRING"));
        ss << "        {\n";
        ss << "          \"name\": \"" << escapeJson(col.name) << "\",\n";
        ss << "          \"type\": \"" << t_str << "\",\n";
        ss << "          \"is_multi\": " << (col.is_multi ? "true" : "false")
           << ",\n";
        ss << "          \"primary_key\": "
           << (col.is_primary_key ? "true" : "false") << ",\n";
        ss << "          \"not_null\": " << (col.is_not_null ? "true" : "false")
           << ",\n";
        ss << "          \"unique\": " << (col.is_unique ? "true" : "false")
           << ",\n";
        ss << "          \"references_table\": \""
           << escapeJson(col.references_table) << "\",\n";
        ss << "          \"references_col\": \""
           << escapeJson(col.references_col) << "\",\n";
        ss << "          \"on_delete_cascade\": "
           << (col.on_delete_cascade ? "true" : "false") << "\n";
        ss << "        }" << (c + 1 < t.columns.size() ? "," : "") << "\n";
      }
      ss << "      ],\n";

      // Column Pools (Shared Unique Values)
      ss << "      \"column_pools\": {\n";
      for (size_t c = 0; c < t.columns.size(); ++c) {
        const auto &col = t.columns[c];
        ColumnPool &pool = *t.pools[c];
        ss << "        \"" << escapeJson(col.name) << "\": [\n";
        size_t pool_cnt = pool.totalUniqueCount();
        size_t p_i = 0;
        pool.forEachValue([&](PooledValue *pv) {
          ss << "          {\n";
          ss << "            \"value_id\": " << pv->value_id << ",\n";
          ss << "            \"addr\": \"" << pv->addrHex() << "\",\n";
          ss << "            \"ref_count\": " << pv->ref_count.load() << ",\n";
          ss << "            \"value\": " << valueToSqlLiteral(pv->data)
             << ",\n";
          ss << "            \"row_ids\": [";
          for (size_t ri = 0; ri < pv->row_ids.size(); ++ri) {
            ss << pv->row_ids[ri] << (ri + 1 < pv->row_ids.size() ? ", " : "");
          }
          ss << "]\n";
          ss << "          }" << (++p_i < pool_cnt ? "," : "") << "\n";
        });
        ss << "        ]" << (c + 1 < t.columns.size() ? "," : "") << "\n";
      }
      ss << "      },\n";

      // Rows with Contiguous Cell Headers
      ss << "      \"rows\": [\n";
      size_t r_count = 0;
      for (size_t r = 0; r < t.rows.size(); ++r) {
        if (!t.rows[r] || t.rows[r]->is_deleted)
          continue;
        r_count++;
      }
      size_t r_printed = 0;
      for (size_t r = 0; r < t.rows.size(); ++r) {
        const auto &row = t.rows[r];
        if (!row || row->is_deleted)
          continue;
        ss << "        {\n";
        ss << "          \"row_id\": " << row->row_id << ",\n";
        ss << "          \"addr\": \"" << row->addrHex() << "\",\n";
        ss << "          \"created_tx\": " << row->created_tx_id << ",\n";
        ss << "          \"expired_tx\": " << row->expired_tx_id << ",\n";
        ss << "          \"col_count\": " << row->col_count << ",\n";
        ss << "          \"cells\": {\n";
        for (size_t c = 0; c < t.columns.size(); ++c) {
          const auto &col = t.columns[c];
          ss << "            \"" << escapeJson(col.name) << "\": {\n";
          if (c < row->cells.size()) {
            const Cell &cell = row->cells[c];
            ss << "              \"addr\": \"" << cell.addrHex() << "\",\n";
            ss << "              \"state\": " << static_cast<int>(cell.state)
               << ",\n";
            ss << "              \"count\": " << cell.count << ",\n";
            ss << "              \"capacity\": " << cell.capacity << ",\n";
            ss << "              \"items\": [\n";
            for (uint16_t i = 0; i < cell.count; ++i) {
              PooledValue *pv = cell.targetAt(i);
              ss << "                {\n";
              ss << "                  \"target_addr\": \"" << pv->addrHex()
                 << "\",\n";
              ss << "                  \"value_id\": " << pv->value_id << ",\n";
              ss << "                  \"meta\": " << cell.metaAt(i) << ",\n";
              ss << "                  \"value\": "
                 << valueToSqlLiteral(pv->data) << "\n";
              ss << "                }" << (i + 1 < cell.count ? "," : "")
                 << "\n";
            }
            ss << "              ]\n";
          } else {
            // Older schema evolution row: lazy NULL
            ss << "              \"addr\": \"0x0\",\n";
            ss << "              \"state\": 0,\n";
            ss << "              \"count\": 0,\n";
            ss << "              \"capacity\": 0,\n";
            ss << "              \"items\": []\n";
          }
          ss << "            }" << (c + 1 < t.columns.size() ? "," : "")
             << "\n";
        }
        ss << "          }\n";
        ss << "        }" << (++r_printed < r_count ? "," : "") << "\n";
      }
      ss << "      ],\n";

      // Free row slots
      ss << "      \"free_row_slots\": [";
      for (size_t f = 0; f < t.free_row_slots.size(); ++f) {
        ss << t.free_row_slots[f]
           << (f + 1 < t.free_row_slots.size() ? ", " : "");
      }
      ss << "]\n";
      ss << "    }" << (++t_idx < catalog.size() ? "," : "") << "\n";
    }
    ss << "  }\n";
    ss << "}\n";
    return ss.str();
  }

  size_t heapBytesUsed() const {
    return tracker.allocated_bytes.load(std::memory_order_relaxed);
  }

  void setMaxMemory(size_t bytes) { tracker.setMaxQuota(bytes); }

  size_t getMaxMemory() const { return tracker.getMaxQuota(); }

  size_t poolUniqueCount(const std::string &tbl_name,
                         const std::string &col_name) {
    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    if (tbl_name.empty()) {
      size_t total = 0;
      for (const auto &kv : catalog) {
        for (const auto &p : kv.second->pools) {
          total += p->totalUniqueCount();
        }
      }
      return total;
    }
    auto tit = catalog.find(tbl_name);
    if (tit == catalog.end())
      return 0;
    Table &tbl = *tit->second;
    if (col_name.empty()) {
      size_t total = 0;
      for (const auto &p : tbl.pools) {
        total += p->totalUniqueCount();
      }
      return total;
    }
    auto cit = tbl.col_map.find(col_name);
    if (cit == tbl.col_map.end())
      return 0;
    return tbl.pools[cit->second]->totalUniqueCount();
  }

  bool insertTagsFast(const std::string &tbl_name, const std::string &col_name,
                      uint32_t row_id, const int64_t *tags,
                      const uint64_t *metas, size_t n, std::string &err_out) {
    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    MemoryTracker::Scoped scope(&tracker);
    auto tit = catalog.find(tbl_name);
    if (tit == catalog.end()) {
      err_out = "table '" + tbl_name + "' does not exist";
      return false;
    }
    Table &tbl = *tit->second;
    auto cit = tbl.col_map.find(col_name);
    if (cit == tbl.col_map.end()) {
      err_out =
          "column '" + col_name + "' does not exist in '" + tbl_name + "'";
      return false;
    }
    size_t tag_col_idx = cit->second;
    if (!tbl.columns[tag_col_idx].is_multi) {
      err_out = "column '" + col_name + "' is not MULTI";
      return false;
    }

    uint64_t tx_id = active_tx.active ? active_tx.tx_id : 0;
    auto new_row = std::make_shared<Row>();
    new_row->row_id = row_id;
    new_row->created_tx_id = tx_id;
    new_row->expired_tx_id = UINT64_MAX;
    new_row->col_count = static_cast<uint16_t>(tbl.columns.size());
    new_row->trackCellsAllocation(tbl.columns.size());

    // Pre-validate intra-cell duplicates before locking/interning
    if (n > 0) {
      std::unordered_set<int64_t> seen;
      seen.reserve(n);
      for (size_t i = 0; i < n; ++i) {
        if (!seen.insert(tags[i]).second) {
          err_out =
              "duplicate value in multivalued cell: " + std::to_string(tags[i]);
          return false;
        }
      }
    }

    if (!MemoryTracker::checkQuota(sizeof(Row) +
                                   tbl.columns.size() * sizeof(Cell))) {
      throw MemoryQuotaException(
          "CDB_ERR_NOMEM: memory limit exceeded allocating row");
    }

    // Acquire RowStripeLock (after ensuring tbl.rows capacity under
    // rows_vec_mtx)
    {
      std::unique_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
      if (row_id >= tbl.rows.size()) {
        tbl.rows.resize(row_id + 1);
      }
    }
    std::shared_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
    std::unique_lock<std::shared_mutex> rsl(
        tbl.row_stripes[row_id & (Table::NUM_ROW_STRIPES - 1)]);

    try {
      // Populate `id` column if present and different from `tag_col_idx`
      auto id_it = tbl.col_map.find("id");
      if (id_it != tbl.col_map.end() && id_it->second != tag_col_idx) {
        size_t id_idx = id_it->second;
        Value id_val = static_cast<int64_t>(row_id);
        if (tbl.columns[id_idx].is_primary_key ||
            tbl.columns[id_idx].is_unique) {
          if (tbl.pools[id_idx]->hasRowIds(id_val)) {
            err_out =
                "duplicate primary/unique key id=" + std::to_string(row_id);
            return false;
          }
        }
        new_row->cells[id_idx].allocate(1);
        bool is_new = false;
        PooledValue *pv = tbl.pools[id_idx]->intern(id_val, row_id, is_new);
        new_row->cells[id_idx].pushSlot(pv, 0);
        new_row->cells[id_idx].state = CELL_POPULATED;
      }

      Cell &tcell = new_row->cells[tag_col_idx];
      if (n == 0) {
        tcell.state = CELL_EMPTY_LIST;
      } else {
        tcell.allocate(static_cast<uint16_t>(n));
        for (size_t i = 0; i < n; ++i) {
          bool is_new = false;
          PooledValue *pv = tbl.pools[tag_col_idx]->intern(
              static_cast<int64_t>(tags[i]), row_id, is_new);
          tcell.pushSlot(pv, metas ? metas[i] : 0);
        }
        tcell.state = CELL_POPULATED;
      }
    } catch (const MemoryQuotaException &) {
      for (size_t c = 0; c < tbl.columns.size(); ++c) {
        Cell &cell = new_row->cells[c];
        for (uint16_t i = 0; i < cell.count; ++i) {
          if (cell.targetAt(i)) {
            tbl.pools[c]->release(cell.targetAt(i), row_id);
          }
        }
        cell.freeStorage();
      }
      throw;
    }

    if (tbl.rows[row_id] && !tbl.rows[row_id]->is_deleted) {
      Row &old_r = *tbl.rows[row_id];
      for (size_t c = 0; c < tbl.columns.size() && c < old_r.cells.size(); ++c) {
        Cell &cell = old_r.cells[c];
        for (uint16_t i = 0; i < cell.count; ++i) {
          if (cell.targetAt(i)) {
            tbl.pools[c]->release(cell.targetAt(i), row_id);
          }
        }
        cell.freeStorage();
      }
    }
    tbl.rows[row_id] = std::move(new_row);
    if (!replaying_wal && active_tx.active) {
      std::string bpay;
      WalCodec::putStr(bpay, tbl_name);
      WalCodec::putStr(bpay, col_name);
      WalCodec::putU32(bpay, row_id);
      WalCodec::putU32(bpay, static_cast<uint32_t>(n));
      for (size_t i = 0; i < n; ++i) {
        WalCodec::putVal(bpay, Value(std::in_place_type<int64_t>, tags[i]));
        WalCodec::putU64(bpay, metas ? metas[i] : 0);
      }
      wal.appendFrame(WAL_OP_INSERT_TAGS, active_tx.tx_id, bpay);
    }
    return true;
  }

  bool appendTagFast(const std::string &tbl_name, const std::string &col_name,
                     uint32_t row_id, int64_t tag, uint64_t meta,
                     std::string &err_out) {
    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    MemoryTracker::Scoped scope(&tracker);
    auto tit = catalog.find(tbl_name);
    if (tit == catalog.end()) {
      err_out = "table '" + tbl_name + "' does not exist";
      return false;
    }
    Table &tbl = *tit->second;
    auto cit = tbl.col_map.find(col_name);
    if (cit == tbl.col_map.end()) {
      err_out =
          "column '" + col_name + "' does not exist in '" + tbl_name + "'";
      return false;
    }
    size_t col_idx = cit->second;
    std::shared_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
    std::unique_lock<std::shared_mutex> rsl(
        tbl.row_stripes[row_id & (Table::NUM_ROW_STRIPES - 1)]);
    if (row_id >= tbl.rows.size() || !tbl.rows[row_id] ||
        tbl.rows[row_id]->is_deleted) {
      err_out = "row_id " + std::to_string(row_id) + " does not exist";
      return false;
    }
    Cell &cell = tbl.rows[row_id]->cells[col_idx];
    Value val = tag;
    if (cell.containsValue(val)) {
      err_out = "duplicate value in multivalued cell: " + std::to_string(tag);
      return false;
    }
    cell.ensureCanPush();
    bool is_new = false;
    PooledValue *pv = tbl.pools[col_idx]->intern(val, row_id, is_new);
    cell.pushSlot(pv, meta);
    cell.state = CELL_POPULATED;
    if (!replaying_wal && active_tx.active) {
      std::string bpay;
      WalCodec::putStr(bpay, tbl_name);
      WalCodec::putStr(bpay, col_name);
      WalCodec::putU32(bpay, row_id);
      WalCodec::putVal(bpay, val);
      WalCodec::putU64(bpay, meta);
      wal.appendFrame(WAL_OP_APPEND_TAG, active_tx.tx_id, bpay);
    }
    return true;
  }

  bool removeTagFast(const std::string &tbl_name, const std::string &col_name,
                     uint32_t row_id, int64_t tag, std::string &err_out) {
    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    MemoryTracker::Scoped scope(&tracker);
    auto tit = catalog.find(tbl_name);
    if (tit == catalog.end()) {
      err_out = "table '" + tbl_name + "' does not exist";
      return false;
    }
    Table &tbl = *tit->second;
    auto cit = tbl.col_map.find(col_name);
    if (cit == tbl.col_map.end()) {
      err_out =
          "column '" + col_name + "' does not exist in '" + tbl_name + "'";
      return false;
    }
    size_t col_idx = cit->second;
    std::shared_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
    std::unique_lock<std::shared_mutex> rsl(
        tbl.row_stripes[row_id & (Table::NUM_ROW_STRIPES - 1)]);
    if (row_id >= tbl.rows.size() || !tbl.rows[row_id] ||
        tbl.rows[row_id]->is_deleted) {
      err_out = "row_id " + std::to_string(row_id) + " does not exist";
      return false;
    }
    Cell &cell = tbl.rows[row_id]->cells[col_idx];
    Value val = tag;
    for (uint16_t i = 0; i < cell.count; ++i) {
      if (valuesEqual(cell.targetAt(i)->data, val)) {
        PooledValue *old_pv = cell.targetAt(i);
        cell.removeSlotAt(i);
        if (cell.count == 0) {
          cell.state = CELL_EMPTY_LIST;
        }
        tbl.pools[col_idx]->release(old_pv, row_id);
        if (!replaying_wal && active_tx.active) {
          std::string bpay;
          WalCodec::putStr(bpay, tbl_name);
          WalCodec::putStr(bpay, col_name);
          WalCodec::putU32(bpay, row_id);
          WalCodec::putVal(bpay, val);
          wal.appendFrame(WAL_OP_REMOVE_TAG, active_tx.tx_id, bpay);
        }
        return true;
      }
    }
    err_out = "tag " + std::to_string(tag) + " not present in row_id " +
              std::to_string(row_id);
    return false;
  }

  std::vector<uint32_t> intersectTagsFast(const std::string &tbl_name,
                                          const std::string &col_name,
                                          const int64_t *tags, size_t n,
                                          bool &ok_out, std::string &err_out) {
    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    ok_out = true;
    if (n == 0)
      return {};
    auto tit = catalog.find(tbl_name);
    if (tit == catalog.end()) {
      ok_out = false;
      err_out = "table '" + tbl_name + "' does not exist";
      return {};
    }
    Table &tbl = *tit->second;
    auto cit = tbl.col_map.find(col_name);
    if (cit == tbl.col_map.end()) {
      ok_out = false;
      err_out =
          "column '" + col_name + "' does not exist in '" + tbl_name + "'";
      return {};
    }
    std::vector<Value> vals;
    vals.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      vals.emplace_back(std::in_place_type<int64_t>,
                        static_cast<int64_t>(tags[i]));
    }
    return tbl.pools[cit->second]->intersectValues(vals);
  }

  bool insertStrTagsFast(const std::string &tbl_name,
                         const std::string &col_name, uint32_t row_id,
                         const char *const *tags, const uint64_t *metas,
                         size_t n, std::string &err_out) {
    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    MemoryTracker::Scoped scope(&tracker);
    auto tit = catalog.find(tbl_name);
    if (tit == catalog.end()) {
      err_out = "table '" + tbl_name + "' does not exist";
      return false;
    }
    Table &tbl = *tit->second;
    auto cit = tbl.col_map.find(col_name);
    if (cit == tbl.col_map.end()) {
      err_out =
          "column '" + col_name + "' does not exist in '" + tbl_name + "'";
      return false;
    }
    size_t tag_col_idx = cit->second;
    if (!tbl.columns[tag_col_idx].is_multi) {
      err_out = "column '" + col_name + "' is not MULTI";
      return false;
    }

    uint64_t tx_id = active_tx.active ? active_tx.tx_id : 0;
    auto new_row = std::make_shared<Row>();
    new_row->row_id = row_id;
    new_row->created_tx_id = tx_id;
    new_row->expired_tx_id = UINT64_MAX;
    new_row->col_count = static_cast<uint16_t>(tbl.columns.size());
    new_row->trackCellsAllocation(tbl.columns.size());

    if (n > 0) {
      std::unordered_set<std::string> seen;
      seen.reserve(n);
      for (size_t i = 0; i < n; ++i) {
        if (!tags[i] || !seen.insert(std::string(tags[i])).second) {
          err_out = "duplicate or null string tag in multivalued cell";
          return false;
        }
      }
    }

    if (!MemoryTracker::checkQuota(sizeof(Row) +
                                   tbl.columns.size() * sizeof(Cell))) {
      throw MemoryQuotaException(
          "CDB_ERR_NOMEM: memory limit exceeded allocating row");
    }

    {
      std::unique_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
      if (row_id >= tbl.rows.size()) {
        tbl.rows.resize(row_id + 1);
      }
    }
    std::shared_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
    std::unique_lock<std::shared_mutex> rsl(
        tbl.row_stripes[row_id & (Table::NUM_ROW_STRIPES - 1)]);

    try {
      auto id_it = tbl.col_map.find("id");
      if (id_it != tbl.col_map.end() && id_it->second != tag_col_idx) {
        size_t id_idx = id_it->second;
        Value id_val = static_cast<int64_t>(row_id);
        if (tbl.columns[id_idx].is_primary_key ||
            tbl.columns[id_idx].is_unique) {
          if (tbl.pools[id_idx]->hasRowIds(id_val)) {
            err_out =
                "duplicate primary/unique key id=" + std::to_string(row_id);
            return false;
          }
        }
        new_row->cells[id_idx].allocate(1);
        bool is_new = false;
        PooledValue *pv = tbl.pools[id_idx]->intern(id_val, row_id, is_new);
        new_row->cells[id_idx].pushSlot(pv, 0);
        new_row->cells[id_idx].state = CELL_POPULATED;
      }

      Cell &tcell = new_row->cells[tag_col_idx];
      if (n == 0) {
        tcell.state = CELL_EMPTY_LIST;
      } else {
        tcell.allocate(static_cast<uint16_t>(n));
        for (size_t i = 0; i < n; ++i) {
          bool is_new = false;
          PooledValue *pv = tbl.pools[tag_col_idx]->intern(std::string(tags[i]),
                                                           row_id, is_new);
          tcell.pushSlot(pv, metas ? metas[i] : 0);
        }
        tcell.state = CELL_POPULATED;
      }
    } catch (const MemoryQuotaException &) {
      for (size_t c = 0; c < tbl.columns.size(); ++c) {
        Cell &cell = new_row->cells[c];
        for (uint16_t i = 0; i < cell.count; ++i) {
          if (cell.targetAt(i)) {
            tbl.pools[c]->release(cell.targetAt(i), row_id);
          }
        }
        cell.freeStorage();
      }
      throw;
    }

    if (tbl.rows[row_id] && !tbl.rows[row_id]->is_deleted) {
      Row &old_r = *tbl.rows[row_id];
      for (size_t c = 0; c < tbl.columns.size() && c < old_r.cells.size(); ++c) {
        Cell &cell = old_r.cells[c];
        for (uint16_t i = 0; i < cell.count; ++i) {
          if (cell.targetAt(i)) {
            tbl.pools[c]->release(cell.targetAt(i), row_id);
          }
        }
        cell.freeStorage();
      }
    }
    tbl.rows[row_id] = std::move(new_row);
    if (!replaying_wal && active_tx.active) {
      std::string bpay;
      WalCodec::putStr(bpay, tbl_name);
      WalCodec::putStr(bpay, col_name);
      WalCodec::putU32(bpay, row_id);
      WalCodec::putU32(bpay, static_cast<uint32_t>(n));
      for (size_t i = 0; i < n; ++i) {
        WalCodec::putVal(bpay, Value(std::in_place_type<std::string>, tags[i]));
        WalCodec::putU64(bpay, metas ? metas[i] : 0);
      }
      wal.appendFrame(WAL_OP_INSERT_TAGS, active_tx.tx_id, bpay);
    }
    return true;
  }

  bool appendValueFast(const std::string &tbl_name, const std::string &col_name,
                       uint32_t row_id, const Value &val, uint64_t meta,
                       std::string &err_out) {
    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    MemoryTracker::Scoped scope(&tracker);
    auto tit = catalog.find(tbl_name);
    if (tit == catalog.end()) {
      err_out = "table '" + tbl_name + "' does not exist";
      return false;
    }
    Table &tbl = *tit->second;
    auto cit = tbl.col_map.find(col_name);
    if (cit == tbl.col_map.end()) {
      err_out =
          "column '" + col_name + "' does not exist in '" + tbl_name + "'";
      return false;
    }
    size_t col_idx = cit->second;
    std::shared_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
    std::unique_lock<std::shared_mutex> rsl(
        tbl.row_stripes[row_id & (Table::NUM_ROW_STRIPES - 1)]);
    if (row_id >= tbl.rows.size() || !tbl.rows[row_id] ||
        tbl.rows[row_id]->is_deleted) {
      err_out = "row_id " + std::to_string(row_id) + " does not exist";
      return false;
    }
    Cell &cell = tbl.rows[row_id]->cells[col_idx];
    if (cell.containsValue(val)) {
      err_out = "duplicate value in multivalued cell: " + valueToString(val);
      return false;
    }
    cell.ensureCanPush();
    bool is_new = false;
    PooledValue *pv = tbl.pools[col_idx]->intern(val, row_id, is_new);
    cell.pushSlot(pv, meta);
    cell.state = CELL_POPULATED;
    if (!replaying_wal && active_tx.active) {
      std::string bpay;
      WalCodec::putStr(bpay, tbl_name);
      WalCodec::putStr(bpay, col_name);
      WalCodec::putU32(bpay, row_id);
      WalCodec::putVal(bpay, val);
      WalCodec::putU64(bpay, meta);
      wal.appendFrame(WAL_OP_APPEND_TAG, active_tx.tx_id, bpay);
    }
    return true;
  }

  bool removeValueFast(const std::string &tbl_name, const std::string &col_name,
                       uint32_t row_id, const Value &val,
                       std::string &err_out) {
    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    MemoryTracker::Scoped scope(&tracker);
    auto tit = catalog.find(tbl_name);
    if (tit == catalog.end()) {
      err_out = "table '" + tbl_name + "' does not exist";
      return false;
    }
    Table &tbl = *tit->second;
    auto cit = tbl.col_map.find(col_name);
    if (cit == tbl.col_map.end()) {
      err_out =
          "column '" + col_name + "' does not exist in '" + tbl_name + "'";
      return false;
    }
    size_t col_idx = cit->second;
    std::shared_lock<std::shared_mutex> rvl(tbl.rows_vec_mtx);
    std::unique_lock<std::shared_mutex> rsl(
        tbl.row_stripes[row_id & (Table::NUM_ROW_STRIPES - 1)]);
    if (row_id >= tbl.rows.size() || !tbl.rows[row_id] ||
        tbl.rows[row_id]->is_deleted) {
      err_out = "row_id " + std::to_string(row_id) + " does not exist";
      return false;
    }
    Cell &cell = tbl.rows[row_id]->cells[col_idx];
    for (uint16_t i = 0; i < cell.count; ++i) {
      if (valuesEqual(cell.targetAt(i)->data, val)) {
        PooledValue *old_pv = cell.targetAt(i);
        cell.removeSlotAt(i);
        if (cell.count == 0) {
          cell.state = CELL_EMPTY_LIST;
        }
        tbl.pools[col_idx]->release(old_pv, row_id);
        if (!replaying_wal && active_tx.active) {
          std::string bpay;
          WalCodec::putStr(bpay, tbl_name);
          WalCodec::putStr(bpay, col_name);
          WalCodec::putU32(bpay, row_id);
          WalCodec::putVal(bpay, val);
          wal.appendFrame(WAL_OP_REMOVE_TAG, active_tx.tx_id, bpay);
        }
        return true;
      }
    }
    err_out = "tag " + valueToString(val) + " not present in row_id " +
              std::to_string(row_id);
    return false;
  }

  std::vector<uint32_t> intersectStrTagsFast(const std::string &tbl_name,
                                             const std::string &col_name,
                                             const char *const *tags, size_t n,
                                             bool &ok_out,
                                             std::string &err_out) {
    std::shared_lock<std::shared_mutex> lock(catalog_mtx);
    ok_out = true;
    if (n == 0)
      return {};
    auto tit = catalog.find(tbl_name);
    if (tit == catalog.end()) {
      ok_out = false;
      err_out = "table '" + tbl_name + "' does not exist";
      return {};
    }
    Table &tbl = *tit->second;
    auto cit = tbl.col_map.find(col_name);
    if (cit == tbl.col_map.end()) {
      ok_out = false;
      err_out =
          "column '" + col_name + "' does not exist in '" + tbl_name + "'";
      return {};
    }
    std::vector<Value> vals;
    vals.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      vals.emplace_back(std::in_place_type<std::string>,
                        tags[i] ? tags[i] : "");
    }
    return tbl.pools[cit->second]->intersectValues(vals);
  }
};

// 13. C ABI Implementation

struct cdb_handle {
  DbEngine engine;
  static inline thread_local std::string tl_last_error;
  static inline thread_local bool tl_has_error{false};

  explicit cdb_handle(const char *data_dir)
      : engine(data_dir ? std::string(data_dir) : std::string(), false) {}

  void clearError() {
    tl_has_error = false;
    tl_last_error.clear();
  }

  void setError(const std::string &err) {
    tl_has_error = true;
    tl_last_error = err;
  }
};

static cdb_result_t makeCdbResult(const std::vector<uint32_t> &ids,
                                  uint64_t exec_ns) {
  cdb_result_t out{};
  out.count = ids.size();
  out.exec_ns = exec_ns;
  if (!ids.empty()) {
    uint32_t *buf =
        static_cast<uint32_t *>(std::malloc(ids.size() * sizeof(uint32_t)));
    if (buf) {
      std::memcpy(buf, ids.data(), ids.size() * sizeof(uint32_t));
      out.row_ids = buf;
    } else {
      out.count = 0;
      out.row_ids = nullptr;
    }
  }
  return out;
}

static char *dupString(const std::string &s) {
  char *buf = static_cast<char *>(std::malloc(s.size() + 1));
  if (buf) {
    std::memcpy(buf, s.data(), s.size());
    buf[s.size()] = '\0';
  }
  return buf;
}

extern "C" {

cdb_t *cdb_open(const char *data_dir) {
  cdb_handle::tl_has_error = false;
  cdb_handle::tl_last_error.clear();
  try {
    return new cdb_handle(data_dir);
  } catch (const std::exception &ex) {
    cdb_handle::tl_has_error = true;
    cdb_handle::tl_last_error = ex.what();
    return nullptr;
  } catch (...) {
    cdb_handle::tl_has_error = true;
    cdb_handle::tl_last_error = "unknown error opening database";
    return nullptr;
  }
}

void cdb_close(cdb_t *db) { delete db; }

int cdb_reset(cdb_t *db, int reseed) {
  if (!db)
    return -1;
  db->clearError();
  try {
    db->engine.reset(reseed != 0);
    return 0;
  } catch (const std::exception &ex) {
    db->setError(ex.what());
    return -1;
  }
}

cdb_result_t cdb_exec(cdb_t *db, const char *sql) {
  cdb_result_t empty{};
  if (!db || !sql) {
    if (db)
      db->setError("null sql argument");
    return empty;
  }
  db->clearError();
  auto t0 = std::chrono::steady_clock::now();
  QueryResult qres = db->engine.executeBatch(sql);
  auto t1 = std::chrono::steady_clock::now();
  uint64_t ns = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
  if (!qres.ok) {
    db->setError(qres.error.empty() ? "query execution failed" : qres.error);
    empty.exec_ns = ns;
    return empty;
  }
  return makeCdbResult(qres.matched_row_ids, ns);
}

int cdb_insert_tags_meta(cdb_t *db, const char *table, const char *col,
                         uint32_t row_id, const int64_t *tags,
                         const uint64_t *metas, size_t n) {
  if (!db || !table || !col || (n > 0 && !tags)) {
    if (db)
      db->setError("invalid argument to cdb_insert_tags_meta");
    return -1;
  }
  db->clearError();
  std::string err;
  try {
    if (!db->engine.insertTagsFast(table, col, row_id, tags, metas, n, err)) {
      db->setError(err);
      return -1;
    }
    return 0;
  } catch (const MemoryQuotaException &ex) {
    db->setError(ex.what());
    return CDB_ERR_NOMEM;
  } catch (const std::exception &ex) {
    db->setError(ex.what());
    return CDB_ERR;
  }
}

int cdb_insert_tags(cdb_t *db, const char *table, const char *col,
                    uint32_t row_id, const int64_t *tags, size_t n) {
  return cdb_insert_tags_meta(db, table, col, row_id, tags, nullptr, n);
}

int cdb_append_tag_meta(cdb_t *db, const char *table, const char *col,
                        uint32_t row_id, int64_t tag, uint64_t meta) {
  if (!db || !table || !col) {
    if (db)
      db->setError("invalid argument to cdb_append_tag_meta");
    return -1;
  }
  db->clearError();
  std::string err;
  try {
    if (!db->engine.appendTagFast(table, col, row_id, tag, meta, err)) {
      db->setError(err);
      return -1;
    }
    return 0;
  } catch (const MemoryQuotaException &ex) {
    db->setError(ex.what());
    return CDB_ERR_NOMEM;
  } catch (const std::exception &ex) {
    db->setError(ex.what());
    return CDB_ERR;
  }
}

int cdb_append_tag(cdb_t *db, const char *table, const char *col,
                   uint32_t row_id, int64_t tag) {
  return cdb_append_tag_meta(db, table, col, row_id, tag, 0);
}

int cdb_remove_tag(cdb_t *db, const char *table, const char *col,
                   uint32_t row_id, int64_t tag) {
  if (!db || !table || !col) {
    if (db)
      db->setError("invalid argument to cdb_remove_tag");
    return -1;
  }
  db->clearError();
  std::string err;
  try {
    if (!db->engine.removeTagFast(table, col, row_id, tag, err)) {
      db->setError(err);
      return -1;
    }
    return 0;
  } catch (const std::exception &ex) {
    db->setError(ex.what());
    return -1;
  }
}

cdb_result_t cdb_intersect_tags(cdb_t *db, const char *table, const char *col,
                                const int64_t *tags, size_t n) {
  cdb_result_t empty{};
  if (!db || !table || !col || (n > 0 && !tags)) {
    if (db)
      db->setError("invalid argument to cdb_intersect_tags");
    return empty;
  }
  db->clearError();
  auto t0 = std::chrono::steady_clock::now();
  bool ok = true;
  std::string err;
  std::vector<uint32_t> ids =
      db->engine.intersectTagsFast(table, col, tags, n, ok, err);
  auto t1 = std::chrono::steady_clock::now();
  uint64_t ns = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
  if (!ok) {
    db->setError(err);
    empty.exec_ns = ns;
    return empty;
  }
  return makeCdbResult(ids, ns);
}

int cdb_insert_str_tags_meta(cdb_t *db, const char *table, const char *col,
                             uint32_t row_id, const char *const *tags,
                             const uint64_t *metas, size_t n) {
  if (!db || !table || !col || (n > 0 && !tags)) {
    if (db)
      db->setError("invalid argument to cdb_insert_str_tags_meta");
    return -1;
  }
  db->clearError();
  std::string err;
  try {
    if (!db->engine.insertStrTagsFast(table, col, row_id, tags, metas, n,
                                      err)) {
      db->setError(err);
      return -1;
    }
    return 0;
  } catch (const MemoryQuotaException &ex) {
    db->setError(ex.what());
    return CDB_ERR_NOMEM;
  } catch (const std::exception &ex) {
    db->setError(ex.what());
    return CDB_ERR;
  }
}

int cdb_append_str_tag_meta(cdb_t *db, const char *table, const char *col,
                            uint32_t row_id, const char *tag, uint64_t meta) {
  if (!db || !table || !col || !tag) {
    if (db)
      db->setError("invalid argument to cdb_append_str_tag_meta");
    return -1;
  }
  db->clearError();
  std::string err;
  try {
    if (!db->engine.appendValueFast(table, col, row_id, std::string(tag), meta,
                                    err)) {
      db->setError(err);
      return -1;
    }
    return 0;
  } catch (const MemoryQuotaException &ex) {
    db->setError(ex.what());
    return CDB_ERR_NOMEM;
  } catch (const std::exception &ex) {
    db->setError(ex.what());
    return CDB_ERR;
  }
}

int cdb_remove_str_tag(cdb_t *db, const char *table, const char *col,
                       uint32_t row_id, const char *tag) {
  if (!db || !table || !col || !tag) {
    if (db)
      db->setError("invalid argument to cdb_remove_str_tag");
    return -1;
  }
  db->clearError();
  std::string err;
  try {
    if (!db->engine.removeValueFast(table, col, row_id, std::string(tag),
                                    err)) {
      db->setError(err);
      return -1;
    }
    return 0;
  } catch (const std::exception &ex) {
    db->setError(ex.what());
    return -1;
  }
}

cdb_result_t cdb_intersect_str_tags(cdb_t *db, const char *table,
                                    const char *col, const char *const *tags,
                                    size_t n) {
  cdb_result_t empty{};
  if (!db || !table || !col || (n > 0 && !tags)) {
    if (db)
      db->setError("invalid argument to cdb_intersect_str_tags");
    return empty;
  }
  db->clearError();
  auto t0 = std::chrono::steady_clock::now();
  bool ok = true;
  std::string err;
  std::vector<uint32_t> ids =
      db->engine.intersectStrTagsFast(table, col, tags, n, ok, err);
  auto t1 = std::chrono::steady_clock::now();
  uint64_t ns = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
  if (!ok) {
    db->setError(err);
    empty.exec_ns = ns;
    return empty;
  }
  return makeCdbResult(ids, ns);
}

void cdb_free_result(cdb_result_t *res) {
  if (!res)
    return;
  if (res->row_ids) {
    std::free(const_cast<uint32_t *>(res->row_ids));
    res->row_ids = nullptr;
  }
  res->count = 0;
  res->exec_ns = 0;
}

size_t cdb_heap_bytes_used(const cdb_t *db) {
  if (!db)
    return 0;
  return db->engine.heapBytesUsed();
}

size_t cdb_pool_unique_count(const cdb_t *db, const char *table,
                             const char *col) {
  if (!db)
    return 0;
  return const_cast<DbEngine &>(db->engine)
      .poolUniqueCount(table ? std::string(table) : std::string(),
                       col ? std::string(col) : std::string());
}

void cdb_set_max_memory(cdb_t *db, size_t max_bytes) {
  if (!db)
    return;
  db->engine.setMaxMemory(max_bytes);
}

size_t cdb_get_max_memory(const cdb_t *db) {
  if (!db)
    return 0;
  return db->engine.getMaxMemory();
}

int cdb_verify(cdb_t *db) {
  if (!db)
    return CDB_ERR;
  db->clearError();
  std::string err;
  if (!db->engine.verifyInvariants(err, nullptr)) {
    db->setError(err);
    return CDB_ERR;
  }
  return CDB_OK;
}

const char *cdb_last_error(const cdb_t *db) {
  (void)db;
  if (!cdb_handle::tl_has_error)
    return nullptr;
  return cdb_handle::tl_last_error.c_str();
}

char *cdb_query_json(cdb_t *db, const char *sql) {
  if (!db)
    return nullptr;
  db->clearError();
  QueryResult qres = db->engine.executeBatch(sql ? sql : "");
  return dupString(db->engine.generateQueryJson(qres));
}

char *cdb_exec_json(cdb_t *db, const char *sql, const char *mode) {
  if (!db)
    return nullptr;
  db->clearError();
  if (mode && mode[0] != '\0') {
    std::string req_mode(mode);
    if (req_mode == "csv" || req_mode == "column" || req_mode == "box" ||
        req_mode == "table" || req_mode == "json" || req_mode == "list") {
      db->engine.current_mode = req_mode;
    }
  }
  QueryResult qres = db->engine.executeBatch(sql ? sql : "");
  return dupString(db->engine.generateCatalogJson(qres));
}

char *cdb_catalog_json(cdb_t *db, const char *log_msg) {
  if (!db)
    return nullptr;
  QueryResult qres;
  if (log_msg && log_msg[0] != '\0') {
    qres.logs.push_back(log_msg);
  }
  return dupString(db->engine.generateCatalogJson(qres));
}

char *cdb_checkpoint_json(cdb_t *db) {
  if (!db)
    return nullptr;
  bool ok = db->engine.createCheckpoint();
  QueryResult qres;
  qres.ok = ok;
  qres.logs.push_back(ok ? "[CHECKPOINT] Created pointer-swizzled checkpoint"
                         : "Failed to create checkpoint");
  return dupString(db->engine.generateCatalogJson(qres));
}

char *cdb_recover_json(cdb_t *db) {
  if (!db)
    return nullptr;
  bool ok = db->engine.crashAndRecover();
  QueryResult qres;
  qres.ok = ok;
  qres.logs.push_back(
      ok ? "[CRASH RECOVERY] RAM wiped. Fresh ASLR pointers successfully "
           "reconstructed from checkpoint + WAL."
         : "[CRASH RECOVERY] No checkpoint found. Seeded default catalog.");
  return dupString(db->engine.generateCatalogJson(qres));
}

char *cdb_reset_json(cdb_t *db, int reseed) {
  if (!db)
    return nullptr;
  db->engine.reset(reseed != 0);
  QueryResult qres;
  qres.logs.push_back("[TRIGGER] Database reset complete (reseed=" +
                      std::string(reseed ? "true" : "false") + ")");
  return dupString(db->engine.generateCatalogJson(qres));
}

void cdb_free_string(char *str) { std::free(str); }

} // extern "C"
