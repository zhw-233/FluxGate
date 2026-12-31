#pragma once

#include <boost/beast/http/fields.hpp>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>

#include "fluxgate/config.hpp"

namespace fluxgate {

struct AdmissionKey {
  bool anonymous = true;
  std::string token;
  bool operator==(const AdmissionKey&) const = default;
};

struct AdmissionKeyHash {
  std::size_t operator()(const AdmissionKey& key) const noexcept;
};

// Call after read_header(), before parsing trailers. nullopt means HTTP 400.
[[nodiscard]] std::optional<AdmissionKey> extract_admission_key(
    const boost::beast::http::fields& fields);

class AdmissionController;

class InFlightGuard {
 public:
  InFlightGuard() = default;
  InFlightGuard(const InFlightGuard&) = delete;
  InFlightGuard& operator=(const InFlightGuard&) = delete;
  InFlightGuard(InFlightGuard&&) noexcept = default;
  InFlightGuard& operator=(InFlightGuard&& other) noexcept;
  ~InFlightGuard();
  void release() noexcept;

 private:
  friend class AdmissionController;
  InFlightGuard(std::weak_ptr<AdmissionController> owner, AdmissionKey key) noexcept;

  std::weak_ptr<AdmissionController> owner_;
  AdmissionKey key_;
};

enum class AdmissionStatus { Admitted, MaxInFlightExceeded, RpmLimitExceeded };

struct AdmissionResult {
  AdmissionStatus status;
  std::uint64_t retry_after_seconds;
  InFlightGuard guard;
};

// Shared by all sessions on the single io_context. Construct with make_shared.
class AdmissionController : public std::enable_shared_from_this<AdmissionController> {
 public:
  using Clock = std::function<std::chrono::steady_clock::time_point()>;

  explicit AdmissionController(const Config& config, Clock clock = std::chrono::steady_clock::now);
  AdmissionController(const AdmissionController&) = delete;
  AdmissionController& operator=(const AdmissionController&) = delete;

  [[nodiscard]] AdmissionResult try_admit(const AdmissionKey& key);
  [[nodiscard]] std::size_t in_flight() const noexcept;
  [[nodiscard]] std::size_t peak_in_flight() const noexcept;
  [[nodiscard]] std::size_t tracked_api_keys() const noexcept;

 private:
  friend class InFlightGuard;
  struct Bucket {
    std::uint64_t units;
    std::chrono::steady_clock::time_point last_refill;
    std::list<AdmissionKey>::iterator position;
  };

  Bucket& refill(const AdmissionKey& key);
  void release(const AdmissionKey& key) noexcept;

  const std::size_t max_in_flight_;
  const std::size_t max_in_flight_per_key_;
  const std::size_t max_tracked_api_keys_;
  const std::uint64_t rpm_limit_;
  const std::uint64_t capacity_;
  Clock clock_;
  std::size_t in_flight_ = 0;
  std::size_t peak_in_flight_ = 0;
  std::list<AdmissionKey> lru_;
  std::unordered_map<AdmissionKey, Bucket, AdmissionKeyHash> rpm_buckets_;
  std::unordered_map<AdmissionKey, std::size_t, AdmissionKeyHash> active_in_flight_by_key_;
};

}  // namespace fluxgate
