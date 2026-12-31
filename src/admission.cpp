#include "fluxgate/admission.hpp"

#include <algorithm>
#include <boost/beast/core/string.hpp>
#include <boost/beast/http/rfc7230.hpp>
#include <stdexcept>
#include <utility>

namespace fluxgate {
namespace beast = boost::beast;
namespace http = beast::http;

std::size_t AdmissionKeyHash::operator()(const AdmissionKey& key) const noexcept {
  return (std::hash<std::string>{}(key.token) << 1) | static_cast<std::size_t>(key.anonymous);
}

std::optional<AdmissionKey> extract_admission_key(const http::fields& fields) {
  const auto [first, last] = fields.equal_range(http::field::connection);
  if (std::any_of(first, last, [](const auto& entry) {
        return http::token_list(entry.value()).exists("authorization");
      })) {
    return AdmissionKey{};
  }

  const auto count = fields.count(http::field::authorization);
  if (count == 0) {
    return AdmissionKey{};
  }
  if (count > 1) {
    return std::nullopt;
  }
  auto value = fields[http::field::authorization];
  const auto start = value.find_first_not_of(" \t");
  if (start == beast::string_view::npos) {
    return AdmissionKey{};
  }
  value = value.substr(start, value.find_last_not_of(" \t") - start + 1);
  const auto space = value.find_first_of(" \t");
  if (!beast::iequals(value.substr(0, space), "bearer")) {
    return AdmissionKey{};
  }
  const auto credential = value.find_first_not_of(" \t", space);
  if (credential == beast::string_view::npos ||
      value.find_first_of(" \t,", credential) != beast::string_view::npos) {
    return std::nullopt;
  }
  return AdmissionKey{false, std::string(value.substr(credential))};
}

InFlightGuard::InFlightGuard(std::weak_ptr<AdmissionController> owner, AdmissionKey key) noexcept
    : owner_(std::move(owner)), key_(std::move(key)) {}

InFlightGuard& InFlightGuard::operator=(InFlightGuard&& other) noexcept {
  if (this != &other) {
    release();
    owner_ = std::move(other.owner_);
    key_ = std::move(other.key_);
  }
  return *this;
}

InFlightGuard::~InFlightGuard() {
  release();
}

void InFlightGuard::release() noexcept {
  if (const auto owner = owner_.lock()) {
    owner_.reset();
    owner->release(key_);
  }
}

AdmissionController::AdmissionController(const Config& config, Clock clock)
    : max_in_flight_(config.max_in_flight),
      max_in_flight_per_key_(config.max_in_flight_per_key),
      max_tracked_api_keys_(config.max_tracked_api_keys),
      rpm_limit_(config.rpm_limit),
      capacity_(config.checked_rpm_capacity()),
      clock_(std::move(clock)) {
  if (max_in_flight_ == 0 || max_tracked_api_keys_ == 0) {
    throw std::invalid_argument("admission and key tracking limits must be positive");
  }
}

AdmissionController::Bucket& AdmissionController::refill(const AdmissionKey& key) {
  const auto now = clock_();
  const auto found = rpm_buckets_.find(key);
  if (found == rpm_buckets_.end()) {
    if (rpm_buckets_.size() == max_tracked_api_keys_) {
      rpm_buckets_.erase(lru_.back());
      lru_.pop_back();
    }
    lru_.push_front(key);
    try {
      return rpm_buckets_.emplace(key, Bucket{capacity_, now, lru_.begin()}).first->second;
    } catch (...) {
      lru_.pop_front();
      throw;
    }
  }

  auto& bucket = found->second;
  lru_.splice(lru_.begin(), lru_, bucket.position);
  // Widen before subtracting so even opposite ends of the clock range are safe.
  using WideNanos = std::chrono::duration<__int128_t, std::nano>;
  const WideNanos elapsed =
      WideNanos(now.time_since_epoch()) - bucket.last_refill.time_since_epoch();
  const auto dt = static_cast<__uint128_t>(std::max(elapsed, WideNanos::zero()).count());
  const auto units = bucket.units + dt * rpm_limit_;
  bucket.units = static_cast<std::uint64_t>(std::min<__uint128_t>(capacity_, units));
  bucket.last_refill = now;
  return bucket;
}

AdmissionResult AdmissionController::try_admit(const AdmissionKey& key) {
  if (in_flight_ >= max_in_flight_) {
    return {AdmissionStatus::MaxInFlightExceeded, 1, {}};
  }
  if (max_in_flight_per_key_ != 0) {
    const auto active = active_in_flight_by_key_.find(key);
    if (active != active_in_flight_by_key_.end() && active->second >= max_in_flight_per_key_) {
      return {AdmissionStatus::MaxInFlightExceeded, 1, {}};
    }
  }

  auto* bucket = rpm_limit_ == 0 ? nullptr : &refill(key);
  if (bucket && bucket->units < kTokenScale) {
    const auto missing = kTokenScale - bucket->units;
    const auto per_second = static_cast<__uint128_t>(rpm_limit_) * 1'000'000'000ULL;
    const auto seconds = static_cast<std::uint64_t>((missing + per_second - 1) / per_second);
    return {AdmissionStatus::RpmLimitExceeded, std::max<std::uint64_t>(1, seconds), {}};
  }

  // Complete potentially throwing work before committing the token and slot.
  auto owner = shared_from_this();
  AdmissionKey slot_key;
  if (max_in_flight_per_key_ != 0) {
    slot_key = key;
    ++active_in_flight_by_key_[key];
  }
  if (bucket) {
    bucket->units -= kTokenScale;
  }
  ++in_flight_;
  peak_in_flight_ = std::max(peak_in_flight_, in_flight_);
  return {AdmissionStatus::Admitted, 0, InFlightGuard(owner, std::move(slot_key))};
}

void AdmissionController::release(const AdmissionKey& key) noexcept {
  --in_flight_;
  if (max_in_flight_per_key_ != 0) {
    const auto active = active_in_flight_by_key_.find(key);
    if (--active->second == 0) {
      active_in_flight_by_key_.erase(active);
    }
  }
}

std::size_t AdmissionController::in_flight() const noexcept {
  return in_flight_;
}

std::size_t AdmissionController::peak_in_flight() const noexcept {
  return peak_in_flight_;
}

std::size_t AdmissionController::tracked_api_keys() const noexcept {
  return rpm_buckets_.size();
}

}  // namespace fluxgate
