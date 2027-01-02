#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <nlohmann/json_fwd.hpp>
#include <optional>

namespace fluxgate {

class AdmissionController;
enum class AdmissionStatus;

enum class CloseReason {
  NormalCompletion,
  RequestRejected,
  RateLimited,
  RequestReadTimeout,
  UpstreamTimeout,
  StreamIdleTimeout,
  DownstreamWriteTimeout,
  ClientDisconnected,
  UpstreamError,
  EventOverflow,
  DownstreamError,
  ServerStopped,
  RedactionError,
  InternalError
};

[[nodiscard]] std::size_t count_open_fds();

class GatewayStats {
 public:
  void connection_opened() noexcept;
  // Pass nullopt only for a successful admin response.
  void connection_closed(std::optional<CloseReason> reason) noexcept;
  void record_admission(AdmissionStatus status) noexcept;
  [[nodiscard]] nlohmann::json to_json(const AdmissionController& admission) const;

 private:
  std::size_t active_connections_ = 0;
  std::uint64_t admitted_total_ = 0;
  std::uint64_t rejected_in_flight_total_ = 0;
  std::uint64_t rejected_rpm_total_ = 0;
  std::array<std::uint64_t, static_cast<std::size_t>(CloseReason::InternalError) + 1>
      close_reasons_{};
};

}  // namespace fluxgate
