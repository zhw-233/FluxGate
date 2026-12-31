#include "fluxgate/stats.hpp"

#include <dirent.h>

#include <cerrno>
#include <charconv>
#include <memory>
#include <nlohmann/json.hpp>
#include <string_view>
#include <system_error>
#include <utility>

#include "fluxgate/admission.hpp"

namespace fluxgate {

std::size_t count_open_fds() {
#if defined(__APPLE__)
  constexpr auto path = "/dev/fd";
#elif defined(__linux__)
  constexpr auto path = "/proc/self/fd";
#else
#error "FluxGate FD diagnostics require macOS or Linux"
#endif
  const auto close_directory = [](DIR* dir) { closedir(dir); };
  std::unique_ptr<DIR, decltype(close_directory)> directory(opendir(path), close_directory);
  if (!directory) {
    throw std::system_error(errno, std::generic_category(), "opendir");
  }
  const int listing_fd = dirfd(directory.get());
  if (listing_fd == -1) {
    throw std::system_error(errno, std::generic_category(), "dirfd");
  }

  std::size_t count = 0;
  for (;;) {
    errno = 0;
    const auto* entry = readdir(directory.get());
    if (!entry) {
      if (errno != 0) {
        throw std::system_error(errno, std::generic_category(), "readdir");
      }
      return count;
    }
    const std::string_view name(entry->d_name);
    const auto* end = name.data() + name.size();
    int fd = -1;
    const auto [ptr, ec] = std::from_chars(name.data(), end, fd);
    if (ec == std::errc{} && ptr == end && fd >= 0 && fd != listing_fd) {
      ++count;
    }
  }
}

void GatewayStats::connection_opened() noexcept {
  ++active_connections_;
}

void GatewayStats::connection_closed(std::optional<CloseReason> reason) noexcept {
  --active_connections_;
  if (reason) {
    ++close_reasons_[static_cast<std::size_t>(*reason)];
  }
}

void GatewayStats::record_admission(AdmissionStatus status) noexcept {
  switch (status) {
    case AdmissionStatus::Admitted:
      ++admitted_total_;
      break;
    case AdmissionStatus::MaxInFlightExceeded:
      ++rejected_in_flight_total_;
      break;
    case AdmissionStatus::RpmLimitExceeded:
      ++rejected_rpm_total_;
      break;
  }
}

nlohmann::json GatewayStats::to_json(const AdmissionController& admission) const {
  constexpr std::array names = {"normal_completion",
                                "request_rejected",
                                "rate_limited",
                                "request_read_timeout",
                                "upstream_timeout",
                                "stream_idle_timeout",
                                "downstream_write_timeout",
                                "client_disconnected",
                                "upstream_error",
                                "event_overflow",
                                "downstream_error",
                                "server_stopped",
                                "internal_error"};
  static_assert(names.size() == std::tuple_size_v<decltype(close_reasons_)>);
  nlohmann::json reasons = nlohmann::json::object();
  for (std::size_t i = 0; i < names.size(); ++i) {
    reasons[names[i]] = close_reasons_[i];
  }
  return {{"active_connections", active_connections_},
          {"in_flight", admission.in_flight()},
          {"peak_in_flight", admission.peak_in_flight()},
          {"tracked_api_keys", admission.tracked_api_keys()},
          {"open_fds", count_open_fds()},
          {"admitted_total", admitted_total_},
          {"rejected_in_flight_total", rejected_in_flight_total_},
          {"rejected_rpm_total", rejected_rpm_total_},
          {"close_reasons", std::move(reasons)}};
}

}  // namespace fluxgate
