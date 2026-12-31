#include "fluxgate/lifecycle.hpp"

#include <boost/asio/use_awaitable.hpp>
#include <utility>

namespace fluxgate {

bool ResponseClaim::try_claim() noexcept {
  return !std::exchange(claimed_, true);
}

bool ResponseClaim::claimed() const noexcept {
  return claimed_;
}

PhaseTimer::PhaseTimer(boost::asio::any_io_executor executor) : timer_(std::move(executor)) {}

void PhaseTimer::arm(TimerPhase phase, Clock::duration timeout, Callback on_timeout) {
  arm_until(phase, Clock::now() + timeout, std::move(on_timeout));
}

void PhaseTimer::arm_until(TimerPhase phase, Clock::time_point deadline, Callback on_timeout) {
  const auto generation = ++state_->generation;
  state_->phase = phase;
  timer_.cancel();
  timer_.expires_at(deadline);
  timer_.async_wait([weak = std::weak_ptr(state_), phase, generation,
                     on_timeout = std::move(on_timeout)](boost::system::error_code ec) {
    if (ec) {
      return;
    }
    const auto state = weak.lock();
    if (!state) {
      return;
    }
    if (state->phase != phase || state->generation != generation) {
      ++state->stale_expirations;
      return;
    }
    on_timeout();
  });
}

void PhaseTimer::disarm() noexcept {
  ++state_->generation;
  state_->phase = TimerPhase::None;
  try {
    timer_.cancel();
  } catch (...) {
    // The generation check still retires any outstanding handler.
  }
}

std::uint64_t PhaseTimer::stale_expirations() const noexcept {
  return state_->stale_expirations;
}

AsioEndpointResolver::AsioEndpointResolver(boost::asio::any_io_executor executor)
    : resolver_(std::move(executor)) {}

boost::asio::awaitable<EndpointResolver::Results> AsioEndpointResolver::async_resolve(
    std::string host, std::string service) {
  co_return co_await resolver_.async_resolve(host, service, boost::asio::use_awaitable);
}

void AsioEndpointResolver::cancel() noexcept {
  try {
    resolver_.cancel();
  } catch (...) {
    // Asio may allocate a new cancellation token. Teardown must still progress.
  }
}

}  // namespace fluxgate
