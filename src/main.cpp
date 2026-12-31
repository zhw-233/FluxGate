#include <boost/asio/io_context.hpp>
#include <boost/asio/signal_set.hpp>
#include <csignal>
#include <iostream>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include "fluxgate/config.hpp"
#include "fluxgate/server.hpp"
#include "fluxgate/version.hpp"

int main(int argc, char* argv[]) {
#ifdef SIGPIPE
  std::signal(SIGPIPE, SIG_IGN);
#endif
  try {
    const std::vector<std::string_view> args(argv + 1, argv + argc);
    auto options = fluxgate::parse_cli(args);
    if (options.action == fluxgate::CliAction::Version) {
      std::cout << "fluxgate " << fluxgate::version() << '\n';
      return 0;
    }
    if (options.action == fluxgate::CliAction::Help) {
      fluxgate::print_usage(std::cout);
      return 0;
    }

    boost::asio::io_context context{1};
    fluxgate::Server server(context, std::move(options.config));
    boost::asio::signal_set signals(context, SIGINT, SIGTERM);
    signals.async_wait([&server](boost::system::error_code ec, int) {
      if (!ec) {
        server.stop();
      }
    });
    server.start();
    context.run();
    return 0;
  } catch (const std::invalid_argument& e) {
    std::cerr << "fluxgate: " << e.what() << '\n';
    return 2;
  } catch (const std::exception& e) {
    std::cerr << "fluxgate: " << e.what() << '\n';
    return 1;
  }
}
