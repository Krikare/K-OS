#include <csignal>
#include <iostream>
#include <unistd.h>

// Second KOS milestone: stay running, write a log line, then stop cleanly.
// This program does not open a network connection.

namespace {

// sig_atomic_t is safe to change from a signal handler.
// 1 means keep running. 0 means stop.
volatile std::sig_atomic_t running = 1;

void handle_stop(int) {
    running = 0;
}

}  // namespace

int main() {
    // Ctrl+C sends SIGINT. `kill` sends SIGTERM by default.
    std::signal(SIGINT, handle_stop);
    std::signal(SIGTERM, handle_stop);

    std::cout << "KOS node started.\n";
    std::cout << "Platform: Ubuntu Linux\n";
    std::cout << "Milestone: long-running process.\n";
    std::cout << "Log: node is running. Press Ctrl+C or send SIGTERM to stop.\n";
    std::cout.flush();

    while (running) {
        // Sleep until a signal arrives. Then check `running`.
        pause();
    }

    std::cout << "Log: shutdown complete.\n";
    return 0;
}
