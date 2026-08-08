#pragma once
#include "3ds.h"
#include "string"
#include "queue"
#include "CTRPluginFramework/System/Mutex.hpp"
#include "CTRPluginFramework/System/Lock.hpp"

class Logger {
public:
    Logger();
    void Start();
    void End();
    ~Logger();
    void Raw(bool isTopScr, const char* fmt, ...);
    void Info(const char* fmt, ...);
    void Debug(const char* fmt, ...);
    void Warning(const char* fmt, ...);
    void Error(const char* fmt, ...);
    void Traffic(const char* fmt, ...);

    void Wait();

    bool debug_enable = false;

    // Mirror every log line to a TCP client so traces can be read from a PC
    // instead of squinting at the top screen. Off until the socket is opened,
    // which happens lazily inside the logger thread because socInit() runs
    // after Logger::Start().
    //
    // Everything here is non-blocking by construction. This runs on the logger
    // thread inside the game's process; if it ever blocks, the plugin stalls.
    // A slow or vanished reader drops lines, it never applies backpressure.
    bool net_enable = true;
private:
    struct PendingLog {
        enum class Type : u8 {
            RAW,
            DEBUG,
            INFO,
            WARNING,
            ERROR,
            TRAFFIC,
        };
        Type type;
        bool isTopScr = true;
        std::string string;
    };
    static void LoggerThread(void* arg);
    void Handler();

    void NetPoll();                                 // lazily bind, then accept
    void NetEmit(const char* prefix, const char* line);
    void NetClose();

    Thread thread;
    LightEvent event;

    std::queue<PendingLog> pendingLogs;
    CTRPluginFramework::Mutex pendingLogsMutex;

    int net_listen_fd = -1;
    int net_client_fd = -1;
    u32 net_dropped = 0;

    bool run = true;
};