#include "Logger.hpp"
#include <stdarg.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include "3ds.h"

// The Artic server occupies SERVER_PORT (main) through SERVER_PORT+4 (the four
// workers). Sit well clear of that range.
#ifndef LOG_PORT
#define LOG_PORT (SERVER_PORT + 10)
#endif

Logger::Logger() {}

void Logger::Start() {
    LightEvent_Init(&event, ResetType::RESET_ONESHOT);

    s32 prio = 0;
	svcGetThreadPriority(&prio, CUR_THREAD_HANDLE);

    thread = threadCreate(LoggerThread, this, 0x300, prio + 1, -2, false);
}

void Logger::End() {
    run = false;
    LightEvent_Signal(&event);
    threadJoin(thread, U64_MAX);

    // Only safe after the join: these fds belong to the logger thread.
    NetClose();
    if (net_listen_fd >= 0) {
        close(net_listen_fd);
        net_listen_fd = -1;
    }
}

Logger::~Logger() {
    if (run) End();
    threadFree(thread);
}

extern PrintConsole topScreenConsole, bottomScreenConsole;

void Logger::Raw(bool isTopScr, const char* fmt, ...) {
    va_list valist;
    char buffer[256];
    va_start(valist, fmt);
    int ret = vsnprintf(buffer, 255, fmt, valist);
    va_end(valist);
    if (ret >= 0) buffer[ret] = '\0';
    {
        CTRPluginFramework::Lock l(pendingLogsMutex);
        pendingLogs.push(PendingLog{.type = PendingLog::Type::RAW, .isTopScr = isTopScr, .string{buffer}});
    }
    LightEvent_Signal(&event);
}

void Logger::Info(const char* fmt, ...) {
    va_list valist;
    char buffer[256];
    va_start(valist, fmt);
    int ret = vsnprintf(buffer, 255, fmt, valist);
    va_end(valist);
    if (ret >= 0) buffer[ret] = '\0';
    {
        CTRPluginFramework::Lock l(pendingLogsMutex);
        pendingLogs.push(PendingLog{.type = PendingLog::Type::INFO, .isTopScr = true, .string{buffer}});
    }
    LightEvent_Signal(&event);
}

void Logger::Debug(const char* fmt, ...) {
    if (!debug_enable) return;
    va_list valist;
    char buffer[256];
    va_start(valist, fmt);
    int ret = vsnprintf(buffer, 255, fmt, valist);
    va_end(valist);
    if (ret >= 0) buffer[ret] = '\0';
    {
        CTRPluginFramework::Lock l(pendingLogsMutex);
        pendingLogs.push(PendingLog{.type = PendingLog::Type::DEBUG, .isTopScr = true, .string{buffer}});
    }
    LightEvent_Signal(&event);
}

void Logger::Warning(const char* fmt, ...) {
    va_list valist;
    char buffer[256];
    va_start(valist, fmt);
    int ret = vsnprintf(buffer, 255, fmt, valist);
    va_end(valist);
    if (ret >= 0) buffer[ret] = '\0';
    {
        CTRPluginFramework::Lock l(pendingLogsMutex);
        pendingLogs.push(PendingLog{.type = PendingLog::Type::WARNING, .isTopScr = true, .string{buffer}});
    }
    LightEvent_Signal(&event);
}

void Logger::Error(const char* fmt, ...) {
    va_list valist;
    char buffer[256];
    va_start(valist, fmt);
    int ret = vsnprintf(buffer, 255, fmt, valist);
    va_end(valist);
    if (ret >= 0) buffer[ret] = '\0';
    {
        CTRPluginFramework::Lock l(pendingLogsMutex);
        pendingLogs.push(PendingLog{.type = PendingLog::Type::ERROR, .isTopScr = true, .string{buffer}});
    }
    LightEvent_Signal(&event);
}

void Logger::Traffic(const char* fmt, ...) {
    va_list valist;
    char buffer[256];
    va_start(valist, fmt);
    int ret = vsnprintf(buffer, 255, fmt, valist);
    va_end(valist);
    if (ret >= 0) buffer[ret] = '\0';
    {
        CTRPluginFramework::Lock l(pendingLogsMutex);
        pendingLogs.push(PendingLog{.type = PendingLog::Type::TRAFFIC, .isTopScr = false, .string{buffer}});
    }
    LightEvent_Signal(&event);
}

static bool logSetNonBlock(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return false;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK) >= 0;
}

// Bind lazily and accept without ever blocking. Called from the logger thread
// only. Until socInit() has run, socket() simply fails and we retry next time.
void Logger::NetPoll() {
    if (!net_enable) return;

    if (net_listen_fd < 0) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) return;
        if (!logSetNonBlock(fd)) { close(fd); return; }

        struct sockaddr_in addr = {0};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(LOG_PORT);
        if (bind(fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) { close(fd); return; }
        if (listen(fd, 1) < 0) { close(fd); return; }
        net_listen_fd = fd;
    }

    if (net_client_fd < 0) {
        // Unlike the Artic workers, which accept exactly once, this keeps
        // accepting so a client can disconnect and reattach freely.
        int fd = accept(net_listen_fd, NULL, NULL);
        if (fd < 0) return;                 // EWOULDBLOCK: nobody attached
        if (!logSetNonBlock(fd)) { close(fd); return; }
        net_client_fd = fd;
        net_dropped = 0;
    }
}

void Logger::NetClose() {
    if (net_client_fd >= 0) {
        close(net_client_fd);
        net_client_fd = -1;
    }
}

void Logger::NetEmit(const char* prefix, const char* line) {
    if (net_client_fd < 0) return;

    char buf[320];
    int n = snprintf(buf, sizeof(buf), "%s%s\n", prefix, line);
    if (n <= 0) return;
    if (n > (int)sizeof(buf) - 1) n = (int)sizeof(buf) - 1;

    int off = 0;
    while (off < n) {
        int w = send(net_client_fd, buf + off, n - off, 0);
        if (w > 0) { off += w; continue; }
        if (w < 0 && (errno == EWOULDBLOCK || errno == EAGAIN)) {
            // Reader is not keeping up. Drop the line. Blocking here would
            // stall the logger thread and, through it, the whole plugin.
            net_dropped++;
            return;
        }
        NetClose();                          // peer went away
        return;
    }
}

void Logger::Handler() {
    bool currentIsTop = true;
    int back;
    while (true) {
        // Timed rather than indefinite: NetPoll() has to run to accept a
        // client, and a plain Wait() would only wake on log traffic, so
        // attaching to an idle plugin would hang until something was logged.
        LightEvent_WaitTimeout(&event, 250000000LL); // 250 ms
        if (!run) {
            break;
        }
        NetPoll();
        while (run) {
            PendingLog log;
            {
                CTRPluginFramework::Lock l(pendingLogsMutex);
                if (!pendingLogs.size())
                    break;
                log = pendingLogs.front();
                pendingLogs.pop();
            }
            if (log.isTopScr && !currentIsTop) {
                currentIsTop = true;
                consoleSelect(&topScreenConsole);
            }
            if (!log.isTopScr && currentIsTop) {
                currentIsTop = false;
                consoleSelect(&bottomScreenConsole);
            }
            switch (log.type)
            {
            case PendingLog::Type::RAW:
                back = bottomScreenConsole.cursorY;
                bottomScreenConsole.cursorY = 0;
                printf("%s\n", log.string.c_str());
                bottomScreenConsole.cursorY = back;
                NetEmit("[R] ", log.string.c_str());
                break;
            case PendingLog::Type::DEBUG:
                printf("[D] %s\n", log.string.c_str());
                NetEmit("[D] ", log.string.c_str());
                break;
            case PendingLog::Type::INFO:
                printf("[I] %s\n", log.string.c_str());
                NetEmit("[I] ", log.string.c_str());
                break;
            case PendingLog::Type::WARNING:
                topScreenConsole.fg = 19;
                printf("[W] %s\n", log.string.c_str());
                topScreenConsole.fg = 0;
                NetEmit("[W] ", log.string.c_str());
                break;
            case PendingLog::Type::ERROR:
                topScreenConsole.fg = 17;
                printf("[E] %s\n", log.string.c_str());
                topScreenConsole.fg = 0;
                NetEmit("[E] ", log.string.c_str());
                break;
            case PendingLog::Type::TRAFFIC:
                back = bottomScreenConsole.cursorY;
                bottomScreenConsole.cursorY = 25;
                printf(log.string.c_str());
                bottomScreenConsole.cursorY = back;
                NetEmit("[T] ", log.string.c_str());
                break;
            default:
                break;
            }
        }
    }
}

void Logger::LoggerThread(void* arg) {
    Logger* l = (Logger*)arg;
    l->Handler();
}