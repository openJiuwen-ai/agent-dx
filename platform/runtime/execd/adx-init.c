// Linux namespace init for split Execd mounts. Only PID 1 changes its backing
// executable. The service always starts from the read-only deployment tree.
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

extern char **environ;

static const int required_seals = F_SEAL_WRITE | F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL;

static void fail(const char *op) {
    perror(op);
    _exit(127);
}

static void detach_init(void) {
    int in = open("/proc/self/exe", O_RDONLY | O_CLOEXEC);
    if (in == -1) fail("open init");
    int fd = syscall(SYS_memfd_create, "adx-init", MFD_ALLOW_SEALING | MFD_CLOEXEC);
    if (fd == -1) fail("memfd_create");
    char buf[16384];
    for (;;) {
        ssize_t n = read(in, buf, sizeof buf);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) fail("read init");
        if (!n) break;
        for (ssize_t off = 0; off < n;) {
            ssize_t w = write(fd, buf + off, n - off);
            if (w < 0 && errno == EINTR) continue;
            if (w <= 0) fail("copy init");
            off += w;
        }
    }
    if (close(in)) fail("close init");
    if (fcntl(fd, F_ADD_SEALS, required_seals)) fail("seal init");
    char *args[] = {"adx-init", "--sealed", NULL};
    syscall(SYS_execveat, fd, "", args, environ, AT_EMPTY_PATH);
    fail("execveat init");
}

int main(int argc, char **argv) {
    if (getpid() != 1) return 127;
    if (argc == 1) detach_init();
    int self = open("/proc/self/exe", O_RDONLY | O_CLOEXEC);
    if (self < 0) fail("reopen init");
    int seals = fcntl(self, F_GET_SEALS);
    if (close(self) || argc != 2 || strcmp(argv[1], "--sealed") ||
        seals < 0 || (seals & required_seals) != required_seals) return 127;

    // Match init.rs. Wait only for the service and its reparented orphans.
    const int forwarded[] = {SIGCHLD, SIGTERM, SIGINT, SIGHUP, SIGQUIT, SIGUSR1,
        SIGUSR2, SIGWINCH, SIGCONT, SIGTSTP, SIGTTIN, SIGTTOU};
    sigset_t mask, old;
    sigemptyset(&mask);
    for (size_t i = 0; i < sizeof forwarded / sizeof forwarded[0]; ++i)
        sigaddset(&mask, forwarded[i]);
    if (sigprocmask(SIG_BLOCK, &mask, &old)) fail("block signals");
    pid_t service = fork();
    if (service < 0) fail("fork");
    if (!service) {
        if (setpgid(0, 0) || sigprocmask(SIG_SETMASK, &old, NULL)) fail("start service");
        execl("/__adx/usr/local/bin/adx-execd", "/__adx/usr/local/bin/adx-execd", (char *)NULL);
        fail("exec adx-execd");
    }
    setpgid(service, service);
    for (;;) {
        int status;
        pid_t pid = waitpid(-1, &status, WNOHANG);
        if (pid < 0 && errno == EINTR) continue;
        if (pid < 0) fail("waitpid");
        if (pid == service) {
            if (WIFEXITED(status)) return WEXITSTATUS(status);
            if (WIFSIGNALED(status)) return 128 + WTERMSIG(status);
        }
        if (pid) continue;
        int sig = sigwaitinfo(&mask, NULL);
        if (sig < 0 && errno == EINTR) continue;
        if (sig < 0) fail("sigwaitinfo");
        if (sig != SIGCHLD) kill(-service, sig);
    }
}
