// macOS host, no privileges. cc -O2 -std=c11 host_sample.c -o /tmp/maia-host
// /tmp/maia-host <Virtualization.VirtualMachine PID> 500 30000 >host.csv
// The last two arguments are period (us) and duration (ms, 0 until INT/TERM).
//
// mono_ns uses CLOCK_MONOTONIC. For Python clock probes use
// time.clock_gettime_ns(time.CLOCK_MONOTONIC), since time.monotonic_ns()
// on macOS may use a different time base. span_ns brackets the sequential
// task/thread reads. skipped counts missed periods since the preceding row.
//
// TH_STATE_RUNNING (1) includes runnable threads. Waiting (3) and
// uninterruptible (4) are instantaneous states. Calibration on Apple silicon:
// a busy pthread ran 3 x 100 ms with 100 ms sleeps, consuming >=99.98 ms of
// thread CPU per burst. At 500 us, all 200 samples per burst saw state 1,
// yet 148/180/169 of 199 adjacent pairs had zero charged CPU. The largest
// charge was 10.405 ms. Use cumulative CPU/runnable deltas over long windows.
// Short gaps or runnable minus CPU cannot establish preemption.
//
// task_* includes non-vCPU threads. task_pcpu_ns is ri_{user,system}_ptime,
// task_wakeups is ri_interrupt_wkups. pti_* (32-bit) and ri_* belong to the
// process. ri_phys_footprint is current bytes. Faults, pageins and disk I/O
// bytes are cumulative. host_* CPU ticks and VM counters are host-wide totals
// queried every ~100 ms. At 10 ms polling, host_faults still showed gaps
// over 960 ms between updates. Use host totals as background indicators over
// the whole run, never to attribute an individual guest fault.
#include <err.h>
#include <errno.h>
#include <inttypes.h>
#include <libproc.h>
#include <limits.h>
#include <mach/mach.h>
#include <mach/mach_time.h>
#include <signal.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

enum { MAX_CPUS = 128 };
static const char prefix[] = "com.apple.virtualization.thread.cpu-";
static mach_timebase_info_data_t base;
static volatile sig_atomic_t stop;

static void finish(int sig) {
    (void)sig;
    stop = 1;
}

static uint64_t number(const char *arg, unsigned low, unsigned high) {
    char *end;
    errno = 0;
    unsigned long n = strtoul(arg, &end, 10);
    if (errno || *arg < '0' || *arg > '9' || *end || n < low || n > high)
        errx(1, "expected integer in [%u,%u], got %s", low, high, arg);
    return n;
}

static uint64_t ns(uint64_t ticks) {
    return (__uint128_t)ticks * base.numer / base.denom;
}

// PROC_PIDLISTTHREADS yields pthread handles, not Mach thread IDs. Discover
// once and verify the name on every read to catch exit or handle reuse.
static int discover(int pid, uint64_t *cpus) {
    uint64_t handles[1024];
    int bytes = proc_pidinfo(pid, PROC_PIDLISTTHREADS, 0, handles, sizeof handles);
    if (bytes <= 0)
        err(1, "list threads of PID %d", pid);
    if (bytes >= (int)sizeof handles || bytes % sizeof handles[0])
        errx(1, "incomplete thread list");
    int count = 0;
    for (size_t i = 0; i < bytes / sizeof handles[0]; i++) {
        struct proc_threadinfo thread;
        if (!handles[i] || proc_pidinfo(pid, PROC_PIDTHREADINFO, handles[i],
                                       &thread, sizeof thread) != sizeof thread)
            continue; // e.g. transient workqueue thread
        if (strncmp(thread.pth_name, prefix, sizeof prefix - 1))
            continue;
        unsigned cpu = number(thread.pth_name + sizeof prefix - 1, 0, MAX_CPUS - 1);
        if (cpus[cpu])
            errx(1, "duplicate vCPU %u", cpu);
        cpus[cpu] = handles[i];
        count++;
    }
    if (!count)
        errx(1, "no readable Apple virtualization vCPU threads in PID %d", pid);
    for (int i = 0; i < count; i++)
        if (!cpus[i])
            errx(1, "missing vCPU %d", i);
    return count;
}

int main(int argc, char **argv) {
    if (argc != 4)
        errx(1, "usage: %s PID period_us duration_ms", argv[0]);
    int pid = number(argv[1], 1, INT_MAX);
    uint64_t period = number(argv[2], 100, 1000000) * 1000;
    uint64_t duration = number(argv[3], 0, UINT_MAX) * 1000000;
    if (mach_timebase_info(&base) != KERN_SUCCESS)
        errx(1, "mach_timebase_info failed");
    uint64_t step = period * base.denom / base.numer;
    uint64_t cpus[MAX_CPUS] = {0};
    int count = discover(pid, cpus);
    char names[MAX_CPUS][MAXTHREADNAMESIZE];
    signal(SIGINT, finish);
    signal(SIGTERM, finish);
    printf("mono_ns,real_ns,span_ns,skipped,task_cpu_ns,task_runnable_ns,"
           "task_pcpu_ns,task_csw,task_running,task_wakeups,load1,"
           "host_user,host_system,host_idle,host_nice");
    for (int i = 0; i < count; i++) {
        snprintf(names[i], sizeof names[i], "%s%d", prefix, i);
        printf(",cpu%d_state,cpu%d_ns", i, i);
    }
    puts(",pti_faults,pti_pageins,ri_phys_footprint,ri_diskio_bytesread,"
         "ri_diskio_byteswritten,ri_pageins,host_compressions,host_decompressions,"
         "host_swapins,host_swapouts,host_pageins,host_faults");
    fflush(stdout);

    mach_port_t host = mach_host_self();
    host_cpu_load_info_data_t load;
    vm_statistics64_data_t memory;
    double load1;
    uint64_t next_load = 0;
    uint64_t process_start = 0;
    uint64_t start = mach_absolute_time(), deadline = start;
    while (!stop) {
        uint64_t now = mach_absolute_time();
        if (duration && ns(now - start) >= duration)
            break;
        if (now < deadline) {
            mach_wait_until(deadline);
            continue;
        }
        // Skip missed deadlines instead of replaying a burst of samples.
        uint64_t skipped = (now - deadline) / step;
        deadline += (skipped + 1) * step;
        uint64_t begin = clock_gettime_nsec_np(CLOCK_MONOTONIC);
        struct proc_taskinfo task;
        struct rusage_info_v6 usage;
        if (proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &task, sizeof task) != sizeof task)
            err(1, "task info for PID %d", pid);
        if (proc_pid_rusage(pid, RUSAGE_INFO_V6, (rusage_info_t *)&usage))
            err(1, "rusage for PID %d", pid);
        if (process_start && process_start != usage.ri_proc_start_abstime)
            errx(1, "PID %d reused", pid);
        process_start = usage.ri_proc_start_abstime;
        uint64_t before = clock_gettime_nsec_np(CLOCK_MONOTONIC);
        uint64_t real = clock_gettime_nsec_np(CLOCK_REALTIME);
        uint64_t mono = before + (clock_gettime_nsec_np(CLOCK_MONOTONIC) - before) / 2;
        struct proc_threadinfo threads[MAX_CPUS];
        for (int i = 0; i < count; i++) {
            if (proc_pidinfo(pid, PROC_PIDTHREADINFO, cpus[i], &threads[i],
                             sizeof threads[i]) != sizeof threads[i])
                err(1, "vCPU %d in PID %d", i, pid);
            if (strncmp(threads[i].pth_name, names[i], sizeof names[i]))
                errx(1, "vCPU %d thread replaced", i);
        }
        uint64_t span = clock_gettime_nsec_np(CLOCK_MONOTONIC) - begin;
        if (mono >= next_load) {
            mach_msg_type_number_t n = HOST_CPU_LOAD_INFO_COUNT;
            if (host_statistics(host, HOST_CPU_LOAD_INFO, (host_info_t)&load, &n)
                    != KERN_SUCCESS || getloadavg(&load1, 1) != 1)
                errx(1, "host load unavailable");
            n = HOST_VM_INFO64_COUNT;
            if (host_statistics64(host, HOST_VM_INFO64, (host_info64_t)&memory, &n)
                    != KERN_SUCCESS || n < HOST_VM_INFO64_REV1_COUNT)
                errx(1, "host memory statistics unavailable");
            next_load = mono + 100000000;
        }
        printf("%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64
               ",%" PRIu64 ",%" PRIu64 ",%u,%d,%" PRIu64 ",%.3f,%u,%u,%u,%u",
               mono, real, span, skipped, ns(usage.ri_user_time + usage.ri_system_time),
               ns(usage.ri_runnable_time), ns(usage.ri_user_ptime + usage.ri_system_ptime),
               (unsigned)task.pti_csw, task.pti_numrunning, usage.ri_interrupt_wkups,
               load1, load.cpu_ticks[CPU_STATE_USER], load.cpu_ticks[CPU_STATE_SYSTEM],
               load.cpu_ticks[CPU_STATE_IDLE], load.cpu_ticks[CPU_STATE_NICE]);
        for (int i = 0; i < count; i++)
            // libproc already reports these in ns (rounded to microseconds).
            printf(",%d,%" PRIu64, threads[i].pth_run_state,
                   threads[i].pth_user_time + threads[i].pth_system_time);
        printf(",%u,%u,%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64
               ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64
               ",%" PRIu64 "\n", (unsigned)task.pti_faults, (unsigned)task.pti_pageins,
               usage.ri_phys_footprint, usage.ri_diskio_bytesread, usage.ri_diskio_byteswritten,
               usage.ri_pageins, memory.compressions, memory.decompressions,
               memory.swapins, memory.swapouts, memory.pageins, memory.faults);
    }
    mach_port_deallocate(mach_task_self(), host);
    if (fflush(stdout) || ferror(stdout))
        errx(1, "failed to write host samples");
    return 0;
}
