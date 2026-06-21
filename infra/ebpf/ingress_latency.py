#!/usr/bin/env python3
"""
eBPF-based Performance Profiler for Ravion V2.
Traces packet arrival time at the kernel IP stack and measures queueing delay
until the gateway processes read the data from userspace sockets.

Requires root privileges and BCC (BPF Compiler Collection):
  sudo apt-get install python3-bpfcc bpfcc-tools
  sudo ./ingress_latency.py
"""

import sys
import os
import time

try:
    from bcc import BPF
except ImportError:
    print("Error: BCC (python3-bpfcc) is not installed on the system.")
    print("Please install via: sudo apt-get install python3-bpfcc")
    sys.exit(1)

# Ensure running as root
if os.getuid() != 0:
    print("Error: This script must be run as root to load eBPF programs.")
    sys.exit(1)

# eBPF C program
bpf_program = """
#include <uapi/linux/ptrace.h>
#include <net/sock.h>
#include <bcc/proto.h>

// Hash map to store packet arrival timestamps keyed by socket pointer
BPF_HASH(skb_timestamps, struct sock *, u64);

// Tracepoint triggered when a packet enters the IP layer
int trace_tcp_v4_rcv(struct pt_regs *ctx, struct sk_buff *skb) {
    u64 ts = bpf_ktime_get_ns();
    struct sock *sk = NULL;

    // Get the destination socket for the incoming SKB
    bpf_probe_read_kernel(&sk, sizeof(sk), &skb->sk);
    if (sk) {
        skb_timestamps.update(&sk, &ts);
    }
    return 0;
}

// Struct to pass events to userspace
struct data_t {
    u32 pid;
    char comm[16];
    u64 latency_ns;
    u32 size;
};

BPF_PERF_OUTPUT(events);

// Tracepoint triggered when a process reads from a socket
int kprobe__sock_recvmsg(struct pt_regs *ctx, struct socket *sock, struct msghdr *msg, size_t size, int flags) {
    u32 pid = bpf_get_current_pid_tgid() >> 32;
    char comm[16];
    bpf_get_current_comm(&comm, sizeof(comm));

    // Filter by process name prefix ("flattrade" or "execution")
    if (comm[0] == 'f' && comm[1] == 'l' && comm[2] == 'a' ||
        comm[0] == 'e' && comm[1] == 'x' && comm[2] == 'e') {
        
        struct sock *sk = NULL;
        bpf_probe_read_kernel(&sk, sizeof(sk), &sock->sk);
        
        if (sk) {
            u64 *arrival_ts = skb_timestamps.lookup(&sk);
            if (arrival_ts) {
                u64 now = bpf_ktime_get_ns();
                u64 delta = now - *arrival_ts;
                
                struct data_t data = {};
                data.pid = pid;
                __builtin_memcpy(data.comm, comm, sizeof(data.comm));
                data.latency_ns = delta;
                data.size = size;
                
                events.perf_submit(ctx, &data, sizeof(data));
                skb_timestamps.delete(&sk);
            }
        }
    }
    return 0;
}
"""

print("Compiling eBPF program...")
b = BPF(text=bpf_program)

# Attach tracepoints and kprobes
# We hook tcp_v4_rcv to capture IP packet queuing, and sock_recvmsg for userspace read
print("Attaching BPF probes...")
b.attach_kprobe(event="tcp_v4_rcv", fn_name="trace_tcp_v4_rcv")

print("\n%-10s %-8s %-16s %-12s %-10s" % ("TIME", "PID", "COMM", "LATENCY (us)", "READ_SIZE"))

def print_event(cpu, data, size):
    event = b["events"].event(data)
    latency_us = event.latency_ns / 1000.0
    print("%-10s %-8d %-16s %-12.2f %-10d" % (
        time.strftime("%H:%M:%S"),
        event.pid,
        event.comm.decode('utf-8', 'replace'),
        latency_us,
        event.size
    ))

b["events"].open_perf_buffer(print_event)

try:
    while True:
        b.perf_buffer_poll()
except KeyboardInterrupt:
    print("\nDetaching BPF probes and exiting.")
    sys.exit(0)
