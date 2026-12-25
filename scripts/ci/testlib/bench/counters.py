import ctypes
import os
import platform
import struct
import time

SYSCALL = {"x86_64": 298, "aarch64": 241}
TYPE_HARDWARE = 0
EVENTS = {"instructions": 1, "cycles": 0}
FORMAT_ENABLED_RUNNING = 1 | 2
FLAG_CLOEXEC = 8
IOC_ENABLE = 0x2400
IOC_DISABLE = 0x2401
IOC_RESET = 0x2403
DISABLED, INHERIT, EXCLUDE_KERNEL, EXCLUDE_HV = 1 << 0, 1 << 1, 1 << 5, 1 << 6


class _Attr(ctypes.Structure):
    _fields_ = [
        ("type", ctypes.c_uint32), ("size", ctypes.c_uint32), ("config", ctypes.c_uint64),
        ("sample_period", ctypes.c_uint64), ("sample_type", ctypes.c_uint64),
        ("read_format", ctypes.c_uint64), ("flags", ctypes.c_uint64),
        ("wakeup_events", ctypes.c_uint32), ("bp_type", ctypes.c_uint32),
        ("config1", ctypes.c_uint64), ("config2", ctypes.c_uint64),
        ("branch_sample_type", ctypes.c_uint64), ("sample_regs_user", ctypes.c_uint64),
        ("sample_stack_user", ctypes.c_uint32), ("clockid", ctypes.c_int32),
        ("sample_regs_intr", ctypes.c_uint64), ("aux_watermark", ctypes.c_uint32),
        ("sample_max_stack", ctypes.c_uint16), ("reserved", ctypes.c_uint16),
    ]


_libc = None


def _lib():
    global _libc
    if _libc is None:
        _libc = ctypes.CDLL(None, use_errno=True)
        _libc.syscall.restype = ctypes.c_long
    return _libc


def cpu_time(pid):
    if not pid:
        return None
    try:
        return time.clock_gettime_ns(((~pid) << 3) | 2)
    except OSError:
        return None


def _open(tid, config):
    attr = _Attr(type=TYPE_HARDWARE, size=ctypes.sizeof(_Attr), config=config,
                 read_format=FORMAT_ENABLED_RUNNING,
                 flags=DISABLED | INHERIT | EXCLUDE_KERNEL | EXCLUDE_HV)
    fd = _lib().syscall(ctypes.c_long(SYSCALL[platform.machine()]), ctypes.byref(attr), ctypes.c_long(tid),
                        ctypes.c_long(-1), ctypes.c_long(-1), ctypes.c_ulong(FLAG_CLOEXEC))
    if fd < 0:
        raise OSError(ctypes.get_errno(), os.strerror(ctypes.get_errno()))
    return fd


class Counters:
    def __init__(self, pid):
        if platform.machine() not in SYSCALL:
            raise OSError(f"no perf_event_open on {platform.machine()}")
        self.pid = pid
        self.fds = {}
        self.refresh()
        if not self.fds:
            raise OSError(f"no thread of {pid} could be counted")

    def refresh(self):
        try:
            tids = {int(t) for t in os.listdir(f"/proc/{self.pid}/task")}
        except OSError:
            return
        for tid in tids - self.fds.keys():
            try:
                self.fds[tid] = {name: _open(tid, config) for name, config in EVENTS.items()}
            except OSError:
                if not self.fds:
                    raise
        for tid in self.fds.keys() - tids:
            for fd in self.fds.pop(tid).values():
                os.close(fd)

    def _ioctl(self, request):
        for fds in self.fds.values():
            for fd in fds.values():
                _lib().ioctl(ctypes.c_int(fd), ctypes.c_ulong(request), ctypes.c_int(0))

    def start(self):
        self._ioctl(IOC_RESET)
        self._ioctl(IOC_ENABLE)

    def stop(self):
        self._ioctl(IOC_DISABLE)
        totals = dict.fromkeys(EVENTS, 0.0)
        for fds in self.fds.values():
            for name, fd in fds.items():
                try:
                    value, enabled, running = struct.unpack("QQQ", os.read(fd, 24))
                except OSError:
                    continue
                totals[name] += value * (enabled / running) if running else 0.0
        return totals

    def close(self):
        for fds in self.fds.values():
            for fd in fds.values():
                os.close(fd)
        self.fds = {}


def open_counters(pid):
    try:
        return Counters(pid), ""
    except OSError as e:
        return None, f"no hardware counters: {e}"
