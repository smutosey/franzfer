"""Linux-only change hints for the high-file-count benchmark."""
import ctypes
import os
import struct
from contextlib import contextmanager


@contextmanager
def watch(observer, enabled):
    if not enabled:
        yield observer.scan
        return
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_CLOEXEC | os.O_NONBLOCK)
    if fd < 0:
        raise OSError(ctypes.get_errno(), "inotify_init1")
    try:
        roles = {}
        # MODIFY, CLOSE_WRITE, MOVED_TO, CREATE. Removal from this private
        # output during the trial, lost events or detached watches fail it.
        delivery = 0x02 | 0x08 | 0x80 | 0x100
        removed = 0x40 | 0x200 | 0x400 | 0x800
        for role, directory in observer.outputs.items():
            wd = libc.inotify_add_watch(fd, os.fsencode(directory), delivery | removed)
            if wd < 0:
                raise OSError(ctypes.get_errno(), "inotify_add_watch")
            if wd in roles:
                raise ValueError("shared output directory")
            roles[wd] = role
        header = struct.Struct("iIII")

        def scan():
            changed = {}
            while True:
                try:
                    data = os.read(fd, 256 * 1024)
                except BlockingIOError:
                    break
                offset = 0
                while offset < len(data):
                    wd, mask, _, size = header.unpack_from(data, offset)
                    offset += header.size
                    name = os.fsdecode(data[offset:offset+size].split(b"\0", 1)[0])
                    offset += size
                    if mask & (0x4000 | 0x8000 | 0x2000) or wd not in roles:
                        raise RuntimeError("unreliable output watch")
                    if name.startswith("."):
                        continue
                    if mask & removed:
                        raise RuntimeError("unexpected removal in output")
                    changed.setdefault(roles[wd], set()).add(name)
            observer.scan(changed)

        observer.scan()
        yield scan
        scan()
        observer.scan()
    finally:
        os.close(fd)
