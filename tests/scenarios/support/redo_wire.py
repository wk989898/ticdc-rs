"""Independently read v2 TiCDC redo frames and their MessagePack records."""

from contextlib import ExitStack
from pathlib import Path
import struct


class Float32(float):
    """Distinguish MessagePack single precision from double precision."""


class MessagePack:
    def __init__(self, data):
        self.data = memoryview(data)
        self.offset = 0

    def take(self, amount):
        end = self.offset + amount
        if end > len(self.data):
            raise ValueError("truncated MessagePack value")
        value = self.data[self.offset:end]
        self.offset = end
        return value

    def number(self, size, signed=False):
        return int.from_bytes(self.take(size), "big", signed=signed)

    def value(self, depth=0):
        if depth > 128:
            raise ValueError("MessagePack nesting limit exceeded")
        tag = self.number(1)
        if tag < 128:
            return tag
        if tag >= 224:
            return tag - 256
        if tag == 192:
            return None
        if tag in (194, 195):
            return tag == 195
        if tag in (202, 203):
            if tag == 202:
                return Float32(struct.unpack(">f", self.take(4))[0])
            return struct.unpack(">d", self.take(8))[0]
        if 204 <= tag <= 211:
            return self.number(1 << ((tag - 204) % 4), signed=tag >= 208)
        if 160 <= tag <= 191:
            return bytes(self.take(tag & 31)).decode("utf-8", "surrogateescape")
        if tag in (196, 197, 198, 217, 218, 219):
            base = 196 if tag < 200 else 217
            value = bytes(self.take(self.number(1 << (tag - base))))
            return value if tag < 200 else value.decode("utf-8", "surrogateescape")
        if 128 <= tag <= 143 or tag in (222, 223):
            length = tag & 15 if tag <= 143 else self.number(2 if tag == 222 else 4)
            return {self.value(depth + 1): self.value(depth + 1) for _ in range(length)}
        if 144 <= tag <= 159 or tag in (220, 221):
            length = tag & 15 if tag <= 159 else self.number(2 if tag == 220 else 4)
            return [self.value(depth + 1) for _ in range(length)]
        raise ValueError(f"unsupported MessagePack tag {tag:#x}")


def frames(raw, copy=None):
    while header := raw.read(8):
        if len(header) != 8:
            raise ValueError("truncated redo frame header")
        word = int.from_bytes(header, "little")
        size, padding = word & 0x00ff_ffff_ffff_ffff, (word >> 56) & 7
        if not 4 < size <= 64 << 20:
            raise ValueError(f"invalid redo frame size {size}")
        data, pad = raw.read(size), raw.read(padding)
        if len(data) != size or len(pad) != padding or not data.startswith(b"\xff\xff\x00\x02"):
            raise ValueError("invalid redo v2 frame")
        msg = MessagePack(memoryview(data)[4:])
        record = msg.value()
        if msg.offset != len(msg.data) or not isinstance(record, dict) or not (record.get("row") or record.get("ddl")):
            raise ValueError("invalid redo v2 record")
        if copy is not None:
            copy.write(header)
            copy.write(data)
            copy.write(pad)
        yield record


def segment(path, output=None):
    with ExitStack() as stack:
        source = stack.enter_context(Path(path).open("rb"))
        if source.peek(4)[:4] == b"\x04\x22\x4d\x18":
            import lz4.frame

            source = stack.enter_context(lz4.frame.open(source))
        dest = stack.enter_context(Path(output).open("wb")) if output else None
        yield from frames(source, dest)
