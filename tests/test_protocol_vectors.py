"""Независимая проверка кадров протокола по эталонным векторам ``vectors/frames.json``.

Файл строит C++ кодек (``p2pcore_gen_vectors``), а здесь те же байты разбираются
в Python через ``struct``. Если одна из сторон изменит формат кадра, упадёт этот тест
или C++-тест ``test_vectors.cpp``. Подробности: docs/PROTOCOL.md, раздел 6.
"""

import json
import struct
from pathlib import Path

import pytest

VECTORS = json.loads((Path(__file__).parent / "vectors" / "frames.json").read_text("utf-8"))

HEADER = struct.Struct(">IBBH16sIIII")
HEADER_SIZE = 40
MAGIC = 0x50325046  # "P2PF"
VERSION = 1
MAX_PAYLOAD = 16 * 1024 * 1024
KNOWN_TYPES = {0x01, 0x02, 0x03, 0x0F, 0x10, 0x20, 0x21, 0x30, 0x31, 0x32, 0x33}
MAX_NAME_BYTES = 255
HELLO_FIXED = 22  # peer_id(16) + listen_port(2) + caps(4)


def crc32c(data: bytes) -> int:
    """CRC32C (Castagnoli): отражённый полином 0x82F63B78, начало и конец 0xFFFFFFFF."""
    crc = 0xFFFFFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82F63B78 if crc & 1 else 0)
    return crc ^ 0xFFFFFFFF


def pack_header(h: dict) -> bytes:
    return HEADER.pack(
        MAGIC, h["version"], h["type"], h["flags"], bytes.fromhex(h["file_id"]),
        h["chunk_index"], h["payload_len"], h["payload_crc32c"], h["seq"],
    )


def check_header(raw: bytes) -> str:
    """Порядок проверок как в ядре: magic, версия, длина, тип."""
    magic, version, msg_type, _flags, _fid, _idx, payload_len, _crc, _seq = HEADER.unpack(raw)
    if magic != MAGIC:
        return "BAD_MAGIC"
    if version != VERSION:
        return "BAD_VERSION"
    if payload_len > MAX_PAYLOAD:
        return "PAYLOAD_TOO_LARGE"
    if msg_type not in KNOWN_TYPES:
        return "UNKNOWN_TYPE"
    return "OK"


def encode_payload(type_name: str, fields: dict) -> bytes:
    if type_name == "HELLO":
        return (
            bytes.fromhex(fields["peer_id"])
            + struct.pack(">HI", fields["listen_port"], fields["caps"])
            + fields["name"].encode("utf-8")
        )
    if type_name in ("PING", "PONG"):
        return struct.pack(">Q", fields["timestamp_ns"])
    if type_name in ("BYE", "REJECT"):
        return struct.pack(">H", fields["reason"])
    if type_name == "CONTROL":
        return fields["text"].encode("utf-8")
    if type_name == "BITFIELD":
        data = bytearray((fields["bit_count"] + 7) // 8)
        for bit in fields["set_bits"]:
            data[bit // 8] |= 0x80 >> (bit % 8)
        return bytes(data)
    raise AssertionError(f"no payload expected for {type_name}")


def payload_is_valid(type_name: str, payload: bytes) -> bool:
    if type_name == "HELLO":
        return HELLO_FIXED <= len(payload) <= HELLO_FIXED + MAX_NAME_BYTES
    if type_name in ("PING", "PONG"):
        return len(payload) == 8
    if type_name in ("BYE", "REJECT"):
        return len(payload) == 2
    return True


FRAMES = VECTORS["frames"]


def test_crc32c_reference_value():
    assert crc32c(b"123456789") == 0xE3069283
    assert crc32c(b"") == 0


def test_vector_file_metadata():
    assert VECTORS["protocol_version"] == VERSION
    assert VECTORS["header_struct"] == ">IBBH16sIIII"
    assert HEADER.size == HEADER_SIZE


def test_every_message_type_has_a_vector():
    assert {f["header"]["type"] for f in FRAMES} == KNOWN_TYPES


@pytest.mark.parametrize("frame", FRAMES, ids=[f["name"] for f in FRAMES])
def test_frame_is_parsed_and_rebuilt_identically(frame):
    raw = bytes.fromhex(frame["frame_hex"])
    header, payload = raw[:HEADER_SIZE], raw[HEADER_SIZE:]
    expected = frame["header"]

    magic, version, msg_type, flags, file_id, chunk_index, payload_len, crc, seq = HEADER.unpack(
        header
    )
    assert magic == MAGIC
    assert (version, msg_type, flags) == (expected["version"], expected["type"], expected["flags"])
    assert file_id.hex() == expected["file_id"]
    assert chunk_index == expected["chunk_index"]
    assert (payload_len, crc, seq) == (
        expected["payload_len"], expected["payload_crc32c"], expected["seq"],
    )

    assert payload == bytes.fromhex(frame["payload_hex"])
    assert len(payload) == payload_len
    assert crc == (crc32c(payload) if payload else 0)
    assert pack_header(expected) == header  # заголовок из полей даёт те же 40 байт
    assert check_header(header) == "OK"


# у остальных типов нагрузки нет или она «сырая» (данные чанка)
WITH_FIELDS = [f for f in FRAMES if f["payload"] is not None]


@pytest.mark.parametrize("frame", WITH_FIELDS, ids=[f["name"] for f in WITH_FIELDS])
def test_payload_is_rebuilt_from_its_fields(frame):
    payload = bytes.fromhex(frame["payload_hex"])
    assert encode_payload(frame["header"]["type_name"], frame["payload"]) == payload


def test_hello_payload_is_decoded_back():
    frame = next(f for f in FRAMES if f["name"] == "hello")
    payload = bytes.fromhex(frame["payload_hex"])
    peer_id, port, caps = payload[:16], *struct.unpack(">HI", payload[16:22])
    assert peer_id.hex() == frame["payload"]["peer_id"]
    assert (port, caps) == (frame["payload"]["listen_port"], frame["payload"]["caps"])
    assert payload[22:].decode("utf-8") == frame["payload"]["name"]  # кириллица, UTF-8


def test_bitfield_trailing_bits_are_zero():
    frame = next(f for f in FRAMES if f["name"] == "bitfield")
    payload = bytes.fromhex(frame["payload_hex"])
    bit_count = frame["payload"]["bit_count"]
    assert len(payload) == (bit_count + 7) // 8
    assert payload[-1] & (0xFF >> (bit_count % 8)) == 0
    decoded = [i for i in range(bit_count) if payload[i // 8] & (0x80 >> (i % 8))]
    assert decoded == frame["payload"]["set_bits"]


CHECKS = VECTORS["header_checks"]


@pytest.mark.parametrize("check", CHECKS, ids=[c["name"] for c in CHECKS])
def test_header_validation(check):
    raw = bytes.fromhex(check["header_hex"])
    assert len(raw) == HEADER_SIZE
    assert check_header(raw) == check["result"]


BAD = VECTORS["bad_payloads"]


@pytest.mark.parametrize("bad", BAD, ids=[b["name"] for b in BAD])
def test_bad_payload_is_rejected(bad):
    assert not payload_is_valid(bad["type_name"], bytes.fromhex(bad["payload_hex"]))