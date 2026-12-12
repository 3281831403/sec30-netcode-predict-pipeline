"""Deterministic, compact wire encoding shared by the index and the cache.

The encoding is order free: rows are sorted before they are written, the
identifier prefix is derived from the values themselves, and no temporary
Python representation ever leaks into the bytes.  Reading the same logical
state twice therefore produces the same byte string.
"""

from __future__ import annotations

import os

FACET_KINDS = ('path', 'verdict', 'tickb', 'leadb', 'gapb')
KIND_CODES = {kind: position for position, kind in enumerate(FACET_KINDS)}

VALUE_CODES = {
    'path': {word: position
             for position, word in enumerate(('snap', 'blend', 'auth', 'hold', 'swap'))},
    'verdict': {code: position
                for position, code in enumerate(('match', 'drift', 'snap', 'hold'))},
    'tickb': {'t0': 0, 't1': 1, 't2': 2, 't3': 3},
    'leadb': {'l0': 0, 'l1': 1, 'l2': 2, 'l3': 3},
    'gapb': {'g0': 0, 'g1': 1, 'g2': 2, 'g3': 3},
}
VALUE_DECODERS = {
    kind: {position: value for value, position in codes.items()}
    for kind, codes in VALUE_CODES.items()
}

ESCAPE = 0xFF


def put_varint(value):
    """Encode a non-negative integer with a 7-bit continuation varint."""
    value = int(value)
    if value < 0:
        raise ValueError("negative value")
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def get_varint(data, position):
    """Decode one varint, returning ``(value, next_position)``."""
    value = 0
    shift = 0
    while True:
        if position >= len(data):
            raise ValueError("truncated varint")
        byte = data[position]
        position += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, position
        shift += 7
        if shift > 63:
            raise ValueError("varint too long")


def id_params(identifiers):
    """Return ``(mode, common_prefix, width)`` for a set of identifiers.

    Mode 1 means every identifier is ``prefix + digits`` with one common digit
    width, so the numeric suffix can be stored as a varint.  Mode 0 stores the
    whole identifier.
    """
    if not identifiers:
        return 0, b"", 0
    prefix = os.path.commonprefix(list(identifiers))
    tails = [identifier[len(prefix):] for identifier in identifiers]
    if (tails and all(tail.isdigit() for tail in tails)
            and len({len(tail) for tail in tails}) == 1):
        return 1, prefix.encode('utf-8'), len(tails[0])
    return 0, b"", 0


def _put_identifier(out, identifier, mode, prefix, width):
    if mode == 1:
        out += put_varint(int(identifier[len(prefix.decode('utf-8')):]))
    else:
        encoded = identifier.encode('utf-8')
        out += put_varint(len(encoded))
        out += encoded


def _get_identifier(data, position, mode, prefix, width):
    if mode == 1:
        value, position = get_varint(data, position)
        identifier = prefix.decode('utf-8') + str(value).zfill(width)
        return identifier, position
    length, position = get_varint(data, position)
    encoded = data[position:position + length]
    if len(encoded) != length:
        raise ValueError("truncated identifier")
    return encoded.decode('utf-8'), position + length


def _put_kind(out, kind):
    code = KIND_CODES.get(kind)
    if code is None:
        encoded = str(kind).encode('utf-8')
        out.append(ESCAPE)
        out += put_varint(len(encoded))
        out += encoded
    else:
        out.append(code)


def _get_kind(data, position):
    byte = data[position]
    position += 1
    if byte == ESCAPE:
        length, position = get_varint(data, position)
        encoded = data[position:position + length]
        if len(encoded) != length:
            raise ValueError("truncated kind")
        return encoded.decode('utf-8'), position + length
    try:
        return FACET_KINDS[byte], position
    except IndexError as error:
        raise ValueError("unknown kind code") from error


def _put_value(out, kind, value):
    codes = VALUE_CODES.get(kind)
    if codes is not None and value in codes:
        out.append(codes[value])
        return
    encoded = str(value).encode('utf-8')
    out.append(ESCAPE)
    out += put_varint(len(encoded))
    out += encoded


def _get_value(data, position, kind):
    byte = data[position]
    position += 1
    if byte != ESCAPE:
        decoder = VALUE_DECODERS.get(kind)
        if decoder is None or byte not in decoder:
            raise ValueError("unknown value code")
        return decoder[byte], position
    length, position = get_varint(data, position)
    encoded = data[position:position + length]
    if len(encoded) != length:
        raise ValueError("truncated value")
    return encoded.decode('utf-8'), position + length


def _row_order(row):
    kind, value = row[0], row[1]
    return (KIND_CODES.get(kind, len(KIND_CODES)), str(kind), str(value))


def encode_rows(header, rows):
    """Encode ``(kind, value, n, top)`` rows with a self-describing header."""
    rows = [(str(row[0]), str(row[1]), int(row[2]), sorted(str(i) for i in row[3]))
            for row in rows]
    rows.sort(key=_row_order)
    identifiers = [identifier for row in rows for identifier in row[3]]
    mode, prefix, width = id_params(identifiers)

    out = bytearray(header)
    out.append(mode)
    out += put_varint(len(prefix))
    out += prefix
    if mode == 1:
        out += put_varint(width)
    out += put_varint(len(rows))

    for kind, value, n, top in rows:
        _put_kind(out, kind)
        _put_value(out, kind, value)
        out += put_varint(n)
        out += put_varint(len(top))
        for identifier in top:
            _put_identifier(out, identifier, mode, prefix, width)
    return bytes(out)


def decode_rows(data, header):
    """Decode a byte string produced by :func:`encode_rows`."""
    if not data.startswith(header):
        raise ValueError("bad header")
    position = len(header)
    mode = data[position]
    position += 1
    prefix_length, position = get_varint(data, position)
    prefix = data[position:position + prefix_length]
    if len(prefix) != prefix_length:
        raise ValueError("truncated prefix")
    position += prefix_length
    width = 0
    if mode == 1:
        width, position = get_varint(data, position)
    count, position = get_varint(data, position)

    rows = []
    for _ in range(count):
        kind, position = _get_kind(data, position)
        value, position = _get_value(data, position, kind)
        n, position = get_varint(data, position)
        top_count, position = get_varint(data, position)
        top = []
        for _ in range(top_count):
            identifier, position = _get_identifier(data, position, mode, prefix, width)
            top.append(identifier)
        rows.append((kind, value, n, top))
    if position != len(data):
        raise ValueError("trailing bytes")
    return rows
