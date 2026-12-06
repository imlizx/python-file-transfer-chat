import json
import re
import socket
import struct
import threading


CLIENT_MAGIC = b'DTCP\x02C'
SERVER_MAGIC = b'DTCP\x02S'
MESSAGE = b'M'
FILE_LIST = b'L'
SELECT = b'S'
SELECTION_ERROR = b'X'
OFFER = b'O'
REQUEST = b'R'
DATA = b'D'
FINISH = b'F'
ACK = b'A'
ERROR = b'E'
FRAME_TYPES = frozenset((MESSAGE, FILE_LIST, SELECT, SELECTION_ERROR, OFFER, REQUEST, DATA, FINISH, ACK, ERROR))
MAX_FRAME_SIZE = 1024 * 1024
MAX_FILE_LIST_ENTRIES = 20000
MAX_SELECTION_SIZE = 4096
MAX_OFFER_SIZE = 8192
CHUNK_SIZE = 64 * 1024
HEADER = struct.Struct('!cI')


class ProtocolError(ValueError):
    pass


class IncompleteFrame(ProtocolError):
    def __init__(self, kind, partial):
        super().__init__('连接提前关闭，数据帧不完整')
        self.kind = kind
        self.partial = partial


def read_exact(conn, size, *, allow_eof=False, frame_kind=None):
    data = bytearray()
    while len(data) < size:
        try:
            block = conn.recv(size - len(data))
        except OSError as exc:
            if frame_kind is not None and data:
                raise IncompleteFrame(frame_kind, bytes(data)) from exc
            raise
        if not block:
            if allow_eof and not data:
                return None
            if frame_kind is not None and data:
                raise IncompleteFrame(frame_kind, bytes(data))
            raise ProtocolError('连接提前关闭，数据不完整')
        data.extend(block)
    return bytes(data)


def client_handshake(conn):
    try:
        conn.sendall(CLIENT_MAGIC)
        response = read_exact(conn, len(SERVER_MAGIC))
    except (socket.timeout, ProtocolError) as exc:
        raise ProtocolError('协议握手失败；服务端可能不支持新版协议') from exc
    if response != SERVER_MAGIC:
        raise ProtocolError('协议版本不匹配；不能直接连接旧版服务端')


def server_handshake(conn):
    try:
        request = read_exact(conn, len(CLIENT_MAGIC))
    except (socket.timeout, ProtocolError) as exc:
        raise ProtocolError('协议握手失败；客户端可能不支持新版协议') from exc
    if request != CLIENT_MAGIC:
        raise ProtocolError('协议版本不匹配；不能直接连接旧版客户端')
    conn.sendall(SERVER_MAGIC)


class FramedConnection:
    def __init__(self, conn):
        self.conn = conn
        self._send_lock = threading.Lock()

    def send(self, kind, payload=b''):
        if kind not in FRAME_TYPES:
            raise ProtocolError('未知的消息类型')
        if len(payload) > MAX_FRAME_SIZE:
            raise ProtocolError('消息超过允许的长度')
        frame = HEADER.pack(kind, len(payload)) + payload
        with self._send_lock:
            self.conn.sendall(frame)

    def receive(self):
        header = read_exact(self.conn, HEADER.size, allow_eof=True)
        if header is None:
            return None
        kind, length = HEADER.unpack(header)
        if kind not in FRAME_TYPES:
            raise ProtocolError('收到未知的消息类型')
        if length > MAX_FRAME_SIZE:
            raise ProtocolError('收到超过允许长度的消息')
        return kind, read_exact(self.conn, length, frame_kind=kind)


def validate_filename(name):
    invalid_name = (not isinstance(name, str) or not name or name in ('.', '..')
                    or any(char in name for char in '/\\:<>"|?*')
                    or any(ord(char) < 32 for char in name)
                    or name.endswith((' ', '.')))
    if invalid_name:
        raise ProtocolError('对方提供的文件名不安全')
    stem = name.split('.', 1)[0].upper()
    if stem in {'CON', 'PRN', 'AUX', 'NUL'} or stem in {f'{prefix}{number}' for prefix in ('COM', 'LPT')
                                                        for number in range(1, 10)}:
        raise ProtocolError('对方提供的文件名是 Windows 保留名称')
    return name


def validate_size(size):
    if type(size) is not int or not 0 <= size <= (1 << 63) - 1:
        raise ProtocolError('文件字节数无效')
    return size


def validate_offer(info):
    if not isinstance(info, dict):
        raise ProtocolError('文件信息格式错误')
    name = validate_filename(info.get('name'))
    size = validate_size(info.get('size'))
    digest = info.get('sha256')
    if not isinstance(digest, str) or re.fullmatch(r'[0-9a-fA-F]{64}', digest) is None:
        raise ProtocolError('文件 SHA-256 格式无效')
    return {'name': name, 'size': size, 'sha256': digest.lower()}


def encode_offer(info):
    payload = json.dumps(validate_offer(info), ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    if len(payload) > MAX_OFFER_SIZE:
        raise ProtocolError('文件信息超过允许的长度')
    return payload


def _unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ProtocolError('文件信息包含重复字段')
        result[key] = value
    return result


def decode_offer(payload):
    if len(payload) > MAX_OFFER_SIZE:
        raise ProtocolError('文件信息超过允许的长度')
    try:
        info = json.loads(payload.decode('utf-8'), object_pairs_hook=_unique_fields)
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise ProtocolError('文件信息不是有效的 UTF-8 JSON') from exc
    return validate_offer(info)


def encode_selection(name):
    name = validate_filename(name)
    try:
        data = name.encode('utf-8')
    except UnicodeError as exc:
        raise ProtocolError('文件名不是有效的 UTF-8 文本') from exc
    if len(data) > MAX_SELECTION_SIZE:
        raise ProtocolError('文件名超过允许的长度')
    return data


def decode_selection(payload):
    if len(payload) > MAX_SELECTION_SIZE:
        raise ProtocolError('文件名超过允许的长度')
    try:
        name = payload.decode('utf-8')
    except UnicodeError as exc:
        raise ProtocolError('文件名不是有效的 UTF-8 文本') from exc
    encode_selection(name)
    return name


def validate_file_list(entries):
    if not isinstance(entries, list) or len(entries) > MAX_FILE_LIST_ENTRIES:
        raise ProtocolError('文件列表格式无效或超过允许的条目数')
    result = []
    seen = set()
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {'name', 'size'}:
            raise ProtocolError('文件列表条目格式无效')
        name = entry['name']
        encode_selection(name)
        if name in seen:
            raise ProtocolError('文件列表包含重复名称')
        seen.add(name)
        result.append({'name': name, 'size': validate_size(entry['size'])})
    return result


def encode_file_list(entries):
    payload = json.dumps(validate_file_list(entries), ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    if len(payload) > MAX_FRAME_SIZE:
        raise ProtocolError('文件列表超过允许的长度')
    return payload


def decode_file_list(payload):
    if len(payload) > MAX_FRAME_SIZE:
        raise ProtocolError('文件列表超过允许的长度')
    try:
        entries = json.loads(payload.decode('utf-8'), object_pairs_hook=_unique_fields)
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise ProtocolError('文件列表不是有效的 UTF-8 JSON') from exc
    return validate_file_list(entries)
