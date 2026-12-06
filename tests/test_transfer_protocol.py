import json
import socket
import struct
import sys
import threading
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import transfer_protocol as protocol


class FragmentedSocket:
    def __init__(self, data, fragment_size=1):
        self.data = bytearray(data)
        self.fragment_size = fragment_size

    def recv(self, size):
        size = min(size, self.fragment_size, len(self.data))
        result = bytes(self.data[:size])
        del self.data[:size]
        return result


class FrameTests(unittest.TestCase):
    def test_split_and_coalesced_frames(self):
        first = '你好'.encode('utf-8')
        wire = (protocol.HEADER.pack(protocol.MESSAGE, len(first)) + first
                + protocol.HEADER.pack(protocol.DATA, 3) + b'abc'
                + protocol.HEADER.pack(protocol.FINISH, 0))
        for fragment_size in (1, 2, len(wire)):
            with self.subTest(fragment_size=fragment_size):
                conn = protocol.FramedConnection(FragmentedSocket(wire, fragment_size))
                self.assertEqual(conn.receive(), (protocol.MESSAGE, first))
                self.assertEqual(conn.receive(), (protocol.DATA, b'abc'))
                self.assertEqual(conn.receive(), (protocol.FINISH, b''))
                self.assertIsNone(conn.receive())

    def test_partial_header_and_payload_are_rejected(self):
        for data in (b'M\0', protocol.HEADER.pack(protocol.DATA, 3) + b'ab'):
            with self.subTest(data=data), self.assertRaises(protocol.ProtocolError):
                protocol.FramedConnection(FragmentedSocket(data)).receive()

    def test_unknown_and_oversized_frames_are_rejected(self):
        for data in (protocol.HEADER.pack(b'?', 0),
                     protocol.HEADER.pack(protocol.DATA, protocol.MAX_FRAME_SIZE + 1)):
            with self.subTest(data=data), self.assertRaises(protocol.ProtocolError):
                protocol.FramedConnection(FragmentedSocket(data)).receive()

    def test_send_and_receive_frames(self):
        left, right = socket.socketpair()
        with left, right:
            sender = protocol.FramedConnection(left)
            receiver = protocol.FramedConnection(right)
            sender.send(protocol.MESSAGE, b'hello')
            sender.send(protocol.FINISH)
            self.assertEqual(receiver.receive(), (protocol.MESSAGE, b'hello'))
            self.assertEqual(receiver.receive(), (protocol.FINISH, b''))

    def test_concurrent_senders_do_not_interleave_frames(self):
        left, right = socket.socketpair()
        with left, right:
            left.settimeout(5)
            right.settimeout(5)
            sender = protocol.FramedConnection(left)
            receiver = protocol.FramedConnection(right)
            messages = [f'{thread_id}:{index}'.encode('ascii') * 200
                        for thread_id in range(4) for index in range(20)]
            errors = []

            def send_batch(batch):
                try:
                    for payload in batch:
                        sender.send(protocol.MESSAGE, payload)
                except OSError as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=send_batch, args=(messages[i:i + 20],))
                       for i in range(0, len(messages), 20)]
            for thread in threads:
                thread.start()
            received = [receiver.receive() for _ in messages]
            for thread in threads:
                thread.join(timeout=5)
            self.assertFalse(any(thread.is_alive() for thread in threads))
            self.assertEqual(errors, [])
            self.assertEqual(sorted(payload for kind, payload in received if kind == protocol.MESSAGE),
                             sorted(messages))

    def test_handshake(self):
        left, right = socket.socketpair()
        with left, right:
            left.settimeout(5)
            right.settimeout(5)
            errors = []

            def serve():
                try:
                    protocol.server_handshake(right)
                except Exception as exc:
                    errors.append(exc)

            thread = threading.Thread(target=serve)
            thread.start()
            protocol.client_handshake(left)
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
            self.assertEqual(errors, [])

    def test_legacy_handshake_is_rejected(self):
        conn = FragmentedSocket(b'upload')
        with self.assertRaises(protocol.ProtocolError):
            protocol.server_handshake(conn)


class OfferTests(unittest.TestCase):
    def test_valid_offer_and_unicode_filename(self):
        offer = {'name': 'my file 文档.bin', 'size': 10, 'sha256': 'AB' * 32}
        self.assertEqual(protocol.decode_offer(protocol.encode_offer(offer)),
                         {'name': offer['name'], 'size': 10, 'sha256': 'ab' * 32})

    def test_deeply_nested_offer_is_rejected(self):
        payload = b'[' * 4000 + b']' * 4000
        self.assertLessEqual(len(payload), protocol.MAX_OFFER_SIZE)
        with self.assertRaises(protocol.ProtocolError):
            protocol.decode_offer(payload)

    def test_bad_offers_are_rejected(self):
        valid = {'name': 'file', 'size': 0, 'sha256': 'a' * 64}
        variants = [
            {**valid, 'name': '../file'}, {**valid, 'name': 'C:file'},
            {**valid, 'name': 'NUL.txt'}, {**valid, 'name': 'trail. '},
            {**valid, 'name': 'bad?name'}, {**valid, 'name': ''},
            {**valid, 'size': -1}, {**valid, 'size': True},
            {**valid, 'size': 1.5}, {**valid, 'sha256': 'x' * 64},
            {**valid, 'sha256': 'a' * 63}, {}, [],
        ]
        for value in variants:
            payload = json.dumps(value).encode('utf-8')
            with self.subTest(value=value), self.assertRaises(protocol.ProtocolError):
                protocol.decode_offer(payload)
        for payload in (b'\xff', b'{', b'{"name":"a","name":"b"}',
                        b' ' * (protocol.MAX_OFFER_SIZE + 1)):
            with self.subTest(payload=payload[:10]), self.assertRaises(protocol.ProtocolError):
                protocol.decode_offer(payload)


class DirectoryFrameTests(unittest.TestCase):
    def test_directory_frames_with_fragmentation_and_coalescing(self):
        entries = [{'name': '中文 文件.txt', 'size': 123}, {'name': 'empty.bin', 'size': 0}]
        encoded_list = protocol.encode_file_list(entries)
        selected = protocol.encode_selection('中文 文件.txt')
        error = '文件不存在'.encode('utf-8')
        wire = (protocol.HEADER.pack(protocol.FILE_LIST, len(encoded_list)) + encoded_list
                + protocol.HEADER.pack(protocol.SELECT, len(selected)) + selected
                + protocol.HEADER.pack(protocol.SELECTION_ERROR, len(error)) + error)
        for fragment_size in (1, 2, len(wire)):
            with self.subTest(fragment_size=fragment_size):
                conn = protocol.FramedConnection(FragmentedSocket(wire, fragment_size))
                kind, payload = conn.receive()
                self.assertEqual(kind, protocol.FILE_LIST)
                self.assertEqual(protocol.decode_file_list(payload), entries)
                kind, payload = conn.receive()
                self.assertEqual(kind, protocol.SELECT)
                self.assertEqual(protocol.decode_selection(payload), '中文 文件.txt')
                self.assertEqual(conn.receive(), (protocol.SELECTION_ERROR, error))
                self.assertIsNone(conn.receive())

    def test_directory_frame_length_is_bounded(self):
        for kind in (protocol.FILE_LIST, protocol.SELECT, protocol.SELECTION_ERROR):
            with self.subTest(kind=kind), self.assertRaises(protocol.ProtocolError):
                wire = protocol.HEADER.pack(kind, protocol.MAX_FRAME_SIZE + 1)
                protocol.FramedConnection(FragmentedSocket(wire)).receive()

    def test_version_two_handshake_rejects_version_one(self):
        self.assertEqual(protocol.CLIENT_MAGIC, b'DTCP\x02C')
        self.assertEqual(protocol.SERVER_MAGIC, b'DTCP\x02S')
        with self.assertRaises(protocol.ProtocolError):
            protocol.server_handshake(FragmentedSocket(b'DTCP\x01C'))

        class HandshakeSocket(FragmentedSocket):
            def __init__(self, data):
                super().__init__(data)
                self.sent = b''

            def sendall(self, data):
                self.sent += data

        old_server = HandshakeSocket(b'DTCP\x01S')
        with self.assertRaises(protocol.ProtocolError):
            protocol.client_handshake(old_server)
        self.assertEqual(old_server.sent, protocol.CLIENT_MAGIC)


class FileListTests(unittest.TestCase):
    def test_round_trip_empty_and_unicode_entries(self):
        for entries in ([], [{'name': '中文 名称.txt', 'size': 23},
                             {'name': 'empty.bin', 'size': 0},
                             {'name': 'large.bin', 'size': (1 << 63) - 1}]):
            with self.subTest(entries=entries):
                self.assertEqual(protocol.decode_file_list(protocol.encode_file_list(entries)), entries)

    def test_list_encoder_rejects_invalid_entries(self):
        valid = {'name': 'file.txt', 'size': 1}
        invalid = [None, {}, 'not a list', [None], ['file'], [{}],
                   [valid, valid], [{'name': '../file', 'size': 1}],
                   [{'name': 'NUL.txt', 'size': 1}], [{'name': 'file', 'size': -1}],
                   [{'name': 'file', 'size': True}], [{'name': 'file', 'size': 1.5}],
                   [{'name': 'file', 'size': 1 << 63}], [{'name': 'file'}]]
        for entries in invalid:
            with self.subTest(entries=entries), self.assertRaises(protocol.ProtocolError):
                protocol.encode_file_list(entries)

    def test_list_decoder_rejects_invalid_json_and_entries(self):
        invalid = [b'\xff', b'{', b'{}', b'[null]', b'["file"]',
                   b'[{"name":"a","name":"b","size":1}]',
                   b'[{"name":"../file","size":1}]',
                   b'[{"name":"a","size":true}]',
                   b'[{"name":"a","size":1},{"name":"a","size":2}]',
                   b' ' * (protocol.MAX_FRAME_SIZE + 1)]
        for payload in invalid:
            with self.subTest(payload=payload[:60]), self.assertRaises(protocol.ProtocolError):
                protocol.decode_file_list(payload)

    def test_deeply_nested_file_list_is_rejected(self):
        payload = b'[' * 4000 + b']' * 4000
        with self.assertRaises(protocol.ProtocolError):
            protocol.decode_file_list(payload)

    def test_list_entry_count_is_bounded(self):
        entries = [{'name': str(i), 'size': 0} for i in range(protocol.MAX_FILE_LIST_ENTRIES + 1)]
        with self.assertRaises(protocol.ProtocolError):
            protocol.encode_file_list(entries)
        raw = json.dumps(entries, separators=(',', ':')).encode('utf-8')
        with self.assertRaises(protocol.ProtocolError):
            protocol.decode_file_list(raw)

    def test_list_encoder_rejects_oversized_name(self):
        with self.assertRaises(protocol.ProtocolError):
            protocol.encode_file_list([{'name': 'x' * (protocol.MAX_FRAME_SIZE + 1), 'size': 0}])

    def test_encoded_list_size_is_bounded_independently_of_count(self):
        count = min(1000, protocol.MAX_FILE_LIST_ENTRIES)
        suffix = 'x' * min(2000, protocol.MAX_SELECTION_SIZE - len(str(count)) - 1)
        entries = [{'name': f'{i}-{suffix}', 'size': 0} for i in range(count)]
        raw = json.dumps(entries, separators=(',', ':')).encode('utf-8')
        if len(raw) <= protocol.MAX_FRAME_SIZE:
            self.skipTest('单项长度和条目数限制使该场景不可达')
        self.assertLessEqual(len(entries), protocol.MAX_FILE_LIST_ENTRIES)
        with self.assertRaises(protocol.ProtocolError):
            protocol.encode_file_list(entries)
        with self.assertRaises(protocol.ProtocolError):
            protocol.decode_file_list(raw)


class SelectionTests(unittest.TestCase):
    def test_round_trip_unicode_and_spaces(self):
        for name in ('file.txt', '中文 文件.txt', ' name with spaces.txt'):
            with self.subTest(name=name):
                self.assertEqual(protocol.decode_selection(protocol.encode_selection(name)), name)

    def test_selection_rejects_unsafe_names(self):
        names = ('', '.', '..', '../file', '..\\file', '/root', 'C:stream',
                 'dir/file', 'NUL.txt', 'trailing. ', 'invalid?', 'bad\x00name', 'bad\nname')
        for name in names:
            with self.subTest(name=name):
                with self.assertRaises(protocol.ProtocolError):
                    protocol.encode_selection(name)
                with self.assertRaises(protocol.ProtocolError):
                    protocol.decode_selection(name.encode('utf-8'))

    def test_selection_rejects_bad_encoding_and_oversized_payload(self):
        for payload in (b'\xff', b'x' * (protocol.MAX_SELECTION_SIZE + 1),
                        b'x' * (protocol.MAX_FRAME_SIZE + 1)):
            with self.subTest(length=len(payload)), self.assertRaises(protocol.ProtocolError):
                protocol.decode_selection(payload)
        for name in ('x' * (protocol.MAX_SELECTION_SIZE + 1),
                     '界' * (protocol.MAX_SELECTION_SIZE // 3 + 1)):
            with self.subTest(length=len(name)), self.assertRaises(protocol.ProtocolError):
                protocol.encode_selection(name)


if __name__ == '__main__':
    unittest.main()
