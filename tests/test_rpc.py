import unittest

from expose_mcp.rpc import (
    INVALID_REQUEST, PARSE_ERROR, Error, Notification, Request, Result,
    RPCError, encode, parse,
)


class JSONRPCTests(unittest.TestCase):
    def test_round_trips(self):
        messages = [
            Request("first", "tools/call", {"value": "é\n"}),
            Request(0, "ping"),
            Notification("notifications/initialized"),
            Result(7, {"items": [True, None, {"data": 42}]}),
            Error("first", -32602, "Invalid params.", {"reason": "missing name"}),
            Error(None, PARSE_ERROR, "Invalid JSON."),
        ]
        for message in messages:
            with self.subTest(message=message):
                frame = encode(message)
                self.assertNotIn(b"\n", frame)
                self.assertEqual(parse(frame), message)

    def test_invalid_encoding(self):
        for frame in (b"\xff", b"{", b'{"a":1,"a":2}', b'{"a":NaN}', b'{"a":1e400}'):
            with self.subTest(frame=frame), self.assertRaises(RPCError) as caught:
                parse(frame)
            self.assertEqual(caught.exception.code, PARSE_ERROR)

    def test_invalid_envelopes(self):
        for payload in (
            b"[]",
            b'{"jsonrpc":"1.0","id":1,"method":"ping"}',
            b'{"jsonrpc":"2.0","id":null,"method":"ping"}',
            b'{"jsonrpc":"2.0","id":true,"method":"ping"}',
            b'{"jsonrpc":"2.0","id":1.0,"method":"ping"}',
            b'{"jsonrpc":"2.0","method":"ping","params":null}',
            b'{"jsonrpc":"2.0","method":"ping","params":[]}',
            b'{"jsonrpc":"2.0","method":"ping","result":{}}',
            b'{"jsonrpc":"2.0","id":1,"result":[]}',
            b'{"jsonrpc":"2.0","id":1,"result":{},"error":{}}',
            b'{"jsonrpc":"2.0","id":1,"error":{"code":false,"message":"bad"}}',
        ):
            with self.subTest(payload=payload), self.assertRaises(RPCError) as caught:
                parse(payload)
            self.assertEqual(caught.exception.code, INVALID_REQUEST)

    def test_encode_rejects_nonfinite_result(self):
        with self.assertRaises(ValueError):
            encode(Result(1, {"value": float("inf")}))
