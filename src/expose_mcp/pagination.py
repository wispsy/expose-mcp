"""Opaque pagination cursors for static registrations."""

import base64
from collections.abc import Sequence
from secrets import token_bytes

from .rpc import INVALID_PARAMS, JSONObject, RPCError


class Pagination:
    def __init__(self, page_size: int) -> None:
        if type(page_size) is not int or page_size < 1:
            raise ValueError("page_size must be a positive integer.")
        self.page_size = page_size
        self._prefix = token_bytes(8).hex()

    def page(
        self, method: str, key: str, entries: Sequence[JSONObject], params: JSONObject,
    ) -> JSONObject:
        offset = 0
        prefix = f"{self._prefix}/{method}/".encode("ascii")
        if "cursor" in params:
            cursor = params["cursor"]
            if not isinstance(cursor, str) or len(cursor) > 256:
                raise RPCError(INVALID_PARAMS, "Invalid pagination cursor.")
            try:
                raw = base64.b64decode(cursor, altchars=b"-_", validate=True)
                number = raw[len(prefix):]
                if not raw.startswith(prefix) or not number.isdigit():
                    raise ValueError
                offset = int(number)
                if offset <= 0 or offset >= len(entries) or offset % self.page_size:
                    raise ValueError
            except (ValueError, UnicodeError) as error:
                raise RPCError(INVALID_PARAMS, "Invalid pagination cursor.") from error
        stop = offset + self.page_size
        result: JSONObject = {key: list(entries[offset:stop])}
        if stop < len(entries):
            token = prefix + str(stop).encode("ascii")
            result["nextCursor"] = base64.urlsafe_b64encode(token).decode("ascii")
        return result
