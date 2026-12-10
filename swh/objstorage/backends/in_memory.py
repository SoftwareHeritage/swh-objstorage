# Copyright (C) 2017-2026  The Software Heritage developers
# See the AUTHORS file at the top-level directory of this distribution
# License: GNU General Public License version 3, or any later version
# See top-level LICENSE file for more information

from typing import Dict

from swh.objstorage.constants import LiteralPrimaryHash
from swh.objstorage.exc import ObjNotFoundError
from swh.objstorage.interface import HashDict
from swh.objstorage.objstorage import ObjStorage, objid_to_default_hex, timed


class InMemoryObjStorage(ObjStorage):
    """In-Memory objstorage.

    Intended for test purposes.

    """

    primary_hash: LiteralPrimaryHash = "sha1"
    name: str = "memory"

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.state: Dict[bytes, bytes] = {}

    def check_config(self, *, check_write):
        return True

    def _state_key(self, obj_id: HashDict) -> bytes:
        return obj_id[self.primary_hash]

    @timed
    def __contains__(self, obj_id: HashDict) -> bool:
        return self._state_key(obj_id) in self.state

    @timed
    def add(
        self, content: bytes, obj_id: HashDict, check_presence: bool = True
    ) -> None:
        if check_presence and obj_id in self:
            return

        self.state[self._state_key(obj_id)] = self.compress(content)

    @timed
    def get(self, obj_id: HashDict) -> bytes:
        if obj_id not in self:
            raise ObjNotFoundError(obj_id)

        return self.decompress(
            self.state[self._state_key(obj_id)],
            objid_to_default_hex(obj_id, self.primary_hash),
        )

    def delete(self, obj_id: HashDict):
        super().delete(obj_id)  # Check delete permission
        if obj_id not in self:
            raise ObjNotFoundError(obj_id)

        self.state.pop(self._state_key(obj_id))
        return True
