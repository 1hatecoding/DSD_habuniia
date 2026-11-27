from typing import Any

from bson import ObjectId
from bson.errors import InvalidId
from motor.motor_asyncio import AsyncIOMotorCollection
from pymongo import ReadPreference, ReturnDocument, WriteConcern
from pymongo.errors import PyMongoError


class DatabaseReadOnlyQuorumError(Exception):
    """Raised when MongoDB cannot satisfy majority write concern (e.g. quorum lost)."""


class InvalidAssignmentIdError(Exception):
    """Raised when the provided assignment ID is not a valid ObjectId."""


class AssignmentRepository:
    def __init__(self, collection: AsyncIOMotorCollection) -> None:
        self._collection = collection
        self._read_collection = collection.with_options(
            read_preference=ReadPreference.PRIMARY_PREFERRED
        )
        self._write_collection = collection.with_options(
            write_concern=WriteConcern(w="majority", wtimeout=3000)
        )

    @staticmethod
    def _serialize(doc: dict[str, Any]) -> dict[str, Any]:
        serialized = dict(doc)
        serialized["id"] = str(serialized.pop("_id"))
        return serialized

    @staticmethod
    def _parse_object_id(assignment_id: str) -> ObjectId:
        try:
            return ObjectId(assignment_id)
        except InvalidId as exc:
            raise InvalidAssignmentIdError(f"Invalid assignment ID: {assignment_id}") from exc

    async def create(self, document: dict[str, Any]) -> dict[str, Any]:
        try:
            result = await self._write_collection.insert_one(document)
        except PyMongoError as exc:
            raise DatabaseReadOnlyQuorumError(
                "MongoDB write failed: replica set quorum is unavailable (read-only mode)"
            ) from exc

        created = dict(document)
        created["_id"] = result.inserted_id
        return self._serialize(created)

    async def list_all(
        self,
        student_id: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        query: dict[str, Any] = {}
        if student_id is not None:
            query["student_id"] = student_id
        if status is not None:
            query["status"] = status

        cursor = self._read_collection.find(query).sort("created_at", -1)
        docs = await cursor.to_list(length=200)
        return [self._serialize(doc) for doc in docs]

    async def get_by_id(self, assignment_id: str) -> dict[str, Any] | None:
        oid = self._parse_object_id(assignment_id)
        doc = await self._read_collection.find_one({"_id": oid})
        return self._serialize(doc) if doc is not None else None

    async def update_fields(
        self,
        assignment_id: str,
        update_data: dict[str, Any],
    ) -> dict[str, Any] | None:
        oid = self._parse_object_id(assignment_id)
        try:
            updated = await self._write_collection.find_one_and_update(
                {"_id": oid},
                {"$set": update_data},
                return_document=ReturnDocument.AFTER,
            )
        except PyMongoError as exc:
            raise DatabaseReadOnlyQuorumError(
                "MongoDB write failed: replica set quorum is unavailable (read-only mode)"
            ) from exc

        return self._serialize(updated) if updated is not None else None
