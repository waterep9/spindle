"""领域错误。API 层把它们统一映射为 ``{"error": {...}}`` 结构，携带机器可读的 code。"""

from __future__ import annotations

from typing import Any


class SpindleError(Exception):
    status = 400
    code = "bad_request"

    def __init__(self, message: str, *, detail: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.detail = detail or {}

    def to_payload(self) -> dict[str, Any]:
        return {"error": {"code": self.code, "message": self.message, "detail": self.detail}}


class ValidationError(SpindleError):
    status = 400
    code = "validation_error"


class NotFound(SpindleError):
    status = 404
    code = "not_found"


class Conflict(SpindleError):
    status = 409
    code = "conflict"


class Fenced(SpindleError):
    """消费组成员被新一轮 rebalance 顶替：它的位点提交必须被拒绝。"""

    status = 409
    code = "fenced"

    def __init__(self, message: str, *, current_generation: int | None = None) -> None:
        super().__init__(message, detail={"current_generation": current_generation})


class OutOfOrder(SpindleError):
    status = 400
    code = "out_of_order"

    def __init__(self, message: str, *, expected: int, actual: int) -> None:
        super().__init__(message, detail={"expected_sequence": expected, "actual_sequence": actual})


class OffsetOutOfRange(SpindleError):
    status = 400
    code = "offset_out_of_range"


class QuotaExceeded(SpindleError):
    status = 429
    code = "quota_exceeded"


class StorageCorruption(SpindleError):
    status = 500
    code = "storage_corruption"


class PayloadTooLarge(SpindleError):
    status = 413
    code = "payload_too_large"


class Unavailable(SpindleError):
    status = 503
    code = "unavailable"
