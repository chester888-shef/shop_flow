from typing import Annotated

from fastapi import Depends, HTTPException
from shopflow_common.auth import Principal, require_scope


async def get_current_user_id(
    principal: Annotated[Principal, Depends(require_scope("orders:write", token_use="user"))],
) -> int:
    return _user_id(principal)


async def get_reading_user_id(
    principal: Annotated[Principal, Depends(require_scope("orders:read", token_use="user"))],
) -> int:
    return _user_id(principal)


def _user_id(principal: Principal) -> int:
    try:
        user_id = int(principal.subject)
    except ValueError as exc:
        raise HTTPException(401, "Invalid user subject") from exc
    if not 1 <= user_id < 2**31:
        raise HTTPException(401, "Invalid user subject")
    return user_id
