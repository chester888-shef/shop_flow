from fastapi import HTTPException


async def get_current_user_id() -> int:
    """Authentication must provide a verified user before orders can be accepted."""
    raise HTTPException(status_code=503, detail="Orders authentication is not configured")
