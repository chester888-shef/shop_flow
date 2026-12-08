from pydantic import BaseModel, Field
from uuid import UUID

class AuthorizePaymentPayload(BaseModel):
    order_id: int = Field(gt=0)
    operation_id: UUID
    amount_minor: int = Field(gt=0)

