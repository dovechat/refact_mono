from typing import Optional

from pydantic import BaseModel


class CrmSettingsRead(BaseModel):
    no_deal_action: str
    auto_create_contact: bool
    responsible_user_id: Optional[str] = None
    bitrix_client_id_set: bool = False
    bitrix_client_secret_set: bool = False

    model_config = {"from_attributes": True}


class CrmSettingsUpdate(BaseModel):
    no_deal_action: Optional[str] = None
    auto_create_contact: Optional[bool] = None
    responsible_user_id: Optional[str] = None
    bitrix_client_id: Optional[str] = None
    bitrix_client_secret: Optional[str] = None
