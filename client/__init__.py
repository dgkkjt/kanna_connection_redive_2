import asyncio
from typing import Optional

from ..errorclass import NeedReLoginError

from .apiclient import BCRClient as pcrclient
from .apiclient import TWClient as tw_pcrclient
from .base import BaseClient, CrossLoopLock
from .bilbili_login import *
from .playerpref import decryptxml, decrypt_access_key
from .request import *
from .response import LoadIndexResponse


async def check_client(
    client: BaseClient, *, retry_delay: float = 0
) -> Optional[LoadIndexResponse]:
    for attempt in range(3):
        if attempt and retry_delay > 0:
            await asyncio.sleep(retry_delay)
        try:
            return await client.load_index()
        except NeedReLoginError:
            return None
        except Exception:
            pass
    return None
