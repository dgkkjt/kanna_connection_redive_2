"""Route WebUI reads through multicq_send, on the Bot's own event loop."""

import asyncio
import time


async def authorized_notifications(events, user_id, can_receive):
    """Check live membership once per group with pending events in this poll."""
    allowed = {}
    for event in events:
        group_id = event["group_id"]
        if group_id is not None:
            if group_id not in allowed:
                allowed[group_id] = await can_receive(group_id, user_id)
            if not allowed[group_id]:
                continue
        yield event


class BotAccess:
    def __init__(self, get_bot, get_self_ids, multicq_send, logger, monitor_bot=None):
        self.get_bot = get_bot
        self.get_self_ids = get_self_ids
        self.multicq_send = multicq_send
        self.logger = logger
        self.monitor_bot = monitor_bot or (lambda group_id: None)
        self.loop = None
        self.timeout = 5
        self.member_list_ttl = 15
        self.group_info_ttl = 60
        self._pending = {}
        self._responses = {}
        self._semaphore = None

    def bind_loop(self, loop):
        # Called by Hoshino's startup hook, before the WebUI thread starts.
        self.loop = loop
        self._semaphore = asyncio.Semaphore(16)

    async def on_bot_loop(self, action, *, timeout=None):
        if self.loop is None or not self.loop.is_running():
            raise RuntimeError("Bot event loop is unavailable")
        if asyncio.get_running_loop() is self.loop:
            return await action()
        future = asyncio.run_coroutine_threadsafe(action(), self.loop)
        return await asyncio.wait_for(
            asyncio.wrap_future(future), self.timeout + 1 if timeout is None else timeout
        )

    def _cached_bot(self, group_id):
        # multicq_send has both a cache API and a legacy group_cache dictionary.
        cache = getattr(self.multicq_send, "cache", None)
        if cache is not None:
            return cache.get(str(group_id), "group")
        groups = self.multicq_send.group_cache
        return groups.get(str(group_id)) or groups.get(int(group_id))

    async def group(self, group_id):
        async def resolve():
            online = {str(self_id) for self_id in self.get_self_ids()}
            # Read the live in-memory cache, not its periodically saved JSON.
            candidates = (
                self._cached_bot(group_id),
                self.monitor_bot(group_id),
            )
            for candidate in candidates:
                if candidate and str(candidate) in online:
                    return {"group_id": group_id, "self_id": int(candidate)}
            # Same single-Bot fallback as multicq_send. Membership is still
            # checked through the Bot before granting access to an online group.
            if len(online) == 1:
                return {"group_id": group_id, "self_id": int(next(iter(online)))}
            return None

        return await self.on_bot_loop(resolve)

    async def _fetch(self, method, params):
        async def invoke():
            async with self._semaphore:
                return await getattr(self.get_bot(), method)(**params)

        try:
            # Include semaphore wait in the budget, not just the RPC itself.
            return await asyncio.wait_for(invoke(), self.timeout)
        except Exception as error:
            self.logger.warning(
                f"WebUI Bot read failed: method={method} "
                f"group={params.get('group_id')} bot={params.get('self_id')} "
                f"error={type(error).__name__}"
            )
            return None

    async def read(self, method, *, force=False, **params):
        async def read_on_bot_loop():
            key = (method, tuple(sorted(params.items())))
            ttl = {
                "get_group_member_list": self.member_list_ttl,
                "get_group_info": self.group_info_ttl,
            }.get(method, 0)
            cacheable = method in {"get_group_member_list", "get_group_info"}
            cached = self._responses.get(key)
            if cacheable and not force and cached and cached[0] > time.monotonic():
                return cached[1]

            async def fetch():
                try:
                    result = await self._fetch(method, params)
                    if cacheable and result is not None:
                        if len(self._responses) >= 256:
                            self._responses.pop(next(iter(self._responses)))
                        self._responses[key] = (
                            time.monotonic() + ttl, result
                        )
                    return result
                finally:
                    self._pending.pop(key, None)

            task = self._pending.get(key)
            if task is None:
                task = asyncio.create_task(fetch())
                self._pending[key] = task
            # Cancelling one browser request must not cancel other readers.
            return await asyncio.shield(task)

        return await self.on_bot_loop(read_on_bot_loop)
