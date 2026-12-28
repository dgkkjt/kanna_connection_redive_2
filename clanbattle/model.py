import asyncio
import time
from time import time as unix_time
from collections import defaultdict
from dataclasses import dataclass
from typing import Dict, List

from loguru import logger

from ..basedata import ItemID, NoticeType, stage_dict
from ..client import (
    BaseClient,
    LoadIndexResponse,
)
from ..client.base import CrossLoopLock
from ..client.response import (
    BattleInfo,
    ClanBattleLogListResponse,
    ClanBattleTopResponse,
)
from ..database.dal import pcr_sqla
from ..database.models import Account, RecordDao
from ..errorclass import CancelledError, is_session_error
from ..login import query, run_group
from ..util.task_pool import PoolBase, PrioritizedQueryItemBase
from ..util.tools import anywhere_send
from ..util.auto_boss import clan_boss_info
from .base import find_item, format_bignum, format_precent
from .damage_correction import DamageCorrectionTracker, history_key
from .entry_tracker import EntryTracker
from .updates import notice_changed
from .reconciliation import damage_reconciler, realm_for
from ..database.reconciliation import encode


def account_owns_record(account, record):
    if not account.viewer_id or account.viewer_id != record.pcrid:
        return False
    if not record.realm:
        return True  # historical rows have no realm
    return record.realm == f"cn:{account.platform}" or (
        record.realm == f"tw:{str(account.viewer_id)[0]}" and account.platform == 2)


def estimate_carry_seconds(hp, raw_damage, start_time, battle_time):
    # Only normal 90s attacks earn carryover. A short carryover cannot earn more.
    if (not isinstance(hp, int) or not isinstance(raw_damage, int)
            or not 0 < hp <= raw_damage or start_time != 90
            or not isinstance(battle_time, int) or not 0 <= battle_time <= 90):
        return None
    # ceil(110 - elapsed * hp / damage), without floating-point rounding.
    return min(90, 110 - battle_time * hp // raw_damage)


@dataclass
class PendingReport:
    kill: bool
    since: float
    retry_after: float = 0


class ClanBattle:
    DETAIL_GRACE = 60
    DETAIL_TTL = 600
    RETRY_INTERVAL = 30

    def __init__(self, group_id: int) -> None:
        self.rank = 0  # 会战排名
        self.lap_num = 0  # 周目（会战周目，boss可能多一周目）
        self.loop_num = 0  # 循环编号
        self.error_count = 0  # 失败计数
        self.loop_check = 0  # 循环检查(时间戳)
        self.group_id = group_id
        self.clan_id = None
        self.notice_dao = []
        self.notice_tree = []
        self.notice_fighter = []
        self.notice_subscribe = []
        self.boss = [Boss(), Boss(), Boss(), Boss(), Boss()]
        self.clan_name = ""
        self.period = ""
        self.dao_update_time = 0  # 网页端更新标记
        self.damage_correction = DamageCorrectionTracker()
        self.entry_lock = CrossLoopLock()
        self.pending_reports = {}
        self.kill_checks = {}
        self.handled_kills = set()
        self.entries = EntryTracker('')
        self.saved_entry_state = self.entries.dump()

    async def init(self, client: BaseClient, user_id: int, bot_id: int) -> ClanBattleTopResponse:
        self.loop_num += 1
        self.client = client
        self.bot_id = bot_id
        self.user_id = user_id
        for attempt in range(4):
            try:
                home_index = await self.client.home_index()
                self.clan_id = home_index.user_clan.clan_id
                self.coin = await self.get_coin()
                clan_battle_top = await self.get_clanbattle_top()
                break
            except Exception:
                if attempt == 3:
                    raise

        self.clan_battle_id = clan_battle_top.clan_battle_id
        self.battle_period = clan_battle_top.period
        self.clan_name = clan_battle_top.user_clan.clan_name
        self.lap_num = clan_battle_top.lap_num
        self.period = clan_boss_info.lap2stage(self.lap_num)
        self.damage_correction.reset(clan_battle_top)
        self.members: Dict[int, str] = await self.all_member()
        self.dao_update_time = int(time.time())
        return clan_battle_top

    async def restore_entries(self, clan_battle_top):
        self.saved_entry_state = await pcr_sqla.get_battle_entries(self.group_id)
        self.entries = EntryTracker(
            f'{self.clan_id}:{self.clan_battle_id}',
            self.saved_entry_state,
        )
        for boss in clan_battle_top.boss_info or []:
            self.entries.sync_boss(boss)
        for history in sorted(clan_battle_top.damage_history or [], key=lambda h: h.create_time):
            self.entries.settle(history)
        await self.save_entries_if_changed()

    async def get_coin(self) -> int:
        load_index: LoadIndexResponse = await self.client.load_index()
        return find_item(load_index.item_list, ItemID.clanbattle_coin.value)

    async def get_clanbattle_top(self) -> ClanBattleTopResponse:
        try:
            return await self.client.clan_battle_top(self.clan_id, self.coin)
        except Exception:
            self.coin = await self.get_coin()  # 更新coin
            return await self.client.clan_battle_top(self.clan_id, self.coin)

    async def refresh_fighter_num(self, lap_num: int, order: int) -> int:
        boss = self.boss[order - 1]
        try:
            if boss.current_hp:
                reload_detail_info = await self.client.clan_battle_detail_info(
                    self.clan_id, self.clan_battle_id, lap_num, order
                )
                async with self.entry_lock:
                    added = self.entries.observe(order, lap_num, reload_detail_info.fighter_num, int(time.time()))
                    boss.fighter_num = len(self.entries.bosses.get(str(order), {}).get('entries', []))
                    return boss.fighter_num if added else 0
        except Exception:
            logger.exception('读取或保存进刀计时失败')
            return 0
        return 0  # 0不播报，没改变不报，改变了是0也不报

    async def get_battle_log(self, page: int) -> ClanBattleLogListResponse:
        response = await self.client.clan_battle_log(page, self.clan_battle_id)
        # Reserve the short cache admission window for actual recent reports.
        if page != 1 or (response.max_page or 1) == 1:
            damage_reconciler.offer_page(self, response)
        return response

    async def add_record(self, loop_num: int):
        # Only match attacks observed since this monitor started. Details can
        # arrive later, including after a newer attack has already been saved.
        now = time.monotonic()
        pending = {k: p for k, p in self.pending_reports.items() if p.retry_after <= now}
        if not pending:
            return {}
        for report in pending.values():
            if now - report.since >= self.DETAIL_GRACE:
                report.retry_after = now + self.RETRY_INTERVAL
        first = await self.get_battle_log(1)
        oldest = min(key[3] for key in pending)
        matched = defaultdict(dict)
        for page in range(first.max_page or 1, 0, -1):
            if loop_num != self.loop_num:
                raise CancelledError
            log = first if page == 1 else await self.get_battle_log(page)
            if not log.battle_list:
                break
            for hit in log.battle_list:
                key = (hit.target_viewer_id, hit.lap_num, hit.order_num, hit.battle_end_time)
                if key in pending:
                    matched[key][hit.battle_log_id] = hit
            if min(hit.battle_end_time for hit in log.battle_list) < oldest:
                break

        ambiguous = {key for key, hits in matched.items() if len(hits) > 1}
        tracker = self.damage_correction
        for key, hits in matched.items():
            cap = tracker.cap_for(key)
            if cap is not None and any(hit.total_damage < cap for hit in hits.values()):
                tracker.invalidate_keys([key])
        if ambiguous:
            tracker.invalidate_keys(ambiguous)
        rows, saved, timings = [], [], {}
        for key in sorted(matched, key=lambda k: k[3]):
            # Keep an ambiguous key atomic but isolate timeline errors across keys.
            batch = []
            try:
                for hit in matched[key].values():
                    if loop_num != self.loop_num:
                        raise CancelledError
                    row = await self.general_single_record(hit, hit.battle_end_time, key not in ambiguous)
                    batch.append(row)
                if key not in ambiguous:
                    if pending[key].kill:
                        row.flag = 1
                    timings[key] = (row.remain_time, row.battle_time, hit.total_damage)
            except CancelledError:
                raise
            except Exception as exc:
                logger.warning("群{}战报明细暂不可用，将重试：{}", self.group_id, type(exc).__name__)
                continue
            rows.extend(batch)
            saved.append(key)
        if loop_num != self.loop_num:
            raise CancelledError
        if rows:
            await pcr_sqla.add_record(rows)
            for key in saved:
                del self.pending_reports[key]
                tracker.pending_caps.pop(key, None)  # already applied at insert
            self.dao_update_time = max(int(time.time()), self.dao_update_time + 1)
        return timings

    async def resolve_kills(self):
        """Wait only for recoverable gaps. Revisit already saved tails after late inserts."""
        tracker = self.damage_correction
        now = time.monotonic()
        for key, deadline in list(self.kill_checks.items()):
            lap, boss = key[1:3]
            state = tracker.full_bosses.get((lap, boss))
            resolved = False
            if tracker.cap_for(key) is not None:
                resolved = key not in self.pending_reports
                if not resolved and now < deadline:
                    continue
            elif state and state.kill == key:
                if state.defeated and state.hits.keys().isdisjoint(self.pending_reports):
                    evidence = await pcr_sqla.correct_local_total(
                        self.group_id, realm_for(self.client), self.clan_id, self.clan_battle_id, state)
                    if evidence:
                        tracker.remember_local(key, evidence)
                        self.dao_update_time = max(int(time.time()), self.dao_update_time + 1)
                        resolved = True
                elif now < deadline:
                    continue
            if resolved or await damage_reconciler.enqueue(self, lap, boss, (key[0], key[3])):
                del self.kill_checks[key]
                tracker.full_bosses.pop((lap, boss), None)

    async def general_single_record(
        self, record: BattleInfo, time: int, allow_damage_correction: bool = True
    ) -> RecordDao:
        pcrid = record.target_viewer_id
        time_line = await self.client.time_line_report(
            pcrid, self.clan_battle_id, record.battle_log_id
        )
        temp_dict = {
            "group_id": self.group_id,
            "battle_log_id": time % 10000000,  # 这玩意居然会重复，受不了，直接取时间
            "name": record.user_name,
            "lap": record.lap_num,
            "boss": record.order_num,
            "damage": (
                self.damage_correction.record_damage(record)
                if allow_damage_correction else record.total_damage
            ),
            "time": time,
            "pcrid": pcrid,
            "realm": realm_for(self.client),
            "clan_id": self.clan_id,
            "raw_damage": record.total_damage,
            "clan_battle_id": self.clan_battle_id,
            "server_battle_log_id": record.battle_log_id,
            "remain_time": time_line.start_remain_time,
            "battle_time": time_line.battle_time,
            "flag": (
                1
                if time_line.battle_time < time_line.start_remain_time
                else (0.5 if time_line.start_remain_time < 90 else 0)
            ),
        }
        key = (pcrid, record.lap_num, record.order_num, time)
        evidence = (
            self.damage_correction.evidence.get(key)
            if allow_damage_correction and self.damage_correction.cap_for(key) is not None else None
        )
        if evidence:
            temp_dict.update(correction_method=evidence["method"], correction_evidence=encode(evidence),
                             corrected_at=int(unix_time()))
        for i, unit in enumerate(record.units):
            temp_dict[f"unit{i+1}"] = unit.unit_id
            temp_dict[f"unit{i+1}_level"] = unit.unit_level
            temp_dict[f"unit{i+1}_damage"] = unit.damage
            temp_dict[f"unit{i+1}_rarity"] = unit.unit_rarity
            temp_dict[f"unit{i+1}_rank"] = unit.promotion_level
            temp_dict[f"unit{i+1}_unique_equip"] = (
                unit.unique_equip_slot[0].enhancement_level
                if unit.unique_equip_slot
                else 0
            )
        return RecordDao(**temp_dict)

    async def notice_text(self, order: int, lap: int, item: int) -> str:
        if not (info := await pcr_sqla.get_notice(item, self.group_id, order, lap)):
            return ""

        # 清除需通知成员
        await pcr_sqla.delete_notice(item, self.group_id, order, lap=lap)
        notice_changed(self.group_id)

        if item == NoticeType.apply.value:
            return ""

        notice_users = " ".join([f"[CQ:at,qq={notice.user_id}]" for notice in info])

        if item == NoticeType.subscribe.value:
            return f"{notice_users}\n你们预约的{order}王出现了"
        if item == NoticeType.tree.value:
            return "以下成员将自动下树：\n" + notice_users

    async def send_notice(self, types: List[int]):
        if NoticeType.subscribe.value in types:
            await anywhere_send(
                "\n".join(self.notice_subscribe), self.group_id, self.bot_id
            )
            self.notice_subscribe.clear()
        if NoticeType.fighter.value in types:
            await anywhere_send(
                "\n".join(self.notice_fighter), self.group_id, self.bot_id
            )
            self.notice_fighter.clear()
        if NoticeType.dao.value in types:
            await anywhere_send(
                "\n".join(self.notice_dao[::-1]), self.group_id, self.bot_id
            )
            self.notice_dao.clear()
        if NoticeType.tree.value in types:
            await anywhere_send("\n".join(self.notice_tree), self.group_id, self.bot_id)
            self.notice_tree.clear()

    async def refresh_boss(self, clan_battle_top: ClanBattleTopResponse) -> bool:
        change = False
        # 获取当前血量,当前王数
        for i, boss in enumerate(self.boss):
            current_boss = clan_battle_top.boss_info[i]
            # 通知预约
            if current_boss.current_hp and (
                subscribe_text := await self.notice_text(
                    current_boss.order_num,
                    current_boss.lap_num,
                    NoticeType.subscribe.value,
                )
            ):
                self.notice_subscribe.append(subscribe_text)
                # 查看当前出刀人数
            if (
                current_boss.current_hp != boss.current_hp
                or current_boss.lap_num != boss.lap_num
            ):
                change = True
                async with self.entry_lock:
                    self.entries.sync_boss(current_boss)
                    boss.refresh(current_boss.current_hp, current_boss.lap_num,
                                 current_boss.order_num, current_boss.max_hp)
            if await self.refresh_fighter_num(
                current_boss.lap_num, current_boss.order_num
            ):
                self.notice_fighter.append(self.entries.describe(i + 1, int(time.time())))
        return change

    async def save_entries_if_changed(self):
        state = self.entries.dump()
        if state != self.saved_entry_state:
            try:
                await pcr_sqla.save_battle_entries(self.group_id, state)
            except Exception:
                logger.exception("进刀计时保存失败，将在下轮重试")
            else:
                self.saved_entry_state = state

    async def record_change(self, clan_battle_top: ClanBattleTopResponse, loop_num=None) -> bool:
        """Return whether this poll already fetched detailed reports for carryover."""
        if loop_num is None:
            loop_num = self.loop_num
        async with self.entry_lock:
            if loop_num != self.loop_num:
                raise CancelledError
            for history in sorted(clan_battle_top.damage_history or [], key=lambda h: h.create_time):
                self.entries.settle(history)
            await self.save_entries_if_changed()
            for order, boss in enumerate(self.boss, 1):
                boss.fighter_num = len(self.entries.bosses.get(str(order), {}).get('entries', []))
        if loop_num != self.loop_num:
            raise CancelledError
        histories = self.damage_correction.update(clan_battle_top)
        now = time.monotonic()
        for key, report in list(self.pending_reports.items()):
            if now - report.since >= self.DETAIL_TTL:
                self.damage_correction.invalidate_keys([key])
                del self.pending_reports[key]
                logger.warning("群{}战报明细超时，停止前台重试", self.group_id)
        needs_timing = False
        for history in histories:
            key = history_key(history)
            self.pending_reports.setdefault(key, PendingReport(history.kill, now))
            if history.kill:
                self.kill_checks[key] = now + self.DETAIL_GRACE
                self.handled_kills.add(key[1:3])
                state = self.damage_correction.full_bosses.get(key[1:3])
                if self.damage_correction.cap_for(key) is not None or (state and state.defeated):
                    needs_timing = True
        await damage_reconciler.observe(self, clan_battle_top, histories)
        timings = {}
        try:
            if needs_timing:
                timings = await self.add_record(loop_num)
            await self.resolve_kills()
        except CancelledError:
            raise
        except Exception:
            logger.exception("战报入库或尾刀校验失败，将在下轮重试")
        if loop_num != self.loop_num:
            raise CancelledError
        for history in histories:
            damage = self.damage_correction.history_damage(history)
            message = f"{history.name}对{history.lap_num}周目{history.order_num}王造成了{damage:,}点伤害"
            if damage < history.damage:
                message += f"（原始伤害{history.damage:,}，已扣除超量伤害）"
            if history.kill:
                message += "并击破"
                key = history_key(history)
                if key in timings:
                    start, elapsed, raw = timings[key]
                    seconds = estimate_carry_seconds(
                        self.damage_correction.cap_for(key), max(raw, history.damage), start, elapsed,
                    )
                    if seconds is not None:
                        message += f"，预计返秒{seconds}s"
            self.notice_dao.append(message + "。")
            # 通知挂树，清空申请出刀
            if history.kill:
                if offtree_text := await self.notice_text(
                    history.order_num, 0, NoticeType.tree.value
                ):
                    self.notice_tree.append(offtree_text)
                await self.notice_text(history.order_num, 0, NoticeType.apply.value)

        if histories:
            self.dao_update_time = max(int(time.time()), self.dao_update_time + 1)
        return needs_timing

    async def reconcile_damage(self):
        # A detailed report can become visible after top was fetched in the
        # previous iteration. Fix that already-saved row as well as new inserts.
        await self.resolve_kills()
        pending = dict(self.damage_correction.pending_caps)
        if pending:
            changed = await pcr_sqla.correct_kill_damage(
                self.group_id, pending, self.damage_correction.evidence, self.clan_battle_id,
                realm_for(self.client), self.clan_id,
            )
            if changed:
                self.dao_update_time = max(int(time.time()), self.dao_update_time + 1)
            for key, cap in pending.items():
                if self.damage_correction.pending_caps.get(key) == cap:
                    del self.damage_correction.pending_caps[key]

    async def all_member(self):
        clan = await self.client.clan_info(self.clan_id)
        return {player.viewer_id: player.name for player in clan.clan.members}

    def general_boss(self) -> str:
        return (
            "当前进度："
            + f"{self.period}面{stage_dict[self.period]}阶段\n"
            + "\n".join(boss.boss_info() + ('\n' + detail if (detail := self.entries.describe(i, int(time.time()))) else '')
                        for i, boss in enumerate(self.boss, 1))
        )


class Boss:
    def __init__(self) -> None:
        self.stage = 0
        self.order = 0
        self.max_hp = 0
        self.lap_num = 0
        self.stage_num = 0
        self.current_hp = 0
        self.fighter_num = 0

    def refresh(self, current_hp, lap_num, order, max_hp):
        self.current_hp = current_hp
        self.lap_num = lap_num
        self.order = order
        self.max_hp = max_hp
        self.stage = clan_boss_info.lap2stage(lap_num)
        self.stage_num = stage_dict[self.stage]

    def boss_info(self):
        msg = f"{self.lap_num}周目{self.order}王: "
        if self.current_hp:
            msg += f"HP: {format_bignum(self.current_hp)}/{format_bignum(self.max_hp)} {format_precent(self.current_hp/self.max_hp)}"
        else:
            msg += "无法挑战"
        return msg


@dataclass
class ClanbattleItem:
    clan_info: ClanBattle
    loop_num: int


class PrioritizedQueryItem(PrioritizedQueryItemBase):
    data: ClanbattleItem


class MonitorAlreadyRunning(Exception):
    pass


class ClanBattlePool(PoolBase):
    def __init__(self, max_num: int) -> None:
        super().__init__(max_num)
        self.monitors: Dict[int, ClanBattle] = {}
        self.monitor_locks = defaultdict(asyncio.Lock)

    async def start_monitor(self, group_id: int, account: Account, bot_id: int, *, replace=True) -> int:
        async with self.monitor_locks[group_id]:
            current = self.monitors.get(group_id)
            if not replace and current and current.loop_check:
                raise MonitorAlreadyRunning
            monitor = ClanBattle(group_id)
            if current:
                monitor.loop_num = current.loop_num

            async def initialize(force: bool):
                client = await query(account, force)
                return await monitor.init(client, account.user_id, bot_id)

            try:
                top = await asyncio.wait_for(initialize(False), 45)
            except Exception:
                top = await asyncio.wait_for(initialize(True), 45)
            # Serialize the handover with the previous monitor's SL and timer writes.
            if current:
                monitor.entry_lock = current.entry_lock
            async with monitor.entry_lock:
                await monitor.restore_entries(top)
                await damage_reconciler.register(monitor, top)
                if current:
                    current.loop_num += 1
                    current.loop_check = 0
                self.monitors[group_id] = monitor
            monitor.loop_check = time.time()
            run_group[group_id] = bot_id
            await self.add_task(
                PrioritizedQueryItem(data=ClanbattleItem(monitor, monitor.loop_num))
            )
            return monitor.loop_num

    async def stop_monitor(self, group_id: int, owner_id=None, *, expected=None) -> bool:
        async with self.monitor_locks[group_id]:
            current = self.monitors.get(group_id)
            if not current or not current.loop_check:
                return False
            if expected is not None and expected is not current:
                return False
            if owner_id is not None and owner_id != current.user_id:
                raise PermissionError
            current.loop_num += 1
            current.loop_check = 0
            current.dao_update_time = max(int(time.time()), current.dao_update_time + 1)
            if run_group.get(group_id) == current.bot_id:
                run_group.pop(group_id, None)
            return True

    async def do_single(self, item: PrioritizedQueryItem):
        clan_info = item.data.clan_info
        loop_num = item.data.loop_num
        if loop_num != clan_info.loop_num:
            return
        started_at = time.monotonic()
        clan_info.loop_check = time.time()
        try:
            await self._poll(clan_info, loop_num)
            clan_info.error_count = 0
        except CancelledError:
            return
        except Exception as error:
            if loop_num != clan_info.loop_num:
                return
            clan_info.error_count += 1
            logger.warning(f"会战群{clan_info.group_id}轮询失败：{type(error).__name__}")
            if is_session_error(error):
                if await self.stop_monitor(clan_info.group_id, expected=clan_info):
                    await anywhere_send(
                        "当前账号登录状态已失效，出刀监控已退出", clan_info.group_id, clan_info.bot_id
                    )
        finally:
            if loop_num == clan_info.loop_num:
                elapsed = int(time.monotonic() - started_at)
                asyncio.create_task(self._queue_next_round(item, elapsed))

    async def _queue_next_round(self, item: PrioritizedQueryItem, elapsed: int):
        clan_info = item.data.clan_info
        if clan_info.error_count >= 3:
            await asyncio.sleep(min(120, 10 * clan_info.error_count))
        else:
            await self.auto_sleep(elapsed, True, f"会战群{clan_info.group_id}")
        if item.data.loop_num == clan_info.loop_num:
            await self.add_task(item)

    async def _poll(self, clan_info: ClanBattle, loop_num: int):
        clan_battle_top = await clan_info.get_clanbattle_top()
        if loop_num != clan_info.loop_num:
            raise CancelledError
        clan_info.lap_num = clan_battle_top.lap_num
        clan_info.rank = clan_battle_top.period_rank

        lap = clan_battle_top.lap_num
        if lap and clan_info.period < (stage := clan_boss_info.lap2stage(lap)):
            await anywhere_send(
                f"会战阶段从{clan_info.period}面到了{stage}面，请注意轴的切换喵",
                clan_info.group_id,
                clan_info.bot_id,
            )
            clan_info.period = stage

        await clan_info.refresh_boss(clan_battle_top)
        if loop_num != clan_info.loop_num:
            raise CancelledError
        await clan_info.send_notice(
            [NoticeType.subscribe.value, NoticeType.fighter.value]
        )
        # Damage histories can change even when a snapshot's HP does not.
        fetched = await clan_info.record_change(clan_battle_top, loop_num)
        if loop_num != clan_info.loop_num:
            raise CancelledError
        await clan_info.send_notice([NoticeType.dao.value, NoticeType.tree.value])
        if loop_num != clan_info.loop_num:
            raise CancelledError
        if not fetched:
            await clan_info.add_record(loop_num)
        await clan_info.reconcile_damage()
