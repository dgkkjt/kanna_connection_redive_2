import time
from datetime import datetime, timedelta, timezone
from typing import List, Optional, Union

from sqlalchemy import asc, delete, desc, insert, text, update
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.future import select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool
from sqlmodel import SQLModel, func

from ..basedata import FilePath, NoticeType
from .reconciliation import migrate as migrate_damage_reconciliation, encode
from .models import (
    Account,
    BattleEntryState,
    ArenaSetting,
    ClanBattleKPI,
    ClanBattleMember,
    CookieCache,
    DataBase,
    GrandDefenceCache,
    NoticeCache,
    PlayerUnit,
    RecordDao,
    REPORT_ID_BASE,
    RefreshAccount,
    SLDao,
    SupportUnit,
    WebAccount,
    WebNotificationEvent,
    WebNotificationSetting,
)


def pcr_date(timeStamp: int) -> datetime:
    now = datetime.fromtimestamp(timeStamp, tz=timezone(timedelta(hours=8)))
    if now.hour < 5:
        now -= timedelta(days=1)
    return now.replace(hour=5, minute=0, second=0, microsecond=0)  # 用5点做基准


class AmbiguousReport(ValueError):
    """An old second-based report number matches multiple rows."""


class SQALA:
    def __init__(self, url: str):
        self.url = f"sqlite+aiosqlite:///{url}"
        self.engine = create_async_engine(
            self.url,
            # Bot 和 WebUI 使用不同事件循环，避免连接池跨 loop 复用连接。
            poolclass=NullPool,
            echo=False,  # 关闭 SQL 日志减少内存
        )
        self.async_session = sessionmaker(
            self.engine, expire_on_commit=False, class_=AsyncSession
        )

    async def refresh(self, table: SQLModel, day: int, group_id: Optional[int] = 0):
        async with self.async_session() as session:
            async with session.begin():
                date = pcr_date(datetime.now().timestamp())
                time = date - timedelta(days=day)
                sql = delete(table).where(table.time < time.timestamp())
                if group_id:
                    sql = sql.filter(table.group_id == group_id)
                await session.execute(sql)

    async def create_all(self):
        async with self.engine.begin() as conn:
            await conn.run_sync(DataBase.metadata.create_all)
            await migrate_damage_reconciliation(conn)
            box_columns = await conn.execute(text("PRAGMA table_info(playerunit)"))
            if "platform" not in {column[1] for column in box_columns}:
                await conn.execute(text("ALTER TABLE playerunit ADD COLUMN platform INTEGER"))
                # Backfill only when the cached player identifies one bound platform.
                await conn.execute(text("""UPDATE playerunit SET platform=(
                    SELECT min(platform) FROM account WHERE user_id=playerunit.user_id
                    AND viewer_id=playerunit.pcrid HAVING count(DISTINCT platform)=1)"""))
            await conn.execute(text("""CREATE INDEX IF NOT EXISTS ix_playerunit_owner
                ON playerunit(user_id,platform,pcrid)"""))
            columns = {
                row[1]
                for row in (
                    await conn.execute(text("PRAGMA table_info(webnotificationsetting)"))
                ).fetchall()
            }
            migrations = {
                "event_types": (
                    "ALTER TABLE webnotificationsetting ADD COLUMN event_types "
                    "VARCHAR NOT NULL DEFAULT '[\"notice\", \"report\", \"monitor\", \"arena\", \"role\"]'"
                ),
                "quiet_start": (
                    "ALTER TABLE webnotificationsetting ADD COLUMN quiet_start "
                    "VARCHAR NOT NULL DEFAULT ''"
                ),
                "quiet_end": (
                    "ALTER TABLE webnotificationsetting ADD COLUMN quiet_end "
                    "VARCHAR NOT NULL DEFAULT ''"
                ),
            }
            for column, statement in migrations.items():
                if column not in columns:
                    await conn.execute(text(statement))

            # create_all skips existing tables, including newly declared indexes.
            # Upgrade existing local SQLite databases as well as new installs.
            for model in (Account, RecordDao, NoticeCache, ClanBattleMember):
                for index in model.__table__.indexes:
                    await conn.run_sync(
                        lambda connection, index=index: index.create(
                            connection, checkfirst=True
                        )
                    )

    # 账号部分
    async def query_account(self, user_id: int) -> List[Account]:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(Account).where(Account.user_id == user_id)
                )
                return result.scalars().all()

    async def add_account(self, user_id: int, account: dict):
        async with self.async_session() as session:
            async with session.begin():
                platform = account.get("platform")
                if platform is None:
                    update_values = {
                        key: value
                        for key, value in account.items()
                        if key not in {"id", "user_id"}
                    }
                    if not update_values:
                        return
                    await session.execute(
                        update(Account)
                        .where(Account.user_id == user_id)
                        .values(**update_values)
                    )
                    return
                result = await session.execute(
                    select(Account).where(
                        Account.user_id == user_id,
                        Account.platform == platform,
                    )
                )
                if result.scalars().first():
                    update_values = {
                        key: value
                        for key, value in account.items()
                        if key not in {"id", "user_id", "platform"}
                    }
                    await session.execute(
                        update(Account)
                        .where(
                            Account.user_id == user_id,
                            Account.platform == platform,
                        )
                        .values(**update_values)
                    )
                else:
                    insert_values = dict(account)
                    insert_values.pop("id", None)
                    insert_values["user_id"] = user_id
                    await session.execute(insert(Account).values(**insert_values))

    async def delete_account(self, user_id: int, platform: Optional[int] = None):
        filters = [Account.user_id == user_id]
        if platform is not None:
            filters.append(Account.platform == platform)
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(Account.refresh).where(*filters, Account.refresh.is_not(None))
                )
                refresh_accounts = set(result.scalars().all())
                await session.execute(delete(Account).where(*filters))
                for refresh_account in refresh_accounts:
                    result = await session.execute(
                        select(Account.id).where(
                            Account.refresh == refresh_account
                        )
                    )
                    if result.scalars().first() is None:
                        await session.execute(
                            delete(RefreshAccount).where(
                                RefreshAccount.account == refresh_account
                            )
                        )

    async def change_access(
        self, user_id: int, level: int, platform: Optional[int] = None
    ):
        async with self.async_session() as session:
            async with session.begin():
                sql = update(Account).where(Account.user_id == user_id)
                if platform is not None:
                    sql = sql.where(Account.platform == platform)
                await session.execute(
                    sql.values(allow_others=level)
                )

    async def query_refresh(self, account: str) -> RefreshAccount:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(RefreshAccount).where(RefreshAccount.account == account)
                )
                return result.scalar_one_or_none()

    async def add_refresh(self, account: RefreshAccount):
        async with self.async_session() as session:
            async with session.begin():
                await session.merge(account)

    # 会战部分
    async def add_record(self, dao_list: List[RecordDao]):
        async with self.async_session() as session:
            async with session.begin():
                session.add_all(dao_list)

    async def correct_local_total(self, group_id, realm, clan_id, battle_id, state):
        """Use only committed, uniquely matched reports from this full boss."""
        _, lap, boss, _ = state.kill
        async with self.async_session() as session, session.begin():
            records = (await session.execute(select(RecordDao).where(
                RecordDao.group_id == group_id, RecordDao.realm == realm,
                RecordDao.clan_id == clan_id, RecordDao.clan_battle_id == battle_id,
                RecordDao.lap == lap, RecordDao.boss == boss,
            ))).scalars().all()
            by_key = {(r.pcrid, r.lap, r.boss, r.time): r for r in records}
            if (len(by_key) != len(records) or by_key.keys() != state.hits.keys()
                    or len({(r.pcrid, r.server_battle_log_id) for r in records}) != len(records)):
                return None
            previous = 0
            for key, row in by_key.items():
                if row.raw_damage is None or row.server_battle_log_id is None:
                    return None
                if key != state.kill:
                    if row.raw_damage != state.hits[key] or row.damage != row.raw_damage:
                        return None
                    previous += row.raw_damage
            tail = by_key[state.kill]
            cap = state.max_hp - previous
            if (not 0 < cap <= min(tail.raw_damage, state.hits[state.kill])
                    or tail.correction_method or tail.damage != tail.raw_damage):
                return None
            evidence = dict(method="local_total", max_hp=state.max_hp,
                            previous_damage=previous, attack_count=len(records), remaining_hp=cap)
            tail.damage = cap
            tail.correction_method = "local_total"
            tail.correction_evidence = encode(evidence)
            tail.corrected_at = int(time.time())
            return evidence

    async def correct_kill_damage(self, group_id: int, caps: dict, evidence=None, battle_id=None,
                                  realm=None, clan_id=None):
        changed = False
        async with self.async_session() as session:
            async with session.begin():
                for (pcrid, lap, boss, timestamp), cap in caps.items():
                    result = await session.execute(
                        select(RecordDao).where(
                            RecordDao.group_id == group_id,
                            RecordDao.pcrid == pcrid,
                            RecordDao.lap == lap,
                            RecordDao.boss == boss,
                            RecordDao.time == timestamp,
                            RecordDao.clan_battle_id == battle_id,
                            RecordDao.realm == realm,
                            RecordDao.clan_id == clan_id,
                        )
                    )
                    records = result.scalars().all()
                    if (len(records) == 1 and records[0].damage > cap
                            and not records[0].correction_method):
                        changed = True
                        records[0].damage = cap
                        records[0].correction_method = "snapshot"
                        records[0].correction_evidence = encode((evidence or {}).get((pcrid, lap, boss, timestamp), {}))
                        records[0].corrected_at = int(time.time())
        return changed

    async def get_record_keys_at(self, group_id: int, timestamp: int) -> set:
        async with self.async_session() as session:
            result = await session.execute(
                select(RecordDao.pcrid, RecordDao.lap, RecordDao.boss, RecordDao.time).where(
                    RecordDao.group_id == group_id, RecordDao.time == timestamp
                )
            )
            return {tuple(row) for row in result.all()}

    async def get_history(self, id: int, group_id: int) -> Optional[RecordDao]:
        if not 0 <= id <= 2**63 - 1:
            return None
        match = (RecordDao.id == id - REPORT_ID_BASE if id >= REPORT_ID_BASE
                 else RecordDao.battle_log_id == id)
        async with self.async_session() as session:
            rows = (await session.execute(select(RecordDao).where(
                RecordDao.group_id == group_id, match
            ).limit(2))).scalars().all()
        if len(rows) > 1:
            raise AmbiguousReport("旧编号对应多条出刀，请刷新战报后使用新编号")
        return rows[0] if rows else None

    async def get_latest_time(self, group_id: int) -> int:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(func.max(RecordDao.time)).where(
                        RecordDao.group_id == group_id
                    )
                )
                return result.fetchone()[0] or 0

    async def get_player_records(
        self, pcrid: int, day: int, group_id: int
    ) -> List[RecordDao]:
        latest_time = await self.get_latest_time(group_id)
        async with self.async_session() as session:
            async with session.begin():
                date = pcr_date(latest_time)
                start_day = date - timedelta(days=day)
                result = await session.execute(
                    select(RecordDao)
                    .where(
                        RecordDao.time >= start_day.timestamp(),
                        RecordDao.time <= latest_time,
                        RecordDao.pcrid == pcrid,
                        RecordDao.group_id == group_id,
                    )
                    .order_by(asc(RecordDao.time))
                )
                return result.scalars().all()

    async def get_clan_day(self, group_id: int) -> int:
        latest_time = await self.get_latest_time(group_id)
        async with self.async_session() as session:
            async with session.begin():
                date = pcr_date(latest_time)
                start_day = date - timedelta(days=5)
                result = await session.execute(
                    select(func.min(RecordDao.time)).where(
                        RecordDao.time >= start_day.timestamp(),
                        RecordDao.time <= latest_time,
                        RecordDao.group_id == group_id,
                    )
                )
                time = result.fetchone()[0] or 0
                return (date.date() - pcr_date(time).date()).days + 1

    async def get_max_dao(self, group_id: int) -> int:
        day = await self.get_clan_day(group_id)
        return day * 3

    async def get_all_records(self, group_id: int) -> List[RecordDao]:
        latest_time = await self.get_latest_time(group_id)
        async with self.async_session() as session:
            async with session.begin():
                date = pcr_date(latest_time)
                start_day = date - timedelta(days=5)
                result = await session.execute(
                    select(RecordDao).where(
                        RecordDao.time >= start_day.timestamp(),
                        RecordDao.time <= latest_time,
                        RecordDao.group_id == group_id,
                    )
                )
                return result.scalars().all()

    async def get_day_rcords(self, timestamp: int, group_id: int) -> List[RecordDao]:
        date = pcr_date(timestamp)
        tomorrow = date + timedelta(days=1)
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(RecordDao).where(
                        RecordDao.time >= date.timestamp(),
                        RecordDao.time < tomorrow.timestamp(),
                        RecordDao.group_id == group_id,
                    )
                )
                return result.scalars().all()

    async def clanbattle_name2pcrid(self, group_id: int, name: str) -> List[int]:
        latest_time = await self.get_latest_time(group_id)
        date = pcr_date(latest_time)
        start_day = date - timedelta(days=5)
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(RecordDao.pcrid)
                    .where(
                        RecordDao.time >= start_day.timestamp(),
                        RecordDao.time <= latest_time,
                        RecordDao.name == name,
                        RecordDao.group_id == group_id,
                    )
                    .distinct()
                )
                return result.scalars().all()

    async def correct_dao(self, dao_id: int, flag: float, group_id: int, *, expected=None):
        record = expected or await self.get_history(dao_id, group_id)
        if not record:
            return False
        async with self.async_session() as session, session.begin():
            result = await session.execute(update(RecordDao).where(
                RecordDao.id == record.id, RecordDao.group_id == group_id,
                RecordDao.pcrid == record.pcrid, RecordDao.time == record.time,
            ).values(flag=flag))
            return result.rowcount == 1

    # 通知部分
    async def get_notice(
        self,
        item: int,
        group_id: int,
        boss: Optional[int] = None,
        lap: Optional[int] = None,
        user_id: Optional[int] = None,
    ) -> List[NoticeCache]:
        async with self.async_session() as session:
            async with session.begin():
                sql = select(NoticeCache).where(
                    NoticeCache.notice_type == item,
                    NoticeCache.group_id == group_id,
                    NoticeCache.time >= int(time.time()) - 24 * 3600,
                )
                if boss:
                    sql = sql.filter(NoticeCache.boss == boss)
                if lap:
                    sql = sql.filter(NoticeCache.lap <= lap)
                if user_id:
                    sql = sql.filter(NoticeCache.user_id == user_id)
                result = await session.execute(sql)
                return result.scalars().all()

    async def delete_notice(
        self,
        item: int,
        group_id: int,
        boss: Optional[int] = None,
        user_id: Optional[int] = None,
        lap: Optional[int] = None,
    ):
        async with self.async_session() as session:
            async with session.begin():
                sql = delete(NoticeCache).where(
                    NoticeCache.notice_type == item, NoticeCache.group_id == group_id
                )
                if boss:
                    sql = sql.filter(NoticeCache.boss == boss)
                if lap:
                    sql = sql.filter(NoticeCache.lap <= lap)
                if user_id:
                    sql = sql.filter(NoticeCache.user_id == user_id)
                await session.execute(sql)

    async def delete_single_notice(self, item, group_id, boss, user_id, lap, notice_id=None):
        filters = [NoticeCache.group_id == group_id, NoticeCache.notice_type == item,
                   NoticeCache.boss == boss, NoticeCache.user_id == user_id, NoticeCache.lap == lap]
        if notice_id is not None:
            filters.append(NoticeCache.id == notice_id)
        async with self.async_session() as session, session.begin():
            result = await session.execute(delete(NoticeCache).where(*filters))
            return result.rowcount > 0

    async def add_notice(self, notice: NoticeCache):
        if (notice.notice_type not in (0, 1, 2) or type(notice.boss) is not int
                or not 1 <= notice.boss <= 5):
            raise ValueError("无效通知类型或王号")
        async with self.async_session() as session:
            async with session.begin():
                notice.time = int(time.time())
                if notice.notice_type == NoticeType.subscribe.value:
                    if await self.get_notice(
                        notice.notice_type,
                        notice.group_id,
                        notice.boss,
                        user_id=notice.user_id,
                    ):
                        await session.execute(
                            update(NoticeCache)
                            .where(
                                NoticeCache.notice_type == notice.notice_type,
                                NoticeCache.group_id == notice.group_id,
                                NoticeCache.boss == notice.boss,
                                NoticeCache.user_id == notice.user_id,
                            )
                            .values(text=notice.text, lap=notice.lap)
                        )
                        return
                elif await self.get_notice(
                    notice.notice_type, notice.group_id, user_id=notice.user_id
                ):
                    await session.execute(
                        update(NoticeCache)
                        .where(
                            NoticeCache.notice_type == notice.notice_type,
                            NoticeCache.group_id == notice.group_id,
                            NoticeCache.user_id == notice.user_id,
                        )
                        .values(boss=notice.boss, text=notice.text, time=notice.time)
                    )
                    return

                await session.merge(notice)

    async def get_battle_entries(self, group_id: int) -> str:
        async with self.async_session() as session:
            row = await session.get(BattleEntryState, group_id)
            return row.state if row else ""

    async def save_battle_entries(self, group_id: int, state: str):
        async with self.async_session.begin() as session:
            await session.merge(BattleEntryState(group_id=group_id, state=state))

    async def add_sl(self, sl: SLDao, entry_state: Optional[str] = None) -> bool:
        day_start = int(pcr_date(sl.time).timestamp())
        insert_sl = sqlite_insert(SLDao).values(group_id=sl.group_id, user_id=sl.user_id, time=sl.time)
        statement = insert_sl.on_conflict_do_update(
            index_elements=["group_id", "user_id"],
            set_={"time": sl.time},
            where=func.coalesce(SLDao.time, 0) < day_start,
        )
        async with self.async_session.begin() as session:
            result = await session.execute(statement)
            if not result.rowcount:
                return False
            if entry_state is not None:
                await session.merge(BattleEntryState(group_id=sl.group_id, state=entry_state))
            return True

    async def check_sl(self, uid: int, group_id: int) -> bool:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(SLDao).where(
                        SLDao.user_id == uid,
                        SLDao.group_id == group_id,
                        SLDao.time >= pcr_date(datetime.now().timestamp()).timestamp(),
                    )
                )
                return bool(result.scalar_one_or_none())

    async def get_kpis(self, group_id: int) -> List[ClanBattleKPI]:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(ClanBattleKPI).where(ClanBattleKPI.group_id == group_id)
                )
                return result.scalars().all()

    async def add_kpi_special(self, kpi: ClanBattleKPI):
        async with self.async_session() as session:
            async with session.begin():
                kpi.time = int(time.time())
                await session.merge(kpi)

    async def delete_kpi(self, group_id: int, pcrid: Optional[int] = None):
        async with self.async_session() as session:
            async with session.begin():
                sql = delete(ClanBattleKPI).where(ClanBattleKPI.group_id == group_id)
                if pcrid:
                    sql = sql.filter(ClanBattleKPI.pcrid == pcrid)
                await session.execute(sql)

    # BOX部分
    async def refresh_player_units(self, unit_list: List[PlayerUnit], user_id: int, platform: int):
        for unit in unit_list:
            unit.platform = platform
        async with self.async_session() as session, session.begin():
            await session.execute(delete(PlayerUnit).where(
                PlayerUnit.user_id == user_id, PlayerUnit.platform == platform))
            session.add_all(unit_list)

    async def get_player_units(self, user_id: int, platform=None, *, supports=False) -> List[PlayerUnit]:
        async with self.async_session() as session:
            accounts = select(Account).where(Account.user_id == user_id)
            if platform is None:
                # QQ and older web clients expect the most recently refreshed BOX.
                accounts = accounts.join(PlayerUnit, (
                    (Account.user_id == PlayerUnit.user_id)
                    & (Account.platform == PlayerUnit.platform)
                    & (Account.viewer_id == PlayerUnit.pcrid)
                )).order_by(desc(PlayerUnit.id))
            else:
                accounts = accounts.where(Account.platform == platform).order_by(Account.id)
            account = (await session.execute(accounts.limit(1))).scalars().first()
            if not account or not account.viewer_id:
                return []
            sql = select(PlayerUnit).where(
                PlayerUnit.user_id == user_id, PlayerUnit.platform == account.platform,
                PlayerUnit.pcrid == account.viewer_id)
            if supports:
                sql = sql.where(PlayerUnit.support_position != 0)
            return (await session.execute(sql)).scalars().all()

    async def get_player_support_units(self, user_id: int, platform=None) -> List[PlayerUnit]:
        return await self.get_player_units(user_id, platform, supports=True)

    async def refresh_support_units(
        self, support_list: List[SupportUnit], group_id: int
    ):
        async with self.async_session() as session:
            async with session.begin():
                await session.execute(
                    delete(SupportUnit).where(SupportUnit.group_id == group_id)
                )
                session.add_all(support_list)

    async def get_support_units(self, group_id: int) -> List[SupportUnit]:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(SupportUnit).where(SupportUnit.group_id == group_id)
                )
                return result.scalars().all()

    # 成员部分
    async def add_member(self, member: ClanBattleMember):
        async with self.async_session() as session:
            async with session.begin():
                await session.merge(member)

    async def delete_member(self, group_id: int, user_id: int):
        async with self.async_session() as session:
            async with session.begin():
                await session.execute(
                    delete(ClanBattleMember).where(
                        ClanBattleMember.user_id == user_id,
                        ClanBattleMember.group_id == group_id,
                    )
                )

    async def get_group_member(self, group_id: int) -> List[ClanBattleMember]:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(ClanBattleMember).where(
                        ClanBattleMember.group_id == group_id
                    )
                )
                return result.scalars().all()

    async def get_member_group(self, user_id: int) -> List[ClanBattleMember]:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(ClanBattleMember).where(ClanBattleMember.user_id == user_id)
                )
                return result.scalars().all()

    async def get_clan_member(
        self, group_id: int, user_id: int
    ) -> Optional[ClanBattleMember]:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(ClanBattleMember).where(
                        ClanBattleMember.group_id == group_id,
                        ClanBattleMember.user_id == user_id,
                    )
                )
                return result.scalar_one_or_none()

    async def update_clan_member_role(
        self, group_id: int, user_id: int, priority: int, group_name: str
    ):
        async with self.async_session() as session:
            async with session.begin():
                await session.merge(
                    ClanBattleMember(
                        group_id=group_id,
                        user_id=user_id,
                        group_name=group_name,
                        priority=priority,
                    )
                )

    # 竞技场设置
    async def init_jjc_setting(self, user_setting: ArenaSetting):
        async with self.async_session() as session:
            async with session.begin():
                if not await self.get_jjc_setting(user_setting.user_id):
                    session.add(user_setting)

    async def get_jjc_setting(self, user_id: int) -> Union[ArenaSetting, None]:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(ArenaSetting).where(ArenaSetting.user_id == user_id)
                )
                return result.scalar_one_or_none()

    async def update_jjc_setting(self, user_id: int, update_valuse: dict):
        async with self.async_session() as session:
            async with session.begin():
                await session.execute(
                    update(ArenaSetting)
                    .where(ArenaSetting.user_id == user_id)
                    .values(**update_valuse)
                )

    # 公主竞技场防守缓存

    async def add_grand_cache(self, historys: List[GrandDefenceCache]):
        if not historys:
            return
        async with self.async_session() as session:
            async with session.begin():
                for history in historys[::-1]:
                    await session.merge(history)

    async def query_grand_cache(self, pcrid: int, row: int) -> Union[int, None]:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(GrandDefenceCache.defence)
                    .where(
                        GrandDefenceCache.pcrid == pcrid, GrandDefenceCache.row == row
                    )
                    .order_by(desc(GrandDefenceCache.vs_time))
                )
                return int(result) if (result := result.scalars().first()) else result

    async def cache_latest_time(self, user_id: int) -> int:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(func.max(GrandDefenceCache.vs_time)).where(
                        GrandDefenceCache.user_id == user_id
                    )
                )
                return result.scalar_one_or_none() or 0

    # Web
    async def web_query_user(self, account) -> WebAccount:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(WebAccount).where(WebAccount.account == account)
                )
                return result.scalar_one_or_none()

    async def web_add_user(self, account: WebAccount):
        async with self.async_session() as session:
            async with session.begin():
                account.create_time = time.time()
                if user := await self.web_query_user(account.account):
                    account.priority = user.priority
                await session.merge(account)

    async def web_update_password(self, account: str, password: str):
        async with self.async_session() as session:
            async with session.begin():
                await session.execute(
                    update(WebAccount)
                    .where(WebAccount.account == account)
                    .values(password=password)
                )

    async def web_list_users(
        self, query: Optional[str] = None, limit: int = 200
    ) -> List[WebAccount]:
        async with self.async_session() as session:
            async with session.begin():
                sql = select(WebAccount).order_by(desc(WebAccount.create_time))
                if query:
                    sql = sql.where(WebAccount.account.contains(query))
                result = await session.execute(sql.limit(limit))
                return result.scalars().all()

    async def web_update_priority(self, account: str, priority: int):
        async with self.async_session() as session:
            async with session.begin():
                await session.execute(
                    update(WebAccount)
                    .where(WebAccount.account == account)
                    .values(priority=priority)
                )

    async def web_count_cookies(self, user_id: str) -> int:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(func.count(CookieCache.token)).where(
                        CookieCache.user_id == user_id
                    )
                )
                return result.scalar_one()

    async def web_delete_user(self, account: str):
        async with self.async_session() as session:
            async with session.begin():
                await session.execute(
                    delete(CookieCache).where(CookieCache.user_id == account)
                )
                if account.isdigit():
                    await session.execute(
                        delete(WebNotificationSetting).where(
                            WebNotificationSetting.user_id == int(account)
                        )
                    )
                    await session.execute(
                        delete(WebNotificationEvent).where(
                            WebNotificationEvent.user_id == int(account)
                        )
                    )
                await session.execute(
                    delete(WebAccount).where(WebAccount.account == account)
                )

    async def web_add_cookie(self, token: str, user_id: str):
        async with self.async_session() as session:
            async with session.begin():
                await session.merge(CookieCache(token=token, user_id=user_id))

    async def web_delete_cookie(
        self, token: Optional[str] = None, user_id: Optional[str] = None
    ):
        async with self.async_session() as session:
            async with session.begin():
                if not token and not user_id:
                    raise ValueError("需要指定token或者user")
                sql = delete(CookieCache)
                if token:
                    sql = sql.filter(CookieCache.token == token)
                if user_id:
                    sql = sql.filter(CookieCache.user_id == user_id)
                await session.execute(sql)

    async def web_delete_expired_cookies(self, max_age: int):
        async with self.async_session() as session:
            async with session.begin():
                await session.execute(
                    delete(CookieCache).where(
                        CookieCache.time < int(time.time()) - max_age
                    )
                )

    async def web_query_cookie(self, token: str) -> CookieCache:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(CookieCache).where(CookieCache.token == token)
                )
                return result.scalar_one_or_none()

    async def web_get_notification_setting(
        self, user_id: int
    ) -> Optional[WebNotificationSetting]:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(WebNotificationSetting).where(
                        WebNotificationSetting.user_id == user_id
                    )
                )
                return result.scalar_one_or_none()

    async def web_set_notification_setting(
        self, setting: WebNotificationSetting
    ):
        async with self.async_session() as session:
            async with session.begin():
                setting.update_time = int(time.time())
                await session.merge(setting)

    async def web_notification_subscribers(self, group_id, superusers):
        members = select(ClanBattleMember.user_id).where(ClanBattleMember.group_id == group_id)
        user = WebNotificationSetting.user_id
        async with self.async_session() as session:
            return (await session.execute(select(WebNotificationSetting).where(
                WebNotificationSetting.enabled.is_(True),
                user.in_(members) | user.in_(superusers),
            ))).scalars().all()

    async def web_add_notification_event(self, event: WebNotificationEvent):
        async with self.async_session() as session:
            async with session.begin():
                session.add(event)

    async def web_list_notification_events(
        self, user_id: int, after_id: int = 0, limit: int = 100
    ) -> List[WebNotificationEvent]:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(WebNotificationEvent)
                    .where(
                        WebNotificationEvent.user_id == user_id,
                        WebNotificationEvent.id > after_id,
                    )
                    .order_by(asc(WebNotificationEvent.id))
                    .limit(limit)
                )
                return result.scalars().all()

    async def query_accounts_by_users(self, user_ids: List[int]) -> List[Account]:
        if not user_ids:
            return []
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(Account).where(Account.user_id.in_(user_ids))
                )
                return result.scalars().all()

    async def get_all_clan_groups(self):
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(
                        ClanBattleMember.group_id,
                        func.max(ClanBattleMember.group_name),
                        func.count(ClanBattleMember.user_id),
                    ).group_by(ClanBattleMember.group_id)
                )
                return result.all()

    async def web_notification_inbox(
        self, user_id: int, limit: int = 50
    ) -> List[WebNotificationEvent]:
        async with self.async_session() as session:
            async with session.begin():
                result = await session.execute(
                    select(WebNotificationEvent)
                    .where(WebNotificationEvent.user_id == user_id)
                    .order_by(desc(WebNotificationEvent.id))
                    .limit(limit)
                )
                return result.scalars().all()

    async def web_mark_notifications_read(
        self, user_id: int, event_id: Optional[int] = None
    ):
        async with self.async_session() as session:
            async with session.begin():
                sql = update(WebNotificationEvent).where(
                    WebNotificationEvent.user_id == user_id
                )
                if event_id is not None:
                    sql = sql.where(WebNotificationEvent.id == event_id)
                await session.execute(sql.values(read=True))

pcr_sqla = SQALA(str(FilePath.data.value / "data.db"))
