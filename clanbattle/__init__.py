from copy import deepcopy
import re
import time

import nonebot
from hoshino import Service, priv
from hoshino.typing import CQEvent, HoshinoBot
from loguru import logger

from ..basedata import NoticeType
from ..database.dal import pcr_sqla, Account, RecordDao, AmbiguousReport
from .updates import notice_changed, report_changed
from ..database.models import ClanBattleKPI, NoticeCache, SLDao
from ..setting import ClientSetting
from ..util.auto_boss import clan_boss_info
from ..util.decorator import check_account_qqid, check_priv_adimin
from .base import (
    format_time,
    get_cbreport,
    get_plyerreport,
    get_stat,
    dao_detial,
    day_report,
    cuidao,
    get_kpireport,
    clanbattle_report,
)

from .kpi import kpi_report
from .model import ClanBattlePool, account_owns_record
from .reconciliation import damage_reconciler
from ..util.tools import anywhere_send

help_text = """
* “+” 表示空格
【出刀监控】机器人登录账号，监视出刀情况并记录
【整王校验 + 周目 + 王号】管理员重新校验已击破的王，例如 整王校验 27 5
【催刀】栞栞谁没出满三刀
【当前战报】本期会战出刀情况
【我的战报 + 游戏名称】 栞栞个人出刀情况
【今日战报 + 游戏名称】 栞栞今日个人出刀情况
【昨日战报 + 游戏名称】 栞栞昨日个人出刀情况
【出刀详情 + 出刀编号】 栞栞你这刀怎么出的（出刀编号可以通过查看个人战报获得）
【今日出刀】今日出刀情况
【昨日出刀】昨日出刀情况
【启用肃正协议】仅限管理员，清空本群出刀记录，执行前请备份
【状态】查看当前进度
【预约表】栞栞谁预约了
【预约 + 数字 + （周目）+ （留言） 】预约boss, 周目和留言可不写，默认当前周目
【取消预约 + （数字）】取消预约
【清空预约 + （数字）】（仅）管理，清空预约
【查树】栞栞树上有几个人
【下树】寄，掉刀了
【挂树 + 数字】失误了, 寄
【sl】记录SL并结束最早一条进刀计时；多个Boss同时有人进刀时请用sl1～sl5指定Boss
【sl?】栞栞今天有没有用过sl
【申请出刀 + 数字 + （留言） 】 申请打boss，boss死亡自动清空
【取消申请】 模拟10次挂10次，老子不打了
【清空申请】（仅）管理，清空预约
【修正出刀 + 出刀编号 + (完整刀|尾刀|补偿)】本人或管理员可修正错误刀（出刀编号可以通过查看个人战报获得）
【会战KPI】查看等效出刀数
【kpi调整 + 游戏id + 补正】给某个玩家额外的kpi点数，可正可负
【管理】清空kpi 删除所有kpi补正
【管理】删除kpi + 游戏id 删除特定补正
""".strip()

async def member_name(bot, group_id, user_id):
    try:
        info = await bot.get_group_member_info(group_id=group_id, user_id=user_id)
        return info.get("card") or info.get("nickname") or str(user_id)
    except Exception:
        return str(user_id)


clanbattle_pool = ClanBattlePool(ClientSetting.clanbattle_max.value)
clanbattle_info = clanbattle_pool.monitors


@nonebot.on_startup
async def start_damage_reconciliation():
    damage_reconciler.start()

sv = Service(
    name="自动报刀2",  # 功能名
    visible=True,  # 可见性
    enable_on_default=True,  # 默认启用
    help_=help_text,  # 帮助说明
)


@sv.on_fullmatch("自动报刀帮助")
async def clanbattle_help(bot: HoshinoBot, ev: CQEvent):
    await bot.send(ev, help_text)


@sv.on_prefix("出刀监控")
@check_account_qqid
async def clanbattle_monitor(
    bot: HoshinoBot, ev: CQEvent, account: Account, qq_id: int
):

    group_id = ev.group_id

    await bot.send(ev, f"正在登录账号，请耐心等待，当前监控玩家为{account.name}")

    try:
        loop_num = await clanbattle_pool.start_monitor(group_id, account, ev.self_id)
    except Exception as error:
        logger.warning(f"会战群{group_id}启动失败：{type(error).__name__}")
        await bot.send(ev, "启动监控失败，请检查绑定账号后重试。")
        return

    await bot.send(
        ev,
        f"开始监控中, 可以发送【取消出刀监控】或者顶号退出\n#监控编号HN000{loop_num}",
    )


@sv.on_rex(r"^整王校验\s+([1-9]\d{0,4})\s+([1-5])$")
@check_priv_adimin(False)
async def recheck_boss(bot: HoshinoBot, ev: CQEvent, qq_id: int):
    clan = clanbattle_info.get(ev.group_id)
    if not clan or not clan.loop_check:
        await bot.send(ev, "请先开启出刀监控")
        return
    lap, order = map(int, ev["match"].groups())
    boss = clan.boss[order - 1]
    if lap > boss.lap_num or (lap == boss.lap_num and boss.current_hp != 0):
        await bot.send(ev, "只能校验本期已经击破的王")
        return
    if await damage_reconciler.enqueue(clan, lap, order, manual=True):
        await bot.send(ev, f"已提交{lap}周目{order}王校验，证据完整时将更新战报。")
    else:
        await bot.send(ev, "校验队列已满，请稍后重试。")


@sv.on_fullmatch("取消出刀监控")
async def delete_monitor(bot: HoshinoBot, ev: CQEvent):
    owner_id = None if priv.check_priv(ev, priv.ADMIN) else ev.user_id
    try:
        stopped = await clanbattle_pool.stop_monitor(ev.group_id, owner_id)
    except PermissionError:
        await bot.send(ev, "你不是监控人或者管理")
        return
    await bot.send(
        ev, "出刀监控已关闭" if stopped else "本群没有运行中的出刀监控"
    )


@sv.on_fullmatch("状态")
async def daostate(bot: HoshinoBot, ev: CQEvent):
    group_id = ev.group_id
    if group_id not in clanbattle_info:
        await bot.send(ev, "未查询到本群当前进度，请开启出刀监控")
        return

    clan_info = clanbattle_info[group_id]
    now = time.time()
    msg = f"当前排名：{clan_info.rank}\n监控状态："
    if clan_info.loop_check:
        msg += "开启"
        try:
            member_info = await bot.get_group_member_info(
                group_id=group_id, user_id=clan_info.user_id
            )
            username = member_info["card"] or member_info["nickname"]
        except Exception:
            username = "桥本环奈"
        msg += f"\n监控人为：{username}"
        msg += "(高占用)" if now - clan_info.loop_check > 30 else ""
    else:
        msg += "关闭"
    msg += "\n" + clan_info.general_boss()
    await bot.send(ev, msg)

    msg = ""
    for i in range(1, 5 + 1):
        apply_info = await pcr_sqla.get_notice(NoticeType.apply.value, group_id, i)
        tree_info = await pcr_sqla.get_notice(NoticeType.tree.value, group_id, i)
        if apply_info or tree_info:
            msg += f"========={i}王=========\n"
            if apply_info:
                msg += f"当前有{len(apply_info)}人申请挑战boss\n"
                for idx, info in enumerate(apply_info):
                    name = await member_name(bot, group_id, info.user_id)
                    msg += f"->{idx+1}：{name} {info.text} 已过去{format_time(now - info.time)}\n"
            if tree_info:
                msg += f"当前有{len(tree_info)}人在树上\n"
                for jdx, player in enumerate(tree_info):
                    name = await member_name(bot, ev.group_id, player.user_id)
                    msg += f"->{jdx+1}：{name} {player.text} 已过去{format_time(now - player.time)}\n"
                    
    if msg:
        await bot.send(ev, msg.strip())


@sv.on_rex(r"^预约\s?(\d)(\s\d+)?(\s\S*)?$")
async def subscirbe(bot: HoshinoBot, ev: CQEvent):
    match = ev["match"]
    boss = int(match.group(1))
    lap = int(match.group(2)[1:]) if match.group(2) else 0

    if boss > 5 or boss < 1:
        await bot.send(ev, "不约，滚")
        return

    text = text[1:] if (text := match.group(3)) else ""
    await pcr_sqla.add_notice(
        NoticeCache(
            group_id=ev.group_id,
            notice_type=NoticeType.subscribe.value,
            user_id=ev.user_id,
            boss=boss,
            lap=lap,
            text=text,
        )
    )
    notice_changed(ev.group_id)
    await bot.send(ev, "预约成功", at_sender=True)


@sv.on_fullmatch("预约表", only_to_me=False)
async def formsubscribe(bot: HoshinoBot, ev: CQEvent):
    group_id = ev.group_id
    FormSubscribe = ""
    subscribers = []
    for boss in range(1, 5 + 1):
        if info := await pcr_sqla.get_notice(
            NoticeType.subscribe.value, group_id, boss
        ):
            for player in info:
                lap = f"第{player.lap}周目" if player.lap else "当前周目"
                name = await member_name(bot, ev.group_id, player.user_id)
                msg = (f"{name}:{player.text}" if player.text else name) + f" {lap}"
                subscribers.append(msg)
        if subscribers:
            FormSubscribe += f"\n========={boss}王=========\n" + "\n".join(subscribers)
            subscribers.clear()

    await bot.send(
        ev, f"当前预约列表{FormSubscribe}" if FormSubscribe else "无人预约呢喵"
    )


@sv.on_rex(r"^取消预约\s?(\d)$")
@check_priv_adimin()
async def cancelsubscirbe(bot: HoshinoBot, ev: CQEvent, qq_id: int):
    boss = int(ev["match"].group(1))

    if boss > 5 or boss < 1:
        await bot.send(ev, "爬爬")
        return

    await pcr_sqla.delete_notice(NoticeType.subscribe.value, ev.group_id, boss, qq_id)
    notice_changed(ev.group_id)
    await bot.send(ev, "取消成功", at_sender=True)


@sv.on_rex(r"^清空预约\s?(\d)$")
@check_priv_adimin(False)
async def cleansubscirbe(bot: HoshinoBot, ev: CQEvent, qq_id: int):

    boss = int(ev["match"].group(1))
    if boss > 5 or boss < 1:
        await bot.send(ev, "爬爬")
        return

    await pcr_sqla.delete_notice(NoticeType.subscribe.value, ev.group_id, boss)
    notice_changed(ev.group_id)
    await bot.send(ev, "清除成功", at_sender=True)


@sv.on_rex(r"^[sS][lL]\s*([1-5])?$")
@check_priv_adimin()
async def addsl(bot: HoshinoBot, ev: CQEvent, qq_id: int):
    try:
        message = await record_sl(ev.group_id, qq_id, int(ev["match"].group(1) or 0))
    except ValueError as exc:
        message = str(exc)
    await bot.send(ev, message, at_sender=True)


async def record_sl(group_id, qq_id, specified=0, *, legacy_web=False):
    clan = clanbattle_info.get(group_id)
    sl = SLDao(group_id=group_id, user_id=qq_id, time=int(time.time()))
    ended_boss = None
    if clan is None or not clan.loop_check:
        added = await pcr_sqla.add_sl(sl)
    else:
        async with clan.entry_lock:
            if clan is not clanbattle_info.get(group_id) or not clan.loop_check:
                raise ValueError('监控状态已改变，SL尚未记录，请重试。')
            active = clan.entries.active_bosses()
            # Older web forms always post a boss (default 1), even without a timer.
            if legacy_web and len(active) <= 1:
                specified = 0
            if not specified and len(active) > 1:
                raise ValueError('当前有多个Boss正在进刀，请发送 sl1～sl5 指定Boss')
            boss = int(specified) if specified else next(iter(active), None)
            if specified and boss not in active:
                raise ValueError(f'{boss}王没有待结束的进刀，请核对Boss编号；SL尚未记录。')
            if boss is None:
                added = await pcr_sqla.add_sl(sl)
            else:
                updated = deepcopy(clan.entries)
                updated.finish(boss)
                state = updated.dump()
                added = await pcr_sqla.add_sl(sl, state)
                if added:
                    clan.entries = updated
                    clan.saved_entry_state = state
                    clan.boss[boss - 1].fighter_num = len(updated.bosses[str(boss)]['entries'])
                    ended_boss = boss
    if not added:
        raise ValueError('今天已经SL过了')
    message = 'SL已记录'
    if ended_boss is not None:
        message += f'，已结束{ended_boss}王最早一条进刀计时'
    notice_changed(group_id)
    return message


@sv.on_fullmatch(("sl?", "SL?", "sl？", "SL？"))
@check_priv_adimin()
async def issl(bot: HoshinoBot, ev: CQEvent, qq_id: int):
    if await pcr_sqla.check_sl(qq_id, ev.group_id):
        await bot.send(ev, "今天已经SL过了", at_sender=True)
    else:
        await bot.send(ev, "今天还没有使用过SL", at_sender=True)


@sv.on_rex(r"^(上|挂)树\s?([1-5])(?!\d)\s?(.+)?$")
@check_priv_adimin()
async def climbtree(bot: HoshinoBot, ev: CQEvent, qq_id: int):
    match: re.Match = ev["match"]
    boss = int(match[2])
    text = match[3] or " "
    await pcr_sqla.add_notice(
        NoticeCache(
            group_id=ev.group_id,
            notice_type=NoticeType.tree.value,
            user_id=qq_id,
            boss=boss,
            text=text,
        )
    )
    notice_changed(ev.group_id)
    await bot.send(ev, "上树成功", at_sender=True)


@sv.on_fullmatch("下树")
@check_priv_adimin()
async def offtree(bot: HoshinoBot, ev: CQEvent, qq_id: int):
    await pcr_sqla.delete_notice(NoticeType.tree.value, ev.group_id, user_id=qq_id)
    notice_changed(ev.group_id)
    await bot.send(ev, "下树成功", at_sender=True)


@sv.on_fullmatch("查树")
async def checktree(bot: HoshinoBot, ev: CQEvent):
    reply = ""
    for i in range(1, 5 + 1):
        if info := await pcr_sqla.get_notice(NoticeType.tree.value, ev.group_id, i):
            reply += f"{i}王树上目前有{len(info)}人\n"
            for i, player in enumerate(info):
                name = await member_name(bot, ev.group_id, player.user_id)
                reply += f'->{i+1}：{name} {player.text} 已过去{format_time(time.time() - player.time)}\n'
    await bot.send(ev, reply or "目前树上空空如也")


@sv.on_rex(r"^申请出刀\s?([1-5])(?!\d)\s?(\S+)?$")
@check_priv_adimin()
async def apply(bot: HoshinoBot, ev: CQEvent, qq_id: int):

    match: re.Match = ev["match"]
    boss = int(match[1])
    text = match[2] or ""
    now = time.time()
    await pcr_sqla.add_notice(
        NoticeCache(
            group_id=ev.group_id,
            notice_type=NoticeType.apply.value,
            user_id=qq_id,
            boss=boss,
            text=text,
        )
    )
    notice_changed(ev.group_id)
    await bot.send(ev, "申请成功", at_sender=True)
    msg = ""
    apply_info = await pcr_sqla.get_notice(
        NoticeType.apply.value, ev.group_id, boss
    )
    msg += f"========={boss}王=========\n"
    msg += f"当前有{len(apply_info)}人申请挑战boss\n"
    for i, info in enumerate(apply_info):
        name = await member_name(bot, ev.group_id, info.user_id)
        msg += f"->{i+1}：{name} {info.text} 已过去{format_time(now - info.time)}\n"
    await bot.send(ev, msg.strip())


@sv.on_prefix("取消申请")
@check_priv_adimin()
async def cancel_apply(bot: HoshinoBot, ev: CQEvent, qq_id: int):

    await pcr_sqla.delete_notice(NoticeType.apply.value, ev.group_id, user_id=qq_id)
    notice_changed(ev.group_id)
    await bot.send(ev, "取消成功", at_sender=True)


@sv.on_fullmatch("清空申请")
@check_priv_adimin(False)
async def clear_apply(bot: HoshinoBot, ev: CQEvent, qq_id: int):
    await pcr_sqla.delete_notice(NoticeType.apply.value, ev.group_id)
    notice_changed(ev.group_id)
    await bot.send(ev, "清空成功", at_sender=True)


@sv.on_fullmatch("今日出刀", "昨日出刀")
async def dao_state(bot: HoshinoBot, ev: CQEvent):
    group_id = ev.group_id
    members = {}
    if group_id not in clanbattle_info:
        await bot.send(ev, "未开启出刀监控,不显示没出刀的人")
    else:
        members = clanbattle_info[group_id].members
    data = (
        await pcr_sqla.get_day_rcords(int(time.time()), group_id)
        if "今日" in ev.raw_message
        else await pcr_sqla.get_day_rcords(int(time.time()) - 3600 * 24, group_id)
    )
    await bot.send(ev, await get_stat(await day_report(data, members)))


@sv.on_fullmatch("启用肃正协议")
@check_priv_adimin(False)
async def kill_all(bot: HoshinoBot, ev: CQEvent, qq_id: int):
    await pcr_sqla.refresh(RecordDao, -1, ev.group_id)
    report_changed(ev.group_id)
    await bot.send(
        ev,
        "[WARNING]肃正协议将清理一切事物（不分敌我），期间出现任何报错均为正常现象，事后请重新开启出刀监控",
    )


@sv.on_fullmatch("当前战报")
async def get_report(bot: HoshinoBot, ev: CQEvent):
    if not (data := await pcr_sqla.get_all_records(ev.group_id)):
        await bot.send(ev, "数据库为空，请确保开启出刀监控")
        return
    players, all_damage, all_score = clanbattle_report(
        data, await pcr_sqla.get_max_dao(ev.group_id)
    )
    await bot.send(ev, await get_cbreport(players, all_damage, all_score))


@sv.on_prefix("今日战报", "昨日战报", "我的战报")
async def player_report(bot: HoshinoBot, ev: CQEvent):
    name: str = ev.message.extract_plain_text().strip()
    if (preid := ev.prefix[:2]) == "今日":
        day = 0
    elif preid == "昨日":
        day = 1
    else:
        day = 5
    data = None
    if name.isdigit():
        data = await pcr_sqla.get_player_records(int(name), day, ev.group_id)
    if not data:
        members = await pcr_sqla.clanbattle_name2pcrid(ev.group_id, name)
        if not members:
            await bot.send(ev, "昵称错误")
            return
        if len(members) != 1:
            await bot.send(
                ev,
                "出现重名，请使用id查询，以下是可能id"
                + "\n".join([str(x) for x in members[:3]]),
            )
            return
        pcrid = members[0]
        data = await pcr_sqla.get_player_records(pcrid, day, ev.group_id)

    if not data:
        await bot.send(ev, "数据库为空，请确保开启出刀监控或使用正确的角色名")
        return
    await bot.send(ev, await get_plyerreport(data))


@sv.on_prefix("出刀详情")
async def single_player_report(bot: HoshinoBot, ev: CQEvent):
    number = ev.message.extract_plain_text().strip()
    if not re.fullmatch(r"[0-9]{1,18}", number):
        await bot.send(ev, "请输入正确的出刀编号")
        return
    try:
        info = await pcr_sqla.get_history(int(number), ev.group_id)
    except AmbiguousReport as exc:
        await bot.send(ev, str(exc))
        return
    await bot.send(ev, await dao_detial(info) if info else "请检查你的出刀编号是否正确。")


@sv.on_rex(r"修正出刀\s?(\d+)\s?(完整刀|尾刀|补偿)")
async def correct_dao(bot: HoshinoBot, ev: CQEvent):
    info: re.Match = ev["match"]
    if len(info[1]) > 18:
        await bot.send(ev, "出刀编号无效")
        return
    try:
        record = await pcr_sqla.get_history(int(info[1]), ev.group_id)
    except AmbiguousReport as exc:
        await bot.send(ev, str(exc))
        return
    if not record:
        await bot.send(ev, "找不到该出刀记录")
        return
    if not priv.check_priv(ev, priv.ADMIN):
        accounts = await pcr_sqla.query_account(ev.user_id)
        if not any(account_owns_record(a, record) for a in accounts):
            await bot.send(ev, "只能修正自己的出刀记录")
            return
    flag = {"完整刀": 0, "尾刀": 1, "补偿": 0.5}[info[2]]
    if await pcr_sqla.correct_dao(record.public_id, flag, ev.group_id, expected=record):
        report_changed(ev.group_id)
        await bot.send(ev, "修改成功")
    else:
        await bot.send(ev, "请检查你输入了正确的出刀编号")


@sv.on_fullmatch("催刀")
async def nei_gui(bot: HoshinoBot, ev: CQEvent):
    group_id = ev.group_id
    members = {}
    if group_id not in clanbattle_info:
        await bot.send(ev, "未开启出刀监控,不显示没出刀的人")
    else:
        members = clanbattle_info[group_id].members
    if not (data := await pcr_sqla.get_day_rcords(int(time.time()), ev.group_id)):
        await bot.send(ev, "数据库为空，请确保开启出刀监控")
        return
    await bot.send(ev, cuidao(await day_report(data, members)))


@sv.on_fullmatch("会战KPI", "会战kpi")
async def get_kpi(bot: HoshinoBot, ev: CQEvent):
    if not (data := await pcr_sqla.get_all_records(ev.group_id)):
        await bot.send(ev, "数据库为空，请确保开启出刀监控")
        return
    img = await get_kpireport(kpi_report(data, await pcr_sqla.get_kpis(ev.group_id)))
    await bot.send(ev, img)


@sv.on_prefix("kpi调整")
@check_priv_adimin(False)
async def correct_kpi(bot: HoshinoBot, ev: CQEvent, qq_id: int):
    try:
        info = ev.message.extract_plain_text().strip().split()
        await pcr_sqla.add_kpi_special(
            ClanBattleKPI(group_id=ev.group_id, pcrid=int(info[0]), bouns=int(info[1]))
        )
        await bot.send(ev, "设置成功")
    except Exception:
        await bot.send(ev, "设置失败，一定是你输入了奇怪的东西，爬爬")


@sv.on_fullmatch("清空kpi", "清空KPI")
@check_priv_adimin(False)
async def clean_kpi(bot: HoshinoBot, ev: CQEvent, qq_id: int):
    await pcr_sqla.delete_kpi(ev.group_id)
    await bot.send(ev, "清空成功")


@sv.on_prefix("删除kpi", "删除KPI")
@check_priv_adimin(False)
async def del_kpi(bot: HoshinoBot, ev: CQEvent, qq_id: int):
    target = ev.message.extract_plain_text().strip()
    if not re.fullmatch(r"[1-9][0-9]{0,17}", target):
        await bot.send(ev, "请填写有效的游戏ID")
        return
    await pcr_sqla.delete_kpi(ev.group_id, int(target))
    await bot.send(ev, "删除成功")


@nonebot.on_startup
async def start_loop_handle():
    clanbattle_pool.init()


@sv.scheduled_job("cron", hour="1")
async def refresh_boss_info():
    try:
        await clan_boss_info.update_boss()
    except Exception as e:
        logger.warning(f"更新boss数据异常：{e}")


@nonebot.on_startup
@sv.scheduled_job("cron", hour="8")
async def refresh_record():
    await pcr_sqla.refresh(RecordDao, 30)

@sv.scheduled_job('cron', hour='5', minute='5') #推送5点时的名次
async def rank_and_status():
    for group_id, clan_info in list(clanbattle_info.items()):
        msg = f'凌晨5点时的排名为：{clan_info.rank}'
        if not clan_info.loop_check:
            continue
        await anywhere_send(self_id = clan_info.bot_id, group_id = group_id, msg = msg)
