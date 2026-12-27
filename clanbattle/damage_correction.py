"""Track consecutive HP snapshots and full-boss coverage for confirmed kills."""

from collections import OrderedDict
from dataclasses import dataclass, field


def history_key(history):
    return (
        history.viewer_id, history.lap_num,
        history.order_num, history.create_time,
    )


def history_identity(history):
    # Keep the server's list order: timestamps alone cannot order combined attacks.
    return (history.history_id, history_key(history), history.damage, history.kill)


@dataclass
class FullBoss:
    """Evidence from one monitor, beginning at a verified full HP reading."""
    max_hp: int
    hits: dict = field(default_factory=dict)
    kill: tuple = None
    defeated: bool = False
    last_hp: int = None

    def observe(self, histories, current, advanced):
        if self.kill and histories:
            return False
        for hit in histories:
            key = history_key(hit)
            if (key in self.hits or not isinstance(hit.damage, int) or hit.damage < 0
                    or hit.kill and self.kill):
                return False
            self.hits[key] = hit.damage
            if hit.kill:
                self.kill = key
        if current and current.max_hp != self.max_hp:
            return False
        hp = current.current_hp if current else None
        if self.kill:
            if any(k[3] > self.kill[3] for k in self.hits):
                return False
            # Top can publish the kill just before it publishes zero HP.
            self.defeated = advanced or hp == 0
            remaining = self.max_hp - sum(self.hits.values()) + self.hits[self.kill]
            return (0 < remaining <= self.hits[self.kill]
                    and (self.defeated or hp in (self.last_hp, remaining)))
        self.last_hp = hp
        return hp == self.max_hp - sum(self.hits.values()) and hp > 0


class DamageCorrectionTracker:
    def __init__(self):
        self.previous_head = None
        self.previous_bosses = {}
        self.previous_valid = False
        self.events = OrderedDict()
        self.pending_caps = {}
        self.evidence = {}
        self.full_bosses = {}

    def reset(self, top):
        self.full_bosses.clear()
        self.previous_bosses.clear()
        self._observe_bosses(top, [], True)
        self.events.clear()
        self.pending_caps.clear()
        self.evidence.clear()
        for history in top.damage_history or []:
            self.events[history_identity(history)] = (history_key(history), None)
        self._snapshot(top)

    def _observe_bosses(self, top, new, overlap):
        current = {(b.lap_num, b.order_num): b for b in top.boss_info or []}
        for key, state in list(self.full_bosses.items()):
            hits = [h for h in new if (h.lap_num, h.order_num) == key]
            if state.defeated and not hits:
                continue  # Keep evidence while waiting for delayed reports.
            advanced = any(order == key[1] and lap > key[0] for lap, order in current)
            if not overlap or not state.observe(hits, current.get(key), advanced):
                del self.full_bosses[key]
        for key, boss in current.items():
            maximum = getattr(boss, "max_hp", None)
            if (not self.previous_bosses.get(key) and isinstance(maximum, int)
                    and maximum > 0 and boss.current_hp == maximum
                    and top.damage_history is not None
                    and not any((h.lap_num, h.order_num) == key for h in top.damage_history)):
                self.full_bosses[key] = FullBoss(maximum, last_hp=maximum)

    def _snapshot(self, top):
        histories = top.damage_history or []
        self.previous_head = history_identity(histories[0]) if histories else None
        self.previous_bosses = {
            (boss.lap_num, boss.order_num): boss.current_hp
            for boss in top.boss_info or []
            if isinstance(boss.current_hp, int) and boss.current_hp >= 0
        }
        self.previous_valid = (
            top.damage_history is not None
            and bool(top.boss_info)
            and len(self.previous_bosses) == len(top.boss_info)
        )

    def update(self, top):
        histories = top.damage_history or []
        identities = [history_identity(history) for history in histories]
        # The previous newest entry must still be visible. Otherwise the bounded
        # history may have dropped attacks, so this batch cannot establish HP.
        overlap = (
            top.damage_history is not None
            and (self.previous_head is None or identities.count(self.previous_head) == 1)
        )
        if overlap and self.previous_head is not None:
            candidates = histories[:identities.index(self.previous_head)]
        else:
            candidates = histories
        new = [h for h in candidates if history_identity(h) not in self.events]
        # A duplicate event or an unseen entry behind the overlap means that the
        # response cannot be replayed unambiguously.
        overlap = overlap and len(set(identities)) == len(identities)
        if self.previous_head is not None and self.previous_head in identities:
            behind = histories[identities.index(self.previous_head) + 1:]
            overlap = overlap and all(history_identity(h) in self.events for h in behind)

        self._observe_bosses(top, new, overlap)
        hp = dict(self.previous_bosses) if self.previous_valid and overlap else {}
        caps = {}
        invalid = set()
        killed = set()
        for history in reversed(new):
            boss_key = (history.lap_num, history.order_num)
            remaining = hp.get(boss_key)
            damage = history.damage
            if (remaining is None or remaining <= 0
                    or not isinstance(damage, int) or damage < 0):
                invalid.add(boss_key)
                continue
            if history.kill:
                # Also remember a cap when the summary was already capped;
                # battle_log_list can still contain an uncapped total_damage.
                if damage < remaining:
                    invalid.add(boss_key)
                else:
                    caps[history_identity(history)] = remaining
                    killed.add(boss_key)
                    hp[boss_key] = 0
            elif damage >= remaining:
                invalid.add(boss_key)
            else:
                hp[boss_key] = remaining - damage

        current = {
            (boss.lap_num, boss.order_num): boss.current_hp
            for boss in top.boss_info or []
        }
        for boss_key in killed:
            lap, order = boss_key
            advanced = any(b.order_num == order and b.lap_num > lap for b in top.boss_info or [])
            if current.get(boss_key) != 0 and not advanced:
                invalid.add(boss_key)

        for history in new:
            identity = history_identity(history)
            cap = caps.get(identity)
            if (history.lap_num, history.order_num) in invalid:
                cap = None
            self.events[identity] = (history_key(history), cap)

        # A battle log has no history_id. Match by player, lap, boss and second,
        # and decline correction if that tuple identifies multiple attacks.
        counts = {}
        for key, cap in self.events.values():
            counts[key] = counts.get(key, 0) + 1
        for key, count in counts.items():
            if count != 1:
                self.full_bosses.pop(key[1:3], None)
                self.evidence.pop(key, None)
        for history in new:
            key, cap = self.events[history_identity(history)]
            if cap is not None and counts[key] == 1:
                self.pending_caps[key] = cap
                self.evidence[key] = {
                    "method": "snapshot", "previous_head": self.previous_head,
                    "previous_hp": self.previous_bosses.get((history.lap_num, history.order_num)),
                    "remaining_hp": cap,
                    "histories": [dict(viewer_id=h.viewer_id, time=h.create_time,
                                       damage=h.damage, kill=h.kill, history_id=h.history_id)
                                  for h in reversed(new)
                                  if h.lap_num == history.lap_num and h.order_num == history.order_num],
                }
        for key in list(self.pending_caps):
            if counts.get(key) != 1:
                del self.pending_caps[key]
                self.evidence.pop(key, None)

        self._snapshot(top)
        # Keep at most a day's history; leave room for delayed detailed reports.
        newest = max((h.create_time for h in histories), default=0)
        for identity in list(self.events):
            if identity[1][3] < newest - 86400:
                self.evidence.pop(identity[1], None)
                del self.events[identity]
        return new

    def remember_local(self, key, evidence):
        for identity, (event_key, _) in self.events.items():
            if event_key == key:
                self.events[identity] = (key, evidence["remaining_hp"])
                self.evidence[key] = evidence
                return

    def cap_for(self, key):
        matches = [cap for event_key, cap in self.events.values() if event_key == key]
        return matches[0] if len(matches) == 1 else None

    def invalidate_keys(self, keys):
        for identity, (key, cap) in list(self.events.items()):
            if key in keys:
                self.events[identity] = (key, None)
        for key in keys:
            self.full_bosses.pop(key[1:3], None)
            self.pending_caps.pop(key, None)
            self.evidence.pop(key, None)

    def history_damage(self, history):
        cap = self.cap_for(history_key(history))
        return min(history.damage, cap) if cap is not None else history.damage

    def record_damage(self, record):
        key = (record.target_viewer_id, record.lap_num,
               record.order_num, record.battle_end_time)
        cap = self.cap_for(key)
        return min(record.total_damage, cap) if cap is not None else record.total_damage
