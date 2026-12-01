"""演练引擎：值班分机与对端两个本地 SIP/UDP 端点。

要点
----
* 两个真实 UDP socket（分机 ext、对端 peer），互发真实数据报。
* 虚拟时钟由网页推进；只有推进时才检查“过半刷新 / 到期 BYE”。
* Session-Expires 固定 90 秒；每轮过半（45s）分机发 re-INVITE。
* 仅在到期前收到“本轮刷新对应的 200 OK”才从收包时刻重新计时；
  同一 CSeq 的重复答复不延长。
* 到期立即 BYE 并释放分机；旧刷新迟到的 200 OK 仍按原通话回 ACK，
  但旧通话保持结束，新通话期限不受影响。
"""
from __future__ import annotations

import asyncio
import itertools
import time
from dataclasses import dataclass, field
from typing import Optional

from . import sip
from .sip import (SESSION_EXPIRES, REFRESH_INTERVAL, SipMessage, parse_message,
                  DTMF_CONTENT_TYPE, DTMF_SIGNALS, build_dtmf_relay_body,
                  parse_dtmf_relay)

EXT_USER = "1000"
PEER_USER = "2000"
MAX_LOG = 500
# INFO 用独立、明显高于 INVITE/ACK/BYE 的 CSeq 段，避免与刷新 CSeq（3、5…）
# 混淆；对端按 (Call-ID, CSeq) 去重，重发沿用同一 CSeq 只录一次。
DTMF_CSEQ_BASE = 1000


@dataclass
class Refresh:
    cseq: int
    sent_at: float
    answered: bool = False          # 首个对应 200 OK 收到后置 True，重复不再生效


@dataclass
class DtmfEntry:
    """一个已提交的按键（或整笔四位号码）。"""
    seq: int
    signal: str
    submitted_at: float
    cseq: Optional[int] = None      # 首次发 INFO 时分配；重发沿用
    raw: Optional[bytes] = None     # 首次发出的原始 INFO，重发原样复用
    state: str = "queued"           # queued / inflight / delivered / dropped
    outcome: str = ""               # 提交结果文案


@dataclass
class DtmfBatch:
    """每笔提交的一组号码，独立走窗口/去重/重发状态机。"""
    seq: int
    digits: str
    submitted_at: float
    available_at: float = 0.0
    entries: list["DtmfEntry"] = field(default_factory=list)
    dropped: bool = False


@dataclass
class Call:
    call_id: str
    peer_uri: str
    started_at: float               # 初始 200 OK 到达时刻（虚拟时钟）
    deadline: float                 # 当前到期时刻
    last_refresh_at: float          # 最近一次有效刷新的收包时刻
    ext_tag: str                    # 初始 INVITE 的 From-tag，ACK 须沿用
    last_cseq: int = 0
    refreshes: dict[int, Refresh] = field(default_factory=dict)
    last_peer_answer: Optional[bytes] = None  # 对端最近一次刷新 200 OK，供重发
    ended: bool = False
    end_reason: str = ""
    # ---- 应用层按键（SIP INFO / dtmf-relay）状态，按 Call-ID 隔离 ----
    last_info_cseq: int = DTMF_CSEQ_BASE - 1   # 下一个 INFO 从 1000 起
    pending_cseq: Optional[int] = None   # 正在等 200 OK 的那条 INFO
    dtmf_batches: list[DtmfBatch] = field(default_factory=list)
    ext_confirmations: list[dict] = field(default_factory=list)  # 分机收到的 200 确认
    peer_drop_info_cseq: Optional[int] = None  # 对端答应丢弃确认的第一条 INFO
    # ---- 对端侧（接收方）的按键录入状态 ----
    peer_seen_info: set[int] = field(default_factory=set)   # 已录入的 INFO CSeq
    peer_recorded: list[str] = field(default_factory=list)  # 实际收到的键，按序
    peer_entry: list[str] = field(default_factory=list)     # 当前一次 IVR 录入的键
    peer_submissions: list[str] = field(default_factory=list)  # 每次 # 提交的号码串


@dataclass
class LogEntry:
    seq: int
    t: float                        # 虚拟时钟
    wall: float                     # 真实墙上时间
    direction: str                  # ext->peer / peer->ext / engine
    protocol: str                   # SIP / EVENT / DTMF
    summary: str
    raw: str
    call_id: str = ""


class _DatagramProtocol(asyncio.DatagramProtocol):
    def __init__(self, name: str, on_receive):
        self.name = name
        self._on_receive = on_receive
        self.transport: Optional[asyncio.DatagramTransport] = None

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        self._on_receive(self.name, data, addr)


class DrillEngine:
    def __init__(self, host: str = "127.0.0.1",
                 ext_port: int = 5060, peer_port: int = 5061):
        self.host = host
        self.ext_port = ext_port
        self.peer_port = peer_port
        self.ext_uri = f"sip:{EXT_USER}@{host}:{ext_port}"
        self.peer_uri = f"sip:{PEER_USER}@{host}:{peer_port}"

        self.clock = 0.0
        self._seq = itertools.count(1)
        self.logs: list[LogEntry] = []
        self.call: Optional[Call] = None          # 当前通话（结束后仍保留）
        self.ended_calls: dict[str, Call] = {}    # 已结束通话归档，供迟到答复匹配
        self._last_answer_call_id: Optional[str] = None
        self.ext_state = "idle"                   # idle / ringing / in-call
        self.hold_peer_answers = False
        self.parked: list[bytes] = []         # 被暂扣的对端 200 OK
        self.peer_drop_next_info = False      # 网页开关：下一条 INFO 丢了 200 OK
        self._transports: dict[str, asyncio.DatagramTransport] = {}
        self._lock = asyncio.Lock()
        # 对端侧按 Call-ID 记录对话（to-tag），通话结束后保留以处理迟到答复
        self._peer_dialogs: dict[str, SipMessage] = {}
        self.dtmf_batches: list[DtmfBatch] = []   # 本次演练的所有按键提交（跨通话归档）

    # ---------- socket 生命周期 ----------
    async def start(self):
        loop = asyncio.get_running_loop()
        ext_t, _ = await loop.create_datagram_endpoint(
            lambda: _DatagramProtocol("ext", self._on_receive),
            local_addr=(self.host, self.ext_port),
        )
        peer_t, _ = await loop.create_datagram_endpoint(
            lambda: _DatagramProtocol("peer", self._on_receive),
            local_addr=(self.host, self.peer_port),
        )
        self._transports["ext"] = ext_t
        self._transports["peer"] = peer_t

    def stop(self):
        for t in self._transports.values():
            t.close()
        self._transports.clear()

    # ---------- 基础工具 ----------
    def _log(self, direction: str, protocol: str, summary: str,
             raw: str, call_id: str = ""):
        self.logs.append(LogEntry(
            seq=next(self._seq), t=self.clock, wall=time.time(),
            direction=direction, protocol=protocol,
            summary=summary, raw=raw, call_id=call_id,
        ))
        if len(self.logs) > MAX_LOG:
            del self.logs[: len(self.logs) - MAX_LOG]

    def _send(self, sender: str, pkt: bytes):
        dst = (self.host, self.peer_port if sender == "ext" else self.ext_port)
        self._transports[sender].sendto(pkt, dst)

    async def _drain(self):
        """让 loopback 上已入队的数据报被协议层投递并处理完。"""
        await asyncio.sleep(0)
        await asyncio.sleep(0)

    async def _wait_for(self, predicate, timeout: float = 2.0,
                        step: float = 0.005) -> bool:
        """墙钟等待某条件成立，期间不推进虚拟时钟。"""
        deadline = time.monotonic() + timeout
        while not predicate():
            if time.monotonic() >= deadline:
                return False
            await asyncio.sleep(step)
        return True

    def _count_acks(self) -> int:
        return sum(
            1 for e in self.logs
            if e.raw and e.raw.startswith("ACK ")
        )

    # ---------- 对外操作（均由 FastAPI 路由 await） ----------
    async def dial(self, target: str = "") -> dict:
        async with self._lock:
            if self.ext_state != "idle":
                raise RuntimeError("值班分机忙线中，请先结束当前通话")
            call_id = f"drill-{int(time.time() * 1000)}-{next(self._seq)}@drill"
            tag = f"ext-tag-{next(self._seq)}"
            ruri = target or self.peer_uri
            invite = sip.build_request(
                "INVITE", ruri,
                via_host=self.host, via_port=self.ext_port,
                from_uri=self.ext_uri, to_uri=ruri,
                call_id=call_id, cseq=1, from_tag=tag,
                contact=self.ext_uri, session_expires=SESSION_EXPIRES,
                sdp_owner=tag,
            )
            self.ext_state = "ringing"
            self._log("ext->peer", "SIP", "INVITE（初始呼叫，Session-Expires=90）",
                      invite.decode(), call_id)
            self._send("ext", invite)
            ok = await self._wait_for(
                lambda: self.call is not None and self.call.call_id == call_id)
            if not ok:
                self.ext_state = "idle"
                raise RuntimeError("对端未应答 INVITE")
            if self.peer_drop_next_info:
                # 网页开关：让对端在本通话丢掉“下一条 INFO”的 200 OK
                self.call.peer_drop_info_cseq = self.call.last_info_cseq + 1
                self.peer_drop_next_info = False
                self._log("engine", "EVENT",
                          f"已安排对端丢弃本通话下一条 INFO 的 200 OK"
                          f"（预计 CSeq {self.call.peer_drop_info_cseq}）",
                          "", call_id)
            return self.snapshot()

    async def advance(self, seconds: float) -> dict:
        async with self._lock:
            if seconds < 0:
                raise ValueError("时钟不能倒退")
            target = self.clock + seconds
            # 1 秒粒度逐拍推进，保证同刻事件顺序确定
            step = 1.0 if seconds >= 1 else seconds
            guard = 0
            while self.clock < target - 1e-9 and guard < 100000:
                guard += 1
                nxt = min(self.clock + step, target)
                self.clock = nxt
                await self._tick()
            return self.snapshot()

    async def set_hold(self, hold: bool) -> dict:
        async with self._lock:
            self.hold_peer_answers = hold
            self._log("engine", "EVENT",
                      f"对端刷新答复已{'暂扣' if hold else '放行（即时答复）'}",
                      "")
            return self.snapshot()

    async def release_parked(self) -> dict:
        async with self._lock:
            if not self.parked:
                self._log("engine", "EVENT", "没有暂扣中的答复", "")
            else:
                self._log("engine", "EVENT",
                          f"放行 {len(self.parked)} 个暂扣的对端 200 OK", "")
                queued = self.parked
                self.parked = []
                acks_before = self._count_acks()
                for pkt in queued:
                    self._send("peer", pkt)
                # 等迟到答复的补 ACK 处理完（墙钟等待，虚拟时钟不动）
                await self._wait_for(
                    lambda: self._count_acks() >= acks_before + len(queued))
            return self.snapshot()

    async def resend_last_answer(self) -> dict:
        async with self._lock:
            call: Optional[Call] = None
            if self._last_answer_call_id:
                if self.call and self.call.call_id == self._last_answer_call_id:
                    call = self.call
                else:
                    call = self.ended_calls.get(self._last_answer_call_id)
            pkt = call.last_peer_answer if call else None
            if not pkt:
                raise RuntimeError("暂无可重发的对端刷新答复")
            tag = "重复答复" if not call.ended else "迟到的重复答复（旧通话已结束）"
            self._log("engine", "EVENT",
                      f"手动重发对端最近一次刷新 200 OK（{tag}）",
                      pkt.decode(), call.call_id)
            acks_before = self._count_acks()
            self._send("peer", pkt)
            await self._wait_for(lambda: self._count_acks() > acks_before)
            return self.snapshot()

    # ---------- 应用层按键：SIP INFO（application/dtmf-relay） ----------
    def _active_call(self) -> Call:
        if self.ext_state != "in-call" or self.call is None or self.call.ended:
            raise RuntimeError("没有已建立的通话，无法输入分机号")
        return self.call

    def _in_batch(self, call: Call) -> Optional[DtmfBatch]:
        """找当前正在等待确认/可继续追加按键的那一笔提交（全局严格先来先服务）。"""
        for batch in call.dtmf_batches:
            if batch.dropped:
                continue
            if all(e.state == "delivered" for e in batch.entries):
                continue
            return batch
        return None

    def _validate_digits(self, digits: str) -> str:
        digits = (digits or "").strip()
        if not digits:
            raise ValueError("请先输入号码")
        if any(ch not in DTMF_SIGNALS for ch in digits):
            raise ValueError("只允许 0-9、* 和 # 键")
        return digits

    @staticmethod
    def _entry_outcome(digits: str, delivered: bool) -> str:
        if not delivered:
            return "已提交（未确认送达，可重发）"
        if digits.endswith("#"):
            return "已提交 #：对端已录入并提交这批号码"
        if len(digits) >= 4:
            return f"已提交：对端收到 {len(digits)} 位号码"
        return "已提交：按键已送达对端"

    def _recompute_batch_outcome(self, batch: DtmfBatch):
        if batch.dropped:
            for e in batch.entries:
                if e.state == "inflight":
                    e.state = "dropped"
                    e.outcome = "通话到期：未确认的键已丢弃"
            return
        delivered = all(e.state == "delivered" for e in batch.entries)
        for e in batch.entries:
            if e.state in ("delivered", "inflight"):
                e.outcome = self._entry_outcome(batch.digits, delivered)

    def _prepare_entry(self, call: Call, entry: DtmfEntry):
        """首次发送时分配 CSeq 并留存原始报文，重发时原样复用。"""
        if entry.cseq is None:
            call.last_info_cseq += 1
            entry.cseq = call.last_info_cseq
        if entry.raw is None:
            content = build_dtmf_relay_body(entry.signal)
            entry.raw = sip.build_request(
                "INFO", call.peer_uri,
                via_host=self.host, via_port=self.ext_port,
                from_uri=self.ext_uri, to_uri=call.peer_uri,
                call_id=call.call_id, cseq=entry.cseq,
                from_tag=self._ext_tag(call), to_tag="peer-tag",
                contact=self.ext_uri,
                content_type=DTMF_CONTENT_TYPE, body=content,
            )
        return entry.raw

    async def _emit_entry(self, call: Call, entry: DtmfEntry, label: str = "发送"):
        raw = self._prepare_entry(call, entry)
        self._log("ext->peer", "SIP",
                  f"INFO {label}按键 {entry.signal}（CSeq {entry.cseq}，"
                  f"application/dtmf-relay，虚拟 t={self.clock:.0f}s）",
                  raw.decode(), call.call_id)
        self._send("ext", raw)
        await self._drain()

    async def _settle_info(self, call: Call, cseq: int, timeout: float = 0.3):
        """等这一键的 200 OK 在墙钟上落地（不推进虚拟时钟）。

        不是固定轮次：UDP 回环投递可能跨多个事件循环轮次。这里只改变真实
        等待时长，绝不改变虚拟时刻；对端丢包时最多等 timeout 然后放行下一键。"""
        await self._wait_for(
            lambda: call.pending_cseq != cseq or call.ended, timeout=timeout)

    async def _run_dtmf_queue(self, call: Call):
        """严格一个待确认窗口：当前键未确认前绝不发下一键；
        确认到达后按输入顺序立刻发下一键（虚拟时钟不前进）。"""
        for _ in range(250):
            if call.ended or call.pending_cseq is not None:
                return
            entry = next((e for e in self._call_entries(call)
                          if e.state == "queued"), None)
            if entry is None:
                return
            self._prepare_entry(call, entry)
            entry.state = "inflight"
            call.pending_cseq = entry.cseq   # 先登记，再发出，避免确认先到无主
            await self._emit_entry(call, entry)
            # 只有真的等到这一键的确认，才允许进入下一键
            await self._settle_info(call, entry.cseq)
        return

    async def submit_dtmf(self, digits: str) -> dict:
        async with self._lock:
            call = self._active_call()
            digits = self._validate_digits(digits)
            batch = self._in_batch(call)
            if batch is not None:
                # 同一提交内的号码：先全部排队，再按顺序逐键发
                batch.digits += digits
                base = len(batch.entries)
                batch.entries.extend(
                    DtmfEntry(seq=base + i + 1, signal=ch,
                              submitted_at=self.clock)
                    for i, ch in enumerate(digits))
                self._log("engine", "DTMF",
                          f"追加按键 {digits} 到本笔提交（共 {len(batch.entries)} 键）",
                          "", call.call_id)
            else:
                batch = DtmfBatch(
                    seq=next(self._seq), digits=digits,
                    submitted_at=self.clock, available_at=self.clock,
                    entries=[DtmfEntry(seq=i + 1, signal=ch,
                                       submitted_at=self.clock)
                             for i, ch in enumerate(digits)],
                )
                call.dtmf_batches.append(batch)
                self.dtmf_batches.append(batch)
                self._log("engine", "DTMF",
                          f"提交 {digits}（新一笔，按顺序逐键发送）",
                          "", call.call_id)
            # 一笔一个待确认：首键立即发，其余等确认后再发
            await self._run_dtmf_queue(call)
            for b in call.dtmf_batches:
                self._recompute_batch_outcome(b)
            return self.snapshot()

    async def resend_dtmf(self) -> dict:
        async with self._lock:
            call = self._active_call()
            if call.pending_cseq is None:
                raise RuntimeError("当前没有等待确认的按键，无需重发")
            entry = next(
                (e for e in self._call_entries(call, include_dropped=True)
                 if e.state == "inflight" and e.cseq == call.pending_cseq),
                None)
            if entry is None:
                raise RuntimeError("找不到待确认的按键")
            # 沿用原 Call-ID 与 CSeq：对端按 (Call-ID,CSeq) 去重，只录入一次
            self._send("ext", entry.raw)
            self._log("ext->peer", "SIP",
                      f"INFO 重发按键 {entry.signal}（沿用原 Call-ID/CSeq "
                      f"{entry.cseq}），对端应只录入一次",
                      entry.raw.decode() if entry.raw else "", call.call_id)
            await self._drain()
            # 若这次确认到了，继续按顺序发后续键（丢包时保持待确认，等网页重发）
            await self._settle_info(call, entry.cseq)
            await self._run_dtmf_queue(call)
            for b in call.dtmf_batches:
                self._recompute_batch_outcome(b)
            return self.snapshot()

    async def set_drop_next_info(self, drop: bool) -> dict:
        async with self._lock:
            call = self.call
            if drop and call is not None and not call.ended:
                # 当前通话已建立：直接标记“下一条 INFO”的 CSeq，不留全局标志，
                # 避免该承诺意外拖到下一通新通话
                call.peer_drop_info_cseq = call.last_info_cseq + 1
                self.peer_drop_next_info = False
                self._log("engine", "EVENT",
                          f"已安排对端丢弃当前通话下一条 INFO 的 200 OK"
                          f"（预计 CSeq {call.peer_drop_info_cseq}）",
                          "", call.call_id)
            else:
                self.peer_drop_next_info = drop
                self._log("engine", "EVENT",
                          f"丢回包开关：对端{'将丢弃下一条 INFO 的 200 OK' if drop else '恢复正常应答 INFO'}"
                          f"（{('将用于下一通通话' if drop else '已关闭')}）",
                          "")
            return self.snapshot()

    def _drop_pending_dtmf(self, call: Call, reason: str) -> int:
        """丢弃未发出/未确认的键；返回丢弃的键数。"""
        dropped = 0
        for batch in call.dtmf_batches:
            if batch.dropped:
                continue
            pending = [e for e in batch.entries
                       if e.state in ("queued", "inflight")]
            if not pending:
                continue
            batch.dropped = True
            dropped += len(pending)
            for e in pending:
                e.state = "dropped"
                e.outcome = reason
        if call.pending_cseq is not None:
            call.pending_cseq = None
        if dropped:
            self._log("engine", "EVENT", f"{reason}（共 {dropped} 键）", "",
                      call.call_id)
        return dropped

    async def reset(self) -> dict:
        async with self._lock:
            self.call = None
            self.ended_calls.clear()
            self._last_answer_call_id = None
            self.ext_state = "idle"
            self.parked.clear()
            self.hold_peer_answers = False
            self.peer_drop_next_info = False
            self.dtmf_batches.clear()
            self.clock = 0.0
            self.logs.clear()
            self._peer_dialogs.clear()
            self._log("engine", "EVENT", "演练状态已重置（不发信令）", "")
            return self.snapshot()

    # ---------- 虚拟时钟一拍 ----------
    async def _tick(self):
        call = self.call
        if call is not None and not call.ended:
            # 1) 到期判定优先：t == deadline 即到期，此刻到的答复也救不回来
            if self.clock >= call.deadline - 1e-9:
                await self._expire(call)
                return
            # 2) 每轮过半发 re-INVITE（每个刷新点只发一次）
            due_at = call.last_refresh_at + REFRESH_INTERVAL
            if self.clock >= due_at - 1e-9 and \
                    all(r.sent_at != due_at for r in call.refreshes.values()):
                await self._send_refresh(call, due_at)
            # 3) 上一键的确认到达后，才按输入顺序补发下一键
            await self._run_dtmf_queue(call)
            for b in call.dtmf_batches:
                self._recompute_batch_outcome(b)
        await self._drain()

    async def _send_refresh(self, call: Call, due_at: float):
        cseq = call.last_cseq + 2  # 1=INVITE，2=ACK，re-INVITE 从 3 开始
        call.last_cseq = cseq
        refresh = Refresh(cseq=cseq, sent_at=due_at)
        call.refreshes[cseq] = refresh
        parked_before = len(self.parked)
        tag = call.call_id  # 仅用于 SDP owner 唯一性
        reinvite = sip.build_request(
            "INVITE", call.peer_uri,
            via_host=self.host, via_port=self.ext_port,
            from_uri=self.ext_uri, to_uri=self.peer_uri,
            call_id=call.call_id, cseq=cseq,
            from_tag=self._ext_tag(call), to_tag="peer-tag",
            contact=self.ext_uri, session_expires=SESSION_EXPIRES,
            sdp_owner=tag,
        )
        self._log("ext->peer", "SIP",
                  f"re-INVITE 刷新会话（CSeq {cseq}，虚拟 t={self.clock:.0f}s）",
                  reinvite.decode(), call.call_id)
        self._send("ext", reinvite)
        if not self.hold_peer_answers:
            # 等对端 200 OK 在同一虚拟时刻处理完（墙钟等待，不推进时钟）
            await self._wait_for(lambda: refresh.answered)
        else:
            await self._wait_for(lambda: len(self.parked) > parked_before)
            await self._drain()

    def _ext_tag(self, call: Call) -> str:
        return call.ext_tag

    async def _expire(self, call: Call):
        call.ended = True
        call.end_reason = "session-expired"
        # 到期：丢弃所有未发出的键；旧 CSeq 与待确认状态随旧通话一起作废
        dropped = self._drop_pending_dtmf(call, reason="通话到期，未发出的键已丢弃")
        cseq = call.last_cseq + 1
        call.last_cseq = cseq
        bye = sip.build_request(
            "BYE", call.peer_uri,
            via_host=self.host, via_port=self.ext_port,
            from_uri=self.ext_uri, to_uri=self.peer_uri,
            call_id=call.call_id, cseq=cseq,
            from_tag=self._ext_tag(call), to_tag="peer-tag",
            contact=self.ext_uri,
        )
        self._log("ext->peer", "SIP",
                  f"会话到期（90s 未获有效刷新），发 BYE 并释放分机，"
                  f"可立即开新通话（虚拟 t={self.clock:.0f}s，丢弃 {dropped} 个未发键）",
                  bye.decode(), call.call_id)
        self._send("ext", bye)
        # 分机立即腾出来接下一通
        self.ext_state = "idle"
        self.ended_calls[call.call_id] = call
        # 等对端 BYE 的 200 OK 落账（不影响分机已释放的事实）
        await self._wait_for(
            lambda: any("BYE" in e.summary and e.raw.startswith("SIP/2.0")
                        for e in self.logs))
        await self._drain()

    # ---------- UDP 收包分发 ----------
    def _on_receive(self, socket_name: str, data: bytes, addr):
        msg = parse_message(data)
        if socket_name == "ext":
            # 分机收到对端发来的消息
            self._handle_at_ext(msg, data)
        else:
            # 对端收到分机发来的消息
            self._handle_at_peer(msg, data)

    # ---------- 对端（peer）行为 ----------
    def _handle_at_peer(self, msg: SipMessage, raw: bytes):
        if msg.is_request and msg.method == "INVITE":
            self._peer_dialogs[msg.call_id] = msg
            se = msg.session_expires or SESSION_EXPIRES
            answer = sip.build_response(
                msg, status=200, reason="OK",
                contact=self.peer_uri, session_expires=se,
                sdp_owner="peer", sdp_host=self.host,
            )
            if msg.cseq == 1:
                # 初始 INVITE 立即应答，不受暂扣开关影响
                self._log("peer->ext", "SIP",
                          "200 OK（初始呼叫应答）", answer.decode(), msg.call_id)
                self._send("peer", answer)
            else:
                self._log("peer->peer", "EVENT",
                          f"收到 re-INVITE（CSeq {msg.cseq}），生成 200 OK",
                          answer.decode(), msg.call_id)
                if self.hold_peer_answers:
                    self.parked.append(answer)
                    self._log("engine", "EVENT",
                              f"刷新答复被暂扣（CSeq {msg.cseq}，当前暂扣 "
                              f"{len(self.parked)} 个）", "", msg.call_id)
                else:
                    self._log("peer->ext", "SIP",
                              f"200 OK（刷新应答 CSeq {msg.cseq}）",
                              answer.decode(), msg.call_id)
                    self._send("peer", answer)
        elif msg.is_request and msg.method == "ACK":
            self._log("peer->peer", "EVENT",
                      f"对端收到 ACK（CSeq {msg.cseq}）", raw.decode(), msg.call_id)
        elif msg.is_request and msg.method == "BYE":
            ok = sip.build_response(
                msg, status=200, reason="OK", contact=self.peer_uri,
            )
            self._log("peer->ext", "SIP", "200 OK（BYE 应答）",
                      ok.decode(), msg.call_id)
            self._send("peer", ok)
        elif msg.is_request and msg.method == "INFO":
            self._handle_info_at_peer(msg, raw)
        else:
            self._log("peer->peer", "EVENT",
                      f"对端忽略未实现消息：{msg.method or msg.status}",
                      raw.decode(), msg.call_id)

    def _handle_info_at_peer(self, msg: SipMessage, raw: bytes):
        """对端：按 (Call-ID, CSeq) 去重录入按键；可丢弃首条 INFO 的 200 OK。"""
        cseq = msg.cseq
        call = self._call_by_id(msg.call_id)
        if call is None or call.ended:
            # 旧通话已释放：不录入、不答复，避免旧键影响新通话
            self._log("engine", "EVENT",
                      f"对端收到已结束/陌生通话的 INFO（{msg.call_id} CSeq {cseq}），"
                      f"丢弃不处理",
                      raw.decode(), msg.call_id)
            return
        signal = ""
        if msg.body.strip():
            signal, _dur = parse_dtmf_relay(msg.body)
        if not signal:
            self._log("engine", "EVENT",
                      f"对端收到无 Signal 的 INFO（CSeq {cseq}），丢弃",
                      raw.decode(), msg.call_id)
            return

        # 去重键用对端自己看到的整笔号码 + CSeq：重发沿用同一 CSeq 只录一次
        if cseq in call.peer_seen_info:
            self._log("peer->peer", "EVENT",
                      f"对端忽略重复 INFO（Call-ID {msg.call_id} CSeq {cseq}，"
                      f"键 {signal} 已录入），只录入一次",
                      raw.decode(), msg.call_id)
        else:
            call.peer_seen_info.add(cseq)
            call.peer_recorded.append(signal)
            self._log("peer->peer", "DTMF",
                      f"对端录入按键 {signal}（CSeq {cseq}，累计 "
                      f"{''.join(call.peer_recorded)}）",
                      raw.decode(), msg.call_id)
            # 提交：# 表示把这一笔号码交给内置 IVR，然后开启下一次录入
            if signal == "#":
                call.peer_submissions.append("".join(call.peer_entry))
                self._log("peer->peer", "DTMF",
                          f"对端提交号码 {'#' + ''.join(call.peer_entry)} 给内置 IVR",
                          "", msg.call_id)
                call.peer_entry = []
            else:
                call.peer_entry.append(signal)

        # 是否丢弃这一键的 200 OK（演练“丢回包”）
        if call.peer_drop_info_cseq is not None and cseq == call.peer_drop_info_cseq:
            call.peer_drop_info_cseq = None
            self._log("engine", "EVENT",
                      f"对端按演练设置丢弃 INFO 200 OK（CSeq {cseq}，键 {signal}）："
                      f"分机收不到确认，可重发同一键",
                      "", msg.call_id)
            return

        ok = sip.build_response(
            msg, status=200, reason="OK", contact=self.peer_uri,
        )
        self._log("peer->ext", "SIP",
                  f"200 OK（INFO 应答 CSeq {cseq}，键 {signal}）",
                  ok.decode(), msg.call_id)
        self._send("peer", ok)

    # ---------- 分机（ext）行为 ----------
    def _handle_at_ext(self, msg: SipMessage, raw: bytes):
        if msg.is_response and msg.status == 200 and msg.cseq_method == "INVITE":
            self._handle_invite_200(msg, raw)
        elif msg.is_response and msg.status == 200 and msg.cseq_method == "INFO":
            self._handle_info_200(msg, raw)
        elif msg.is_response and msg.status == 200 and msg.cseq_method == "BYE":
            self._log("ext->ext", "EVENT",
                      f"分机收到 BYE 的 200 OK（CSeq {msg.cseq}），通话彻底结束",
                      raw.decode(), msg.call_id)
        else:
            self._log("ext->ext", "EVENT",
                      f"分机忽略消息：{msg.status} {msg.cseq_method}",
                      raw.decode(), msg.call_id)

    def _call_by_id(self, call_id: str) -> Optional[Call]:
        """按 Call-ID 精确定位通话（当前或已结束），绝不串到别的通话。"""
        if self.call is not None and self.call.call_id == call_id:
            return self.call
        return self.ended_calls.get(call_id)

    def _handle_info_200(self, msg: SipMessage, raw: bytes):
        call = self._call_by_id(msg.call_id)
        if call is None:
            self._log("ext->ext", "EVENT",
                      f"分机收到陌生 Call-ID 的 INFO 200 OK（{msg.call_id}），忽略",
                      raw.decode(), msg.call_id)
            return
        if call.ended:
            # 旧通话已经结束：这条确认不能确认新通话的任何按键
            self._log("engine", "EVENT",
                      f"旧通话已结束，忽略其 INFO 200 OK（CSeq {msg.cseq}），"
                      f"不影响当前通话",
                      "", call.call_id)
            return
        # 记录分机“实收”的确认，供网页展示
        call.ext_confirmations.append({
            "cseq": msg.cseq, "t": self.clock, "duplicate": False,
        })
        if call.pending_cseq != msg.cseq:
            entry = next((e for e in self._call_entries(call, include_dropped=True)
                          if e.cseq == msg.cseq and e.state == "delivered"), None)
            if entry is not None:
                # 重复答复：已确认过的键再次收到 200 OK
                call.ext_confirmations[-1]["duplicate"] = True
                self._log("engine", "EVENT",
                          f"重复 INFO 200 OK（CSeq {msg.cseq}，键 {entry.signal}）："
                          f"只记一次，不确认下一键",
                          "", call.call_id)
            else:
                self._log("ext->ext", "EVENT",
                          f"INFO 200 OK（CSeq {msg.cseq}）与当前待确认键"
                          f"（CSeq {call.pending_cseq}）不符，忽略",
                          raw.decode(), call.call_id)
            return

        # 正是当前在等的那条确认：只确认这一键，然后才允许发下一键
        entry = next(e for e in self._call_entries(call)
                     if e.cseq == msg.cseq and e.state == "inflight")
        entry.state = "delivered"
        call.pending_cseq = None
        self._log("ext->ext", "EVENT",
                  f"分机收到 INFO 200 OK（CSeq {msg.cseq}）→ 确认按键 "
                  f"{entry.signal}；下一键放行（t={self.clock:.0f}s）",
                  raw.decode(), call.call_id)
        batch = next(b for b in call.dtmf_batches if entry in b.entries)
        self._recompute_batch_outcome(batch)
        # 下一键的发送由调用方随后执行 _run_dtmf_queue（此处不能 await）

    @staticmethod
    def _call_entries(call: Call, include_dropped: bool = False):
        for batch in call.dtmf_batches:
            if batch.dropped and not include_dropped:
                continue
            for entry in batch.entries:
                yield entry

    def _handle_invite_200(self, msg: SipMessage, raw: bytes):
        cseq = msg.cseq
        # 初始 INVITE 的 200 OK：建立通话
        if cseq == 1:
            if self.ext_state != "ringing":
                self._log("ext->ext", "EVENT",
                          "忽略异常的初始 INVITE 答复（分机不在振铃态）",
                          raw.decode(), msg.call_id)
                return
            call = Call(
                call_id=msg.call_id,
                peer_uri=self.peer_uri,
                started_at=self.clock,
                deadline=self.clock + SESSION_EXPIRES,
                last_refresh_at=self.clock,
                ext_tag=msg.from_tag,
                last_cseq=1,
            )
            self.call = call
            self.ext_state = "in-call"
            self._log("ext->peer", "SIP",
                      "ACK（确认初始 200 OK，会话开始计时，90s 后到期）",
                      self._ack_bytes(call, cseq).decode(), msg.call_id)
            self._send("ext", self._ack_bytes(call, cseq))
            return

        # re-INVITE 的 200 OK：可能属于当前通话，也可能属于已结束的旧通话
        call = self.call
        if call is not None and call.call_id != msg.call_id:
            # 当前是新通话，这个答复属于已归档的旧通话
            call = self.ended_calls.get(msg.call_id)
        if call is None:
            self._log("ext->ext", "EVENT",
                      f"收到陌生 Call-ID 的 200 OK（{msg.call_id}），忽略",
                      raw.decode(), msg.call_id)
            return

        refresh = call.refreshes.get(cseq)
        if refresh is None:
            self._log("ext->ext", "EVENT",
                      f"收到无对应 re-INVITE 的 200 OK（CSeq {cseq}），忽略",
                      raw.decode(), msg.call_id)
            return

        # 无论通话是否结束、是否重复，先按原通话回 ACK；同时留存答复供手动重发
        call.last_peer_answer = raw
        self._last_answer_call_id = call.call_id
        ack = self._ack_bytes(call, cseq)
        late = call.ended
        dup = refresh.answered
        self._log(
            "ext->peer", "SIP",
            "ACK（确认刷新 200 OK"
            + ("，迟到答复" if late else "")
            + ("，重复答复" if dup else "")
            + f"，CSeq {cseq}）",
            ack.decode(), call.call_id,
        )
        self._send("ext", ack)

        if late:
            # 旧通话已结束：只补 ACK，不复活、不影响新通话
            self._log("engine", "EVENT",
                      "旧刷新答复在通话结束后才到：已补 ACK，旧通话保持结束",
                      "", call.call_id)
            return
        if dup:
            # 重复答复不延长计时
            self._log("engine", "EVENT",
                      f"重复 200 OK（CSeq {cseq}）：不重新计时，期限不变 "
                      f"（t={call.deadline:.0f}s）",
                      "", call.call_id)
            return
        if self.clock >= call.deadline - 1e-9:
            # 到期点及之后才到，按迟到处理，不续命
            self._log("engine", "EVENT",
                      f"200 OK（CSeq {cseq}）到达时已到期，不重新计时",
                      "", call.call_id)
            return

        # 首个、且在到期前到达：从收包时刻重新计时
        refresh.answered = True
        call.last_refresh_at = self.clock
        call.deadline = self.clock + SESSION_EXPIRES
        self._log("engine", "EVENT",
                  f"有效刷新（CSeq {cseq}）：从收包时刻重新计时 90s，"
                  f"新期限 t={call.deadline:.0f}s",
                  "", call.call_id)

    def _ack_bytes(self, call: Call, cseq: int) -> bytes:
        return sip.build_request(
            "ACK", call.peer_uri,
            via_host=self.host, via_port=self.ext_port,
            from_uri=self.ext_uri, to_uri=self.peer_uri,
            call_id=call.call_id, cseq=cseq,
            from_tag=self._ext_tag(call), to_tag="peer-tag",
            contact=self.ext_uri,
        )

    # ---------- 状态快照 ----------
    @staticmethod
    def _batch_snapshot(batch: DtmfBatch) -> dict:
        return {
            "seq": batch.seq,
            "digits": batch.digits,
            "submitted_at": batch.submitted_at,
            "dropped": batch.dropped,
            "entries": [
                {
                    "seq": e.seq,
                    "signal": e.signal,
                    "cseq": e.cseq,
                    "state": e.state,
                    "outcome": e.outcome,
                }
                for e in batch.entries
            ],
        }

    def _call_snapshot(self, c: Call) -> dict:
        pending = next((e for e in self._call_entries(c, include_dropped=True)
                        if e.state == "inflight"), None)
        return {
            "call_id": c.call_id,
            "state": "ended" if c.ended else "active",
            "end_reason": c.end_reason,
            "started_at": c.started_at,
            "last_refresh_at": c.last_refresh_at,
            "deadline": c.deadline,
            "remaining": max(0.0, c.deadline - self.clock) if not c.ended else 0.0,
            "next_refresh_at": None if c.ended else c.last_refresh_at + REFRESH_INTERVAL,
            "refreshes": [
                {"cseq": r.cseq, "sent_at": r.sent_at, "answered": r.answered}
                for r in c.refreshes.values()
            ],
            "dtmf": {
                "pending_cseq": c.pending_cseq,
                "pending_signal": pending.signal if pending else None,
                "last_info_cseq": c.last_info_cseq,
                "peer_drop_info_cseq": c.peer_drop_info_cseq,
                "peer_recorded": "".join(c.peer_recorded),
                "peer_submissions": list(c.peer_submissions),
                "ext_confirmations": list(c.ext_confirmations),
                "batches": [self._batch_snapshot(b) for b in c.dtmf_batches],
            },
        }

    def snapshot(self) -> dict:
        call = self._call_snapshot(self.call) if self.call is not None else None
        return {
            "clock": self.clock,
            "session_expires": SESSION_EXPIRES,
            "refresh_interval": REFRESH_INTERVAL,
            "ext_state": self.ext_state,
            "hold_peer_answers": self.hold_peer_answers,
            "peer_drop_next_info": self.peer_drop_next_info,
            "parked_count": len(self.parked),
            "call": call,
            "ended_calls": [
                {
                    "call_id": c.call_id,
                    "end_reason": c.end_reason,
                    "deadline": c.deadline,
                    "ended_at": c.deadline,
                    # 已结束通话的对端“实收”按键，用于核对旧键不串入新通话
                    "peer_recorded": "".join(c.peer_recorded),
                    "peer_submissions": list(c.peer_submissions),
                }
                for c in self.ended_calls.values()
            ],
            "dtmf_batches": [self._batch_snapshot(b) for b in self.dtmf_batches],
            "logs": [vars(e) for e in reversed(self.logs)],
        }
