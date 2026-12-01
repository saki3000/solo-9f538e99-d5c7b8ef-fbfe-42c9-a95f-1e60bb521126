import asyncio
import socket

import pytest
import pytest_asyncio

from app.engine import DrillEngine
from app.engine import DTMF_CSEQ_BASE
from app.sip import SESSION_EXPIRES, REFRESH_INTERVAL, parse_message


def _find_free_ports(n=2):
    socks = []
    ports = []
    for _ in range(n):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.bind(("127.0.0.1", 0))
        socks.append(s)
        ports.append(s.getsockname()[1])
    for s in socks:
        s.close()
    return ports


@pytest_asyncio.fixture
async def engine():
    ext_port, peer_port = _find_free_ports(2)
    eng = DrillEngine("127.0.0.1", ext_port, peer_port)
    await eng.start()
    try:
        yield eng
    finally:
        eng.stop()


def _summaries(eng, needle):
    return [e.summary for e in eng.logs if needle in e.summary]


def _raw_packets(eng, needle):
    return [e.raw for e in eng.logs if needle in e.summary and e.raw]


# ---------- 1. 拨号建链：真实 UDP 往返 + Session-Expires 固定 90 ----------
@pytest.mark.asyncio
async def test_dial_establishes_call_with_90s_timer(engine):
    snap = await engine.dial()
    assert engine.ext_state == "in-call"
    call = snap["call"]
    assert call["state"] == "active"
    assert call["deadline"] == pytest.approx(SESSION_EXPIRES)
    assert call["remaining"] == pytest.approx(SESSION_EXPIRES)

    # INVITE 与 200 OK 都携带 Session-Expires: 90
    invites = _raw_packets(engine, "INVITE")
    assert invites, "应至少发出一条 INVITE"
    for raw in invites:
        msg = parse_message(raw.encode())
        assert msg.session_expires == 90
    ok_packets = [e.raw for e in engine.logs
                  if e.raw.startswith("SIP/2.0 200") and "Session-Expires" in e.raw]
    assert ok_packets
    for raw in ok_packets:
        assert parse_message(raw.encode()).session_expires == 90

    # 信令顺序：INVITE -> 200 OK -> ACK
    methods = [parse_message(e.raw.encode()).method
               for e in engine.logs if e.raw]
    assert methods[:3] == ["INVITE", None, "ACK"]
    # ACK 的 From-tag 必须与 INVITE 一致（同一对话）
    invite = parse_message(invites[0].encode())
    ack = next(parse_message(e.raw.encode())
               for e in engine.logs if e.raw and "ACK" in e.summary)
    assert ack.from_tag == invite.from_tag
    assert ack.call_id == invite.call_id


# ---------- 2. 过半自动 re-INVITE，到期前收到对应 200 OK 才重新计时 ----------
@pytest.mark.asyncio
async def test_refresh_at_half_resets_timer(engine):
    await engine.dial()
    old_deadline = engine.call.deadline

    await engine.advance(REFRESH_INTERVAL)  # t=45
    assert 3 in engine.call.refreshes       # CSeq 3 的 re-INVITE 已发出
    # 200 OK 在到期前到达 → 从收包时刻重新计时
    assert engine.call.deadline == pytest.approx(
        REFRESH_INTERVAL + SESSION_EXPIRES)
    assert engine.call.deadline > old_deadline
    assert engine.call.refreshes[3].answered is True

    # 第二个刷新点 t=90（45+45）再次 re-INVITE
    await engine.advance(REFRESH_INTERVAL)
    assert 5 in engine.call.refreshes
    assert engine.call.deadline == pytest.approx(90 + SESSION_EXPIRES)
    # 一直有效刷新，通话仍在、分机仍占用
    assert engine.ext_state == "in-call"


# ---------- 3. 重复 200 OK 不延长计时 ----------
@pytest.mark.asyncio
async def test_duplicate_answer_does_not_extend(engine):
    await engine.dial()
    await engine.advance(REFRESH_INTERVAL)          # t=45，刷新已答复
    deadline_after_refresh = engine.call.deadline   # 135

    await engine.advance(10)                         # t=55
    await engine.resend_last_answer()                # 重发 CSeq 3 的 200 OK
    assert engine.call.deadline == pytest.approx(deadline_after_refresh)
    # 有重复答复事件，且仍然补了 ACK
    assert any("重复" in s for s in _summaries(engine, "200 OK"))
    acks = [e for e in engine.logs
            if e.raw and parse_message(e.raw.encode()).method == "ACK"]
    assert len(acks) >= 2  # 初始 ACK + 刷新 ACK + 重复答复 ACK


# ---------- 4. 刷新答复被暂扣到到期：BYE + 释放分机 ----------
@pytest.mark.asyncio
async def test_expiry_sends_bye_and_releases_extension(engine):
    await engine.dial()
    await engine.set_hold(True)
    await engine.advance(REFRESH_INTERVAL)   # t=45 re-INVITE 被暂扣
    assert len(engine.parked) == 1
    assert engine.call.refreshes[3].answered is False

    # 推进到 t=90：到期（暂扣答复仍未放行）
    await engine.advance(REFRESH_INTERVAL)
    assert engine.call.ended is True
    assert engine.call.end_reason == "session-expired"
    assert engine.ext_state == "idle"        # 分机已腾出
    byes = [e for e in engine.logs
            if e.raw and parse_message(e.raw.encode()).method == "BYE"]
    assert len(byes) == 1
    bye = parse_message(byes[0].raw.encode())
    assert bye.call_id == engine.call.call_id
    # 对端回了 BYE 的 200 OK
    assert any("BYE" in e.summary and e.raw.startswith("SIP/2.0")
               for e in engine.logs)


# ---------- 5. 到期后旧刷新 200 OK 才到：补 ACK，旧通话保持结束，新通话期限照旧 ----------
@pytest.mark.asyncio
async def test_late_answer_after_expiry_acks_but_keeps_old_call_ended(engine):
    await engine.dial()
    old_call = engine.call
    await engine.set_hold(True)
    await engine.advance(REFRESH_INTERVAL)   # t=45 暂扣
    await engine.advance(REFRESH_INTERVAL)   # t=90 到期 BYE
    assert old_call.ended is True

    # 此刻才放行旧刷新的 200 OK
    await engine.release_parked()
    late_acks = [
        e for e in engine.logs
        if e.raw and parse_message(e.raw.encode()).method == "ACK"
        and "迟到" in e.summary
    ]
    assert late_acks, "迟到 200 OK 必须按原通话回 ACK"
    ack = parse_message(late_acks[0].raw.encode())
    assert ack.call_id == old_call.call_id
    assert old_call.ended is True             # 旧通话不复活
    assert old_call.deadline == pytest.approx(90)

    # 分机已空闲，可立即开新通话；新通话期限独立计算
    snap2 = await engine.dial()
    new_call = snap2["call"]
    assert new_call["call_id"] != old_call.call_id
    assert new_call["deadline"] == pytest.approx(engine.clock + SESSION_EXPIRES)
    assert engine.ext_state == "in-call"

    # 再重发一次旧答复：仍按旧通话补 ACK，新通话期限不受影响
    new_deadline = engine.call.deadline
    await engine.resend_last_answer()
    assert engine.call.call_id == new_call["call_id"]
    assert engine.call.deadline == pytest.approx(new_deadline)
    assert any(e.call_id == old_call.call_id and "迟到" in e.summary
               for e in engine.logs)


# ---------- 6. 到期点到达的答复不续命（严格“到期前”） ----------
@pytest.mark.asyncio
async def test_answer_arriving_exactly_at_deadline_does_not_refresh(engine):
    await engine.dial()
    await engine.set_hold(True)
    await engine.advance(REFRESH_INTERVAL)   # t=45 暂扣 CSeq3
    await engine.advance(44)                  # t=89，仍未到期
    assert engine.call.ended is False
    await engine.advance(1)                   # t=90，先判到期 → BYE
    assert engine.call.ended is True
    await engine.release_parked()             # 答复此刻才到
    assert engine.call.deadline == pytest.approx(90)  # 期限未被移动


# ---------- 6b. 到期前放行暂扣答复：仍算有效刷新并续命 ----------
@pytest.mark.asyncio
async def test_parked_answer_released_before_deadline_refreshes(engine):
    await engine.dial()
    await engine.set_hold(True)
    await engine.advance(REFRESH_INTERVAL)          # t=45 暂扣
    assert engine.call.refreshes[3].answered is False
    await engine.advance(20)                         # t=65 放行
    await engine.release_parked()
    assert engine.call.ended is False
    assert engine.call.refreshes[3].answered is True
    # 从收包时刻（虚拟 t=65）重新计时 90s
    assert engine.call.deadline == pytest.approx(65 + SESSION_EXPIRES)
    assert engine.call.last_refresh_at == pytest.approx(65)
    # 下一轮刷新点顺延到 65+45=110，而不是 90
    await engine.advance(45)                         # t=110
    assert 5 in engine.call.refreshes
    assert engine.ext_state == "in-call"


# ---------- 7. 忙线不能再拨；结束后可以立刻拨 ----------
@pytest.mark.asyncio
async def test_busy_then_reusable(engine):
    await engine.dial()
    with pytest.raises(RuntimeError):
        await engine.dial()
    await engine.set_hold(True)
    await engine.advance(90)                  # 直接到期
    assert engine.ext_state == "idle"
    snap = await engine.dial()
    assert snap["call"]["state"] == "active"


# ---------- 8. 真实 UDP 数据报：socket 真实绑定且 sendto 发出真实数据报 ----------
@pytest.mark.asyncio
async def test_real_udp_datagrams_on_loopback(engine):
    # 两个端点确实绑定在各自 UDP 端口上
    names = {t.get_extra_info("sockname")
             for t in engine._transports.values()}
    assert ("127.0.0.1", engine.ext_port) in names
    assert ("127.0.0.1", engine.peer_port) in names

    # 包装真实 transport，统计真正交给内核发送的数据报
    sent = []

    class CountingTransport:
        def __init__(self, inner):
            self._inner = inner

        def sendto(self, data, addr=None):
            sent.append((bytes(data), addr))
            return self._inner.sendto(data, addr)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    engine._transports["ext"] = CountingTransport(engine._transports["ext"])
    engine._transports["peer"] = CountingTransport(engine._transports["peer"])

    await engine.dial()
    await engine.advance(REFRESH_INTERVAL)  # 再走一轮 re-INVITE / 200 OK / ACK

    # 每个方向都有真实数据报，且目标地址是对端的真实端口
    ext_pkts = [d for d, addr in sent
                if addr == ("127.0.0.1", engine.peer_port)]
    peer_pkts = [d for d, addr in sent
                 if addr == ("127.0.0.1", engine.ext_port)]
    assert ext_pkts and peer_pkts
    methods = [parse_message(d).method for d in ext_pkts]
    assert "INVITE" in methods and "ACK" in methods
    assert all(parse_message(d).status == 200 for d in peer_pkts)
    assert parse_message(ext_pkts[0]).session_expires == 90

    # 对端还应真实收到并处理了 re-INVITE（日志为证，走的是内核回环投递）
    assert any("收到 re-INVITE" in e.summary for e in engine.logs)


# ---------- DTMF: 四位分机号经 SIP INFO / dtmf-relay 发送 ----------
def _info_wire(eng):
    """Return INFO requests actually sent ext->peer, in order."""
    return [e for e in eng.logs
            if e.raw and e.direction == "ext->peer" and e.raw.startswith("INFO ")]


def _assert_one_inflight(eng):
    """No INFO for the next key may be sent before the previous key's 200 OK
    (a retransmission of the same unconfirmed CSeq is allowed)."""
    pending = None
    for e in eng.logs:
        if not e.raw:
            continue
        msg = parse_message(e.raw.encode())
        if e.direction == "ext->peer" and msg.method == "INFO":
            if pending is not None and msg.cseq == pending:
                continue
            assert pending is None, f"CSeq {msg.cseq} sent while {pending} unconfirmed"
            pending = msg.cseq
        elif (e.direction == "peer->ext" and msg.is_response
              and msg.cseq_method == "INFO" and msg.cseq == pending):
            pending = None
    assert pending is None, "仍有未确认的 INFO 未收到 200 OK"


@pytest.mark.asyncio
async def test_dtmf_submits_four_digits_and_hash(engine):
    await engine.dial()
    await engine.submit_dtmf("1234#")
    call = engine.call
    # 对端按输入顺序实收 1,2,3,4,#，且 # 触发一次提交
    assert "".join(call.peer_recorded) == "1234#"
    assert call.peer_submissions == ["1234"]
    assert call.pending_cseq is None
    assert all(e.state == "delivered"
               for b in call.dtmf_batches for e in b.entries)
    infos = _info_wire(engine)
    assert len(infos) == 5
    for e in infos:
        msg = parse_message(e.raw.encode())
        assert msg.headers.get("Content-Type") == "application/dtmf-relay"
        assert "Signal=" in msg.body
        assert msg.call_id == call.call_id
    # CSeq 严格递增
    cseqs = [parse_message(e.raw.encode()).cseq for e in infos]
    assert cseqs == sorted(cseqs) and len(set(cseqs)) == 5
    _assert_one_inflight(engine)


@pytest.mark.asyncio
async def test_dtmf_next_key_waits_for_first_200(engine):
    await engine.dial()
    await engine.submit_dtmf("12")
    # 第一键确认为止，第二键都不得发出
    infos = _info_wire(engine)
    assert len(infos) == 2  # 两键各自 200 均已到达后才继续
    order = []
    for e in engine.logs:
        if not e.raw:
            continue
        msg = parse_message(e.raw.encode())
        if e.direction == "ext->peer" and msg.method == "INFO":
            order.append(("INFO", msg.cseq))
        if e.direction == "peer->ext" and msg.cseq_method == "INFO":
            order.append(("OK", msg.cseq))
    # 每个 INFO 后紧跟同 CSeq 的 200，才出现下一个 INFO
    assert order[:2] == [("INFO", DTMF_CSEQ_BASE), ("OK", DTMF_CSEQ_BASE)]
    assert order[2] == ("INFO", DTMF_CSEQ_BASE + 1)


@pytest.mark.asyncio
async def test_dtmf_dropped_reply_then_resend_records_once(engine):
    await engine.dial()
    # 让对端丢掉下一条 INFO 的 200 OK（当前通话）
    await engine.set_drop_next_info(True)
    await engine.submit_dtmf("1234#")
    call = engine.call
    # 只有第一键发出且未确认；其余键全部排队，绝不越过未确认键
    assert call.pending_cseq == DTMF_CSEQ_BASE
    assert len(_info_wire(engine)) == 1
    assert "".join(call.peer_recorded) == "1"   # 对端已录入一次（即使丢了回包）

    # 重发未确认的第一键：沿用原 Call-ID 与 CSeq
    await engine.resend_dtmf()
    call = engine.call
    resent = _info_wire(engine)[1:2]
    assert len(resent) == 1
    msg = parse_message(resent[0].raw.encode())
    assert msg.cseq == DTMF_CSEQ_BASE and msg.call_id == call.call_id
    # 重发让对端按 (Call-ID,CSeq) 去重：整笔号码只录入/提交一次
    assert "".join(call.peer_recorded) == "1234#"
    assert call.peer_submissions == ["1234"]
    assert any("对端忽略重复 INFO" in e.summary for e in engine.logs)
    assert call.pending_cseq is None
    _assert_one_inflight(engine)


@pytest.mark.asyncio
async def test_dtmf_duplicate_reply_does_not_confirm_next(engine):
    from app.sip import build_response
    await engine.dial()
    await engine.set_drop_next_info(True)
    await engine.submit_dtmf("1234#")
    call = engine.call
    await engine.resend_dtmf()       # 确认第一键，队列继续走完
    assert "".join(call.peer_recorded) == "1234#"
    # 再次投递第一键的 200 OK（重复答复）：只记一次、不确认别的键
    first = parse_message(next(e.raw.encode() for e in _info_wire(engine)
                               if "Signal=1" in e.raw))
    dup = build_response(first, status=200, reason="OK", contact=engine.peer_uri)
    recorded_before = "".join(call.peer_recorded)
    engine._send("peer", dup)
    await asyncio.sleep(0); await asyncio.sleep(0); await asyncio.sleep(0)
    assert "".join(call.peer_recorded) == recorded_before == "1234#"
    assert any("重复 INFO 200 OK" in e.summary for e in engine.logs)
    assert call.pending_cseq is None


@pytest.mark.asyncio
async def test_dtmf_expiry_drops_queue_and_isolates_new_call(engine):
    await engine.set_drop_next_info(True)
    await engine.dial()
    await engine.submit_dtmf("1234#")
    old = engine.call
    assert old.pending_cseq == DTMF_CSEQ_BASE
    assert "".join(old.peer_recorded) == "1"
    # 暂扣刷新答复直到到期：释放分机并丢弃未发出的键
    await engine.set_hold(True)
    await engine.advance(200)
    assert old.ended and old.end_reason == "session-expired"
    assert engine.ext_state == "idle"
    states = [e.state for b in old.dtmf_batches for e in b.entries]
    assert states.count("dropped") == 5
    assert old.pending_cseq is None
    assert any("未发出的键已丢弃" in e.summary for e in engine.logs)

    # 重拨新通话：旧键/旧答复不得影响新通话
    await engine.dial()
    new = engine.call
    assert new.call_id != old.call_id
    # 把旧通话未确认的 INFO 原样打到对端：应被丢弃不录入
    old_info = next(e.raw.encode() for e in engine.logs
                    if e.raw and e.raw.startswith("INFO ") and e.call_id == old.call_id)
    engine._send("ext", old_info)
    await asyncio.sleep(0); await asyncio.sleep(0); await asyncio.sleep(0)
    assert "".join(new.peer_recorded) == ""
    assert any("已结束/陌生通话的 INFO" in e.summary for e in engine.logs)

    await engine.submit_dtmf("5678#")
    assert "".join(new.peer_recorded) == "5678#"
    assert new.peer_submissions == ["5678"]
    assert "".join(old.peer_recorded) == "1"   # 旧通话保持原样
    assert old.peer_submissions == []
