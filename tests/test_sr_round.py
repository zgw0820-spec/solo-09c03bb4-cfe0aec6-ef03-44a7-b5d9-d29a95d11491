"""样例端按轮周期 SR：触发启动、停报冻结、上限自停、旧轮停报不扰新轮、迟到送达。"""

import asyncio
import time

from diag.protocol import parse_rtcp_sender_reports
from diag.sample_sender import SampleService, TrackConfig

SR_PERIOD_MS = 40


def make_config(rtcp_port: int, rtcp_delay_ms: float = 0.0) -> dict[str, TrackConfig]:
    """两路轨道，RTCP 都指向同一个本机接收口；RTP 发到关闭端口即可。"""
    return {
        track: TrackConfig(
            track=track,
            host="127.0.0.1",
            rtp_port=59990 + i * 2,
            rtcp_port=rtcp_port,
            ssrc=0xA0000001 + i,
            send_skew_ms=0,
            link_delay_ms=0,
            rtcp_delay_ms=rtcp_delay_ms,
            sr_period_ms=SR_PERIOD_MS,
        )
        for i, track in enumerate(("audio", "video"))
    }


class SrSink:
    """本机 UDP 接收口，记录到达的 SR 与到达时刻。"""

    def __init__(self) -> None:
        self.arrivals: list[tuple[float, int]] = []  # (monotonic, ssrc)
        self.transport = None
        self.port = 0

    async def bind(self) -> None:
        sink = self

        class Proto(asyncio.DatagramProtocol):
            def datagram_received(self, data, addr):
                for rep in parse_rtcp_sender_reports(data):
                    sink.arrivals.append((time.monotonic(), rep.ssrc))

        loop = asyncio.get_running_loop()
        self.transport, _ = await loop.create_datagram_endpoint(
            Proto, local_addr=("127.0.0.1", 0)
        )
        self.port = self.transport.get_extra_info("socket").getsockname()[1]

    def count(self) -> int:
        return len(self.arrivals)

    def close(self) -> None:
        if self.transport is not None:
            self.transport.close()


async def make_service(sink: SrSink, rtcp_delay_ms: float = 0.0) -> SampleService:
    svc = SampleService(make_config(sink.port, rtcp_delay_ms))
    await svc.start()
    return svc


def test_idle_sends_no_sr():
    async def main():
        sink = SrSink()
        await sink.bind()
        svc = await make_service(sink)
        try:
            await asyncio.sleep(0.2)
            assert svc.sr_round is None
            assert svc.last_sr_round is None
            assert sink.count() == 0  # 空闲不发 SR
        finally:
            await svc.stop()
            sink.close()

    asyncio.run(main())


def test_stop_request_freezes_counts():
    async def main():
        sink = SrSink()
        await sink.bind()
        svc = await make_service(sink)
        try:
            r = await svc.trigger("roundA", 2000)
            assert r["started"] and r["round_id"] == "roundA"
            await asyncio.sleep(0.2)
            sr = svc.sr_round
            assert sr is not None
            assert sr.sent["audio"] > 0 and sr.sent["video"] > 0

            res = svc.stop_sr("roundA")
            assert res["stopped"] and res["sent"]["audio"] > 0
            assert svc.sr_round is None
            frozen = dict(svc.last_sr_round["sent"])
            assert svc.last_sr_round["stop_reason"] == "stop_request"
            await asyncio.sleep(0.15)
            assert svc.last_sr_round["sent"] == frozen  # 计数冻结
            # 重复停报：已无进行中轮次
            assert not svc.stop_sr("roundA")["stopped"]
        finally:
            await svc.stop()
            sink.close()

    asyncio.run(main())


def test_late_stop_from_old_round_ignored():
    async def main():
        sink = SrSink()
        await sink.bind()
        svc = await make_service(sink)
        try:
            await svc.trigger("roundOld", 2000)
            await asyncio.sleep(0.3)  # 等第一轮 marker 连发结束（触发锁约 0.21s）
            r = await svc.trigger("roundNew", 2000)
            assert r["started"]
            assert svc.sr_round is not None and svc.sr_round.round_id == "roundNew"
            assert svc.last_sr_round["round_id"] == "roundOld"
            assert svc.last_sr_round["stop_reason"] == "superseded"

            # 旧轮迟到的停报：不能中断新轮
            res = svc.stop_sr("roundOld")
            assert not res["stopped"]
            assert res["current_round_id"] == "roundNew"
            assert svc.sr_round is not None and svc.sr_round.round_id == "roundNew"
            sent_before = dict(svc.sr_round.sent)
            await asyncio.sleep(0.12)
            assert svc.sr_round is not None
            assert svc.sr_round.sent["audio"] > sent_before["audio"]

            assert svc.stop_sr("roundNew")["stopped"]
        finally:
            await svc.stop()
            sink.close()

    asyncio.run(main())


def test_round_caps_at_wait_timeout():
    async def main():
        sink = SrSink()
        await sink.bind()
        svc = await make_service(sink)
        try:
            await svc.trigger("roundCap", 300)  # 本轮等待上限 300ms
            await asyncio.sleep(0.2)
            assert svc.sr_round is not None  # 上限未到，仍在发
            await asyncio.sleep(0.3)  # 超过上限
            assert svc.sr_round is None
            last = svc.last_sr_round
            assert last["round_id"] == "roundCap"
            assert last["stop_reason"] == "timeout_cap"
            # 300ms / 40ms 周期 -> 每路约 8 份
            assert 4 <= last["sent"]["audio"] <= 10
            assert 4 <= last["sent"]["video"] <= 10
            frozen = dict(last["sent"])
            await asyncio.sleep(0.15)
            assert svc.last_sr_round["sent"] == frozen  # 自停后不再发
        finally:
            await svc.stop()
            sink.close()

    asyncio.run(main())


def test_inflight_sr_still_arrives_after_stop():
    async def main():
        sink = SrSink()
        await sink.bind()
        # RTCP 链路延迟 150ms：停报时已发出的 SR 仍在途中
        svc = await make_service(sink, rtcp_delay_ms=150)
        try:
            await svc.trigger("roundFly", 2000)
            await asyncio.sleep(0.4)  # 等首批 SR 越过链路延迟到达
            assert sink.count() > 0
            assert svc.stop_sr("roundFly")["stopped"]
            at_stop = sink.count()
            await asyncio.sleep(0.3)  # 覆盖在途的 150ms
            after_drain = sink.count()
            assert after_drain > at_stop  # 已发报文迟到到达
            await asyncio.sleep(0.3)
            assert sink.count() == after_drain  # 之后不再有新报文
        finally:
            await svc.stop()
            sink.close()

    asyncio.run(main())
